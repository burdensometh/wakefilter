package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
	"wakefilter/internal/wire"
)

type readiness struct {
	PID            int    `json:"pid"`
	DataURL        string `json:"data_url"`
	ControlURL     string `json:"control_url"`
	PolicyRevision uint64 `json:"policy_revision"`
}

func main() {
	logger := log.New(os.Stderr, "wakefilter ", log.LstdFlags|log.LUTC)
	opts, err := parseOptions(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		logger.Print(err)
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, opts, os.Stdout, logger); err != nil {
		logger.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, opts options, output io.Writer, logger *log.Logger) (result error) {
	settings, err := policy.Load(opts.configFile)
	if err != nil {
		return err
	}
	reader, err := observe.NewReader(settings.Observe.TaskLimit)
	if err != nil {
		return err
	}
	ledger, err := journal.Open(opts.stateDirectory, journal.Options{
		Recent:   settings.Journal.Recent,
		MaxBytes: settings.Journal.MaxBytes,
		Sync:     settings.Journal.Sync,
	})
	if err != nil {
		return fmt.Errorf("open receipt journal: %w", err)
	}
	defer func() { result = errors.Join(result, ledger.Close()) }()

	data, err := net.Listen("tcp", opts.data)
	if err != nil {
		return fmt.Errorf("bind data listener: %w", err)
	}
	defer data.Close()
	control, err := net.Listen("tcp", opts.control)
	if err != nil {
		return fmt.Errorf("bind control listener: %w", err)
	}
	defer control.Close()

	broker := relay.New(settings, ledger)
	api := wire.New(broker, reader, settings, logger)
	dataServer := newHTTP(api.Data(), api, logger)
	controlServer := newHTTP(api.Control(), api, logger)
	serverErrors := make(chan error, 2)
	var serving sync.WaitGroup
	for _, endpoint := range []struct {
		name     string
		listener net.Listener
		server   *http.Server
	}{
		{"data", api.Listen(wire.DataRole, data), dataServer},
		{"control", api.Listen(wire.ControlRole, control), controlServer},
	} {
		serving.Add(1)
		go func() {
			defer serving.Done()
			if err := endpoint.server.Serve(endpoint.listener); !errors.Is(err, http.ErrServerClosed) {
				serverErrors <- fmt.Errorf("%s HTTP listener: %w", endpoint.name, err)
			}
		}()
	}
	if err := json.NewEncoder(output).Encode(readiness{
		PID:            os.Getpid(),
		DataURL:        "http://" + data.Addr().String(),
		ControlURL:     "http://" + control.Addr().String(),
		PolicyRevision: broker.Policy().Number,
	}); err != nil {
		result = fmt.Errorf("announce readiness: %w", err)
	} else {
		select {
		case <-ctx.Done():
		case result = <-serverErrors:
		}
	}

	broker.Stop()
	shutdown, cancel := context.WithTimeout(context.Background(), opts.shutdown)
	defer cancel()
	result = errors.Join(result, stopHTTP(shutdown, dataServer, controlServer))
	serving.Wait()
	api.CloseObservation()
	return result
}

func newHTTP(handler http.Handler, api *wire.API, logger *log.Logger) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 3 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          logger,
		ConnContext:       api.ConnContext,
		ConnState:         api.ConnState,
	}
}

func stopHTTP(ctx context.Context, servers ...*http.Server) error {
	results := make(chan error, len(servers))
	for _, srv := range servers {
		go func() {
			err := srv.Shutdown(ctx)
			if err != nil {
				err = errors.Join(err, srv.Close())
			}
			results <- err
		}()
	}
	var err error
	for range servers {
		err = errors.Join(err, <-results)
	}
	return err
}
