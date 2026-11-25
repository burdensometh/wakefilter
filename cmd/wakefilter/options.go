package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"
)

type options struct {
	data           string
	control        string
	stateDirectory string
	configFile     string
	shutdown       time.Duration
}

func parseOptions(argv []string, diagnostics io.Writer) (options, error) {
	var opts options
	flags := flag.NewFlagSet("wakefilter", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	flags.StringVar(&opts.data, "data", "127.0.0.1:7420", "loopback data listener (port 0 chooses a free port)")
	flags.StringVar(&opts.control, "control", "127.0.0.1:7421", "loopback operator listener")
	flags.StringVar(&opts.stateDirectory, "state-dir", "wakefilter-state", "directory for the receipt journal")
	flags.StringVar(&opts.configFile, "config", "", "optional JSON startup configuration")
	flags.DurationVar(&opts.shutdown, "shutdown-timeout", 5*time.Second, "maximum grace period for running HTTP handlers")
	if err := flags.Parse(argv); err != nil {
		return options{}, err
	}
	if flags.NArg() != 0 {
		return options{}, errors.New("wakefilter takes no positional arguments")
	}
	if err := checkAddress(opts.data); err != nil {
		return options{}, fmt.Errorf("data: %w", err)
	}
	if err := checkAddress(opts.control); err != nil {
		return options{}, fmt.Errorf("control: %w", err)
	}
	if opts.stateDirectory == "" {
		return options{}, errors.New("state-dir must not be empty")
	}
	if opts.shutdown < 250*time.Millisecond || opts.shutdown > 30*time.Second {
		return options{}, errors.New("shutdown-timeout must be between 250ms and 30s")
	}
	return opts, nil
}

func checkAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return errors.New("listener must use a literal IPv4 or IPv6 loopback address")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return errors.New("listener must use a numeric port between 0 and 65535")
	}
	return nil
}
