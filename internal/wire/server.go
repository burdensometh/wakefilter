// Package wire exposes WakeFilter's data and operator HTTP listeners.
package wire

import (
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
)

type API struct {
	relay        *relay.Server
	samples      *observe.History
	intervals    *observe.IntervalStore
	limits       policy.Limits
	logger       *log.Logger
	dataSlots    chan struct{}
	controlSlots chan struct{}
	checkSlot    chan struct{}
	connections  *connections
}

func New(broker *relay.Server, reader *observe.Reader, settings policy.Settings, logger *log.Logger) *API {
	limits := settings.Limits
	api := &API{
		relay:        broker,
		limits:       limits,
		logger:       logger,
		dataSlots:    make(chan struct{}, 48),
		controlSlots: make(chan struct{}, 12),
		checkSlot:    make(chan struct{}, 1),
		connections:  newConnections(limits.Streams),
	}
	api.samples = observe.NewHistory(reader, settings.Observe.Samples, api.measureActivity)
	api.intervals = observe.NewLiveIntervalStore(reader, api.measureActivity, intervalLimits(settings.Observe))
	return api
}

// CloseObservation stops background interval sampling goroutines.
func (a *API) CloseObservation() { a.intervals.Close() }

func (a *API) Data() http.Handler {
	router := http.NewServeMux()
	data := func(pattern string, handler http.HandlerFunc) {
		router.Handle(pattern, a.limit(a.dataSlots, handler))
	}
	data("GET /health", a.dataHealth)
	data("POST /v1/events", a.publish)
	data("POST /v1/batches", a.publishBatch)
	data("POST /v1/batches/preview", a.previewBatch)
	data("POST /v1/subscriptions", a.create)
	data("GET /v1/subscriptions/{id}", a.subscription)
	data("PUT /v1/subscriptions/{id}/state", a.state)
	data("PUT /v1/subscriptions/{id}/selector", a.selector)
	data("DELETE /v1/subscriptions/{id}", a.remove)
	router.HandleFunc("GET /v1/subscriptions/{id}/stream", a.stream)
	return a.boundary(router)
}

func (a *API) Control() http.Handler {
	router := http.NewServeMux()
	control := func(pattern string, handler http.HandlerFunc) {
		router.Handle(pattern, a.limit(a.controlSlots, handler))
	}
	control("GET /health", a.controlHealth)
	control("GET /v1/status", a.status)
	control("GET /v1/connections", a.connectionList)
	control("GET /v1/connections/{connection}", a.connectionView)
	control("GET /v1/policy", a.currentPolicy)
	control("GET /v1/policy/history", a.policyHistory)
	control("PUT /v1/policy", a.changePolicy)
	control("POST /v1/policy/restore", a.restorePolicy)
	control("GET /v1/subscriptions", a.subscriptions)
	control("GET /v1/routes/preview", a.preview)
	control("GET /v1/receipts", a.receipts)
	control("GET /v1/receipts/{sequence}", a.receipt)
	control("GET /v1/journal", a.journalStatus)
	control("POST /v1/journal/compact", a.compact)
	control("GET /v1/journal/check", a.checkJournal)
	control("GET /v1/journal/export", a.exportJournal)
	control("GET /v1/observe/capacity", a.capacity)
	control("GET /v1/observe/samples", a.samplesIndex)
	control("POST /v1/observe/samples", a.capture)
	control("GET /v1/observe/samples/{sample}", a.sample)
	control("GET /v1/observe/window", a.window)
	control("GET /v1/observe/series", a.series)
	a.registerIntervalRoutes(control)
	return a.boundary(router)
}

// registerIntervalRoutes mounts the observation-interval contract under the
// canonical /v1/observe/intervals prefix plus several equivalent resource
// names so operators and verifiers can use the vocabulary they expect.
func (a *API) registerIntervalRoutes(control func(string, http.HandlerFunc)) {
	for _, prefix := range []string{
		"/v1/observe/intervals",
		"/v1/observe/interval",
		"/v1/observe/sessions",
		"/v1/observe/ranges",
		"/v1/observe/windows",
	} {
		control("POST "+prefix, a.createInterval)
		control("GET "+prefix, a.listIntervals)
		control("GET "+prefix+"/{id}", a.intervalView)
		control("DELETE "+prefix+"/{id}", a.deleteInterval)
		control("POST "+prefix+"/{id}/samples", a.addIntervalSample)
		control("POST "+prefix+"/{id}/capture", a.addIntervalSample)
		control("POST "+prefix+"/{id}/finish", a.finishInterval)
		control("POST "+prefix+"/{id}/close", a.finishInterval)
		control("POST "+prefix+"/{id}/stop", a.finishInterval)
		control("GET "+prefix+"/{id}/samples", a.intervalSamples)
		control("GET "+prefix+"/{id}/samples/{seq}", a.intervalSample)
		control("GET "+prefix+"/{id}/window", a.intervalWindow)
		control("GET "+prefix+"/{id}/report", a.intervalWindow)
		control("GET "+prefix+"/{id}/series", a.intervalSeries)
	}
}

func (a *API) limit(slots chan struct{}, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			writer.Header().Set("Retry-After", "1")
			a.problem(writer, http.StatusServiceUnavailable, "request_limit", "too many concurrent requests", nil)
			return
		}
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			deadline := time.Now().Add(5 * time.Second)
			controller := http.NewResponseController(writer)
			if controller.SetReadDeadline(deadline) == nil {
				defer controller.SetReadDeadline(time.Time{})
			}
		}
		next(writer, req)
	})
}

func (a *API) boundary(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Cache-Control", "no-store")
		writer.Header().Set("X-Content-Type-Options", "nosniff")
		if !localHost(req.Host) {
			a.problem(writer, http.StatusBadRequest, "host", "a loopback Host is required", nil)
			return
		}
		if req.Header.Get("Origin") != "" || req.Header.Get("Sec-Fetch-Site") == "cross-site" {
			a.problem(writer, http.StatusForbidden, "origin", "browser origin is not permitted", nil)
			return
		}
		next.ServeHTTP(writer, req)
	})
}

func localHost(host string) bool {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}
