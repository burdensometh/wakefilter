package wire

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
)

// intervalLimits translates the startup observation configuration into the
// bounded interval resource limits. Zero values (for example a hand-built
// settings struct in tests) fall back to the compiled defaults.
func intervalLimits(cfg policy.Observe) observe.IntervalLimits {
	limits := observe.DefaultIntervalLimits()
	if cfg.Intervals > 0 {
		limits.MaxIntervals = cfg.Intervals
	}
	if cfg.IntervalSamples > 0 {
		limits.MaxSamples = cfg.IntervalSamples
	}
	if cfg.IntervalRetentionMS > 0 {
		limits.DefaultRetention = time.Duration(cfg.IntervalRetentionMS) * time.Millisecond
	}
	// Per-request retention is allowed down to a small test-friendly floor;
	// the configured value remains the default for intervals that omit it.
	limits.MinRetention = observe.MinIntervalRetention
	return limits
}

// createIntervalRequest accepts the canonical snake_case contract plus a small
// set of equivalent field names so callers using the vocabulary of the rest of
// the observe API (interval_ms, ttl_ms, ...) are accepted.
type createIntervalRequest struct {
	Name        string `json:"name"`
	DurationMS  *int64 `json:"duration_ms"`
	PeriodMS    *int64 `json:"period_ms"`
	RetentionMS *int64 `json:"retention_ms"`
	MaxSamples  *int   `json:"max_samples"`

	DurationAlt      *int64 `json:"duration"`
	WindowMS         *int64 `json:"window_ms"`
	SpanMS           *int64 `json:"span_ms"`
	PeriodAlt        *int64 `json:"period"`
	SampleIntervalMS *int64 `json:"sample_interval_ms"`
	SamplePeriodMS   *int64 `json:"sample_period_ms"`
	IntervalMS       *int64 `json:"interval_ms"`
	RetentionAlt     *int64 `json:"retention"`
	TTLMS            *int64 `json:"ttl_ms"`
	TTLSeconds       *int64 `json:"ttl_seconds"`
	RetentionSeconds *int64 `json:"retention_seconds"`
}

func firstNonZero(values ...*int64) (int64, bool) {
	for _, value := range values {
		if value != nil && *value != 0 {
			return *value, true
		}
	}
	return 0, false
}

func (r createIntervalRequest) spec() (observe.IntervalSpec, error) {
	spec := observe.IntervalSpec{Name: r.Name}
	if value, ok := firstNonZero(r.DurationMS, r.DurationAlt, r.WindowMS, r.SpanMS); ok {
		if value < 0 {
			return spec, invalidInput(fmt.Errorf("duration_ms must be non-negative"))
		}
		spec.Duration = time.Duration(value) * time.Millisecond
	}
	if value, ok := firstNonZero(r.PeriodMS, r.PeriodAlt, r.SampleIntervalMS, r.SamplePeriodMS, r.IntervalMS); ok {
		if value < 0 {
			return spec, invalidInput(fmt.Errorf("period_ms must be non-negative"))
		}
		spec.Period = time.Duration(value) * time.Millisecond
	}
	if value, ok := firstNonZero(r.RetentionMS, r.RetentionAlt, r.TTLMS); ok {
		if value < 0 {
			return spec, invalidInput(fmt.Errorf("retention_ms must be non-negative"))
		}
		spec.Retention = time.Duration(value) * time.Millisecond
	}
	if r.TTLSeconds != nil && *r.TTLSeconds > 0 {
		spec.Retention = time.Duration(*r.TTLSeconds) * time.Second
	}
	if r.RetentionSeconds != nil && *r.RetentionSeconds > 0 {
		spec.Retention = time.Duration(*r.RetentionSeconds) * time.Second
	}
	if r.MaxSamples != nil {
		if *r.MaxSamples < 0 {
			return spec, invalidInput(fmt.Errorf("max_samples must be non-negative"))
		}
		spec.MaxSamples = *r.MaxSamples
	}
	return spec, nil
}

func intervalPath(id uint64) string {
	return "/v1/observe/intervals/" + strconv.FormatUint(id, 10)
}

func (a *API) createInterval(writer http.ResponseWriter, req *http.Request) {
	var input createIntervalRequest
	if req.ContentLength != 0 {
		if err := decode(writer, req, 4096, &input); err != nil {
			a.error(writer, err)
			return
		}
	}
	spec, err := input.spec()
	if err != nil {
		a.error(writer, err)
		return
	}
	view, err := a.intervals.Create(spec)
	if err != nil {
		a.error(writer, err)
		return
	}
	writer.Header().Set("Location", intervalPath(view.ID))
	a.json(writer, http.StatusCreated, view)
}

func (a *API) listIntervals(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.intervals.List())
}

func (a *API) intervalView(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	view, err := a.intervals.View(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, view)
}

func (a *API) deleteInterval(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	if err := a.intervals.Delete(id); err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, struct {
		ID      uint64 `json:"id"`
		Deleted bool   `json:"deleted"`
	}{ID: id, Deleted: true})
}

func (a *API) addIntervalSample(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	sample, err := a.intervals.AddSample(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusCreated, sample)
}

func (a *API) finishInterval(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	view, err := a.intervals.Finish(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, view)
}

func (a *API) intervalSamples(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	samples, err := a.intervals.Samples(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, struct {
		IntervalID uint64           `json:"interval_id"`
		Samples    []observe.Sample `json:"samples"`
		Count      int              `json:"count"`
	}{IntervalID: id, Samples: samples, Count: len(samples)})
}

func (a *API) intervalSample(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	seq, err := pathID(req, "seq")
	if err != nil {
		a.error(writer, err)
		return
	}
	sample, err := a.intervals.SampleAt(id, seq)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, sample)
}

func (a *API) intervalWindow(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "from_seq", "to_seq")
	if err != nil {
		a.error(writer, err)
		return
	}
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	from, err := queryUint(values, "from_seq", 0)
	if err != nil {
		a.error(writer, err)
		return
	}
	to, err := queryUint(values, "to_seq", 0)
	if err != nil {
		a.error(writer, err)
		return
	}
	window, err := a.intervals.Window(id, from, to)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, window)
}

func (a *API) intervalSeries(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "step")
	if err != nil {
		a.error(writer, err)
		return
	}
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	step, err := queryUint(values, "step", 1)
	if err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.intervals.Series(id, step)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}
