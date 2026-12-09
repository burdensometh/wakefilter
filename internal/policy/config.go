package policy

import (
	"fmt"
	"time"
)

type Mode string

const (
	Adaptive Mode = "adaptive"
	Interval Mode = "interval"
)

const Schema = 1

type Settings struct {
	Schema  int     `json:"schema"`
	Wait    Wait    `json:"wait"`
	Limits  Limits  `json:"limits"`
	Journal Journal `json:"journal"`
	Observe Observe `json:"observe"`
}

type Wait struct {
	Mode       Mode `json:"mode"`
	IntervalMS int  `json:"interval_ms"`
}

func (w Wait) Interval() time.Duration { return time.Duration(w.IntervalMS) * time.Millisecond }

type Limits struct {
	Subscriptions  int `json:"subscriptions"`
	QueueEvents    int `json:"queue_events"`
	QueueBytes     int `json:"queue_bytes"`
	Fanout         int `json:"fanout"`
	BodyBytes      int `json:"body_bytes"`
	Streams        int `json:"streams"`
	WriteTimeoutMS int `json:"write_timeout_ms"`
}

func (l Limits) WriteTimeout() time.Duration {
	return time.Duration(l.WriteTimeoutMS) * time.Millisecond
}

type Journal struct {
	Recent    int       `json:"recent"`
	MaxBytes  int64     `json:"max_bytes"`
	Sync      bool      `json:"sync"`
	Retention Retention `json:"retention"`
}

// Retention frees receipt file space automatically once the file is full.
// A zero MaxAgeMS disables automatic cleaning. Receipts younger than the
// retention age are never removed, and MinKeep always retains that many of
// the newest receipts regardless of age.
type Retention struct {
	MaxAgeMS int64 `json:"max_age_ms"`
	MinKeep  int   `json:"min_keep"`
}

const (
	MinRetentionAgeMS = 1000
	MaxRetentionAgeMS = 7 * 24 * 60 * 60 * 1000
)

func (r Retention) Validate(recent int) error {
	if r.MaxAgeMS != 0 {
		if err := validateRange("retention.max_age_ms", r.MaxAgeMS, MinRetentionAgeMS, MaxRetentionAgeMS); err != nil {
			return err
		}
	}
	return validateRange("retention.min_keep", int64(r.MinKeep), 0, int64(recent))
}

type Observe struct {
	Samples   int `json:"samples"`
	TaskLimit int `json:"task_limit"`
}

func Defaults() Settings {
	return Settings{
		Schema: Schema,
		Wait:   Wait{Mode: Adaptive, IntervalMS: 500},
		Limits: Limits{
			Subscriptions:  96,
			QueueEvents:    256,
			QueueBytes:     512 << 10,
			Fanout:         64,
			BodyBytes:      64 << 10,
			Streams:        96,
			WriteTimeoutMS: 3000,
		},
		Journal: Journal{Recent: 4096, MaxBytes: 64 << 20, Sync: true, Retention: Retention{MaxAgeMS: 0, MinKeep: 0}},
		Observe: Observe{Samples: 64, TaskLimit: 256},
	}
}

type Invalid struct {
	Field  string
	Reason string
}

func (e *Invalid) Error() string { return e.Field + ": " + e.Reason }

func invalid(field, reason string) error { return &Invalid{Field: field, Reason: reason} }

func validateRange(name string, value, min, max int64) error {
	if value < min || value > max {
		return invalid(name, fmt.Sprintf("must be between %d and %d", min, max))
	}
	return nil
}

func (w Wait) Validate() error {
	switch w.Mode {
	case Adaptive, Interval:
	default:
		return invalid("wait.mode", "must be adaptive or interval")
	}
	return validateRange("wait.interval_ms", int64(w.IntervalMS), 250, 5000)
}

func (s Settings) Validate() error {
	if s.Schema != Schema {
		return invalid("schema", "unsupported configuration schema")
	}
	if err := s.Wait.Validate(); err != nil {
		return err
	}
	for _, limit := range []struct {
		path  string
		value int64
		min   int64
		max   int64
	}{
		{"limits.subscriptions", int64(s.Limits.Subscriptions), 1, 1024},
		{"limits.queue_events", int64(s.Limits.QueueEvents), 1, 4096},
		{"limits.queue_bytes", int64(s.Limits.QueueBytes), 1024, 8 << 20},
		{"limits.fanout", int64(s.Limits.Fanout), 1, 1024},
		{"limits.body_bytes", int64(s.Limits.BodyBytes), 1024, 256 << 10},
		{"limits.streams", int64(s.Limits.Streams), 1, 1024},
		{"limits.write_timeout_ms", int64(s.Limits.WriteTimeoutMS), 100, 30000},
		{"journal.recent", int64(s.Journal.Recent), 1, 32768},
		{"journal.max_bytes", s.Journal.MaxBytes, 64 << 10, 2 << 30},
		{"observe.samples", int64(s.Observe.Samples), 2, 1024},
		{"observe.task_limit", int64(s.Observe.TaskLimit), 8, 2048},
	} {
		if err := validateRange(limit.path, limit.value, limit.min, limit.max); err != nil {
			return err
		}
	}
	if s.Limits.Fanout > s.Limits.Subscriptions {
		return invalid("limits.fanout", "cannot exceed the subscription limit")
	}
	if s.Limits.Streams > s.Limits.Subscriptions {
		return invalid("limits.streams", "cannot exceed the subscription limit")
	}
	if int64(s.Limits.QueueBytes)*int64(s.Limits.Subscriptions) > 256<<20 {
		return invalid("limits.queue_bytes", "total configured queue budget exceeds 256 MiB")
	}
	if s.Observe.Samples*s.Observe.TaskLimit > 131072 {
		return invalid("observe", "sample history would retain more than 131072 task rows")
	}
	if err := s.Journal.Retention.Validate(s.Journal.Recent); err != nil {
		return err
	}
	return nil
}
