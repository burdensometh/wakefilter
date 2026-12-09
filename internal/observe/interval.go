package observe

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
)

// Observation intervals give each operator a private, bounded evidence log.
// Unlike the shared sample ring, an interval's start and end anchors are owned
// by the interval and can never be evicted by another operator's short-period
// sampling. Parallel intervals keep independent storage and locks.
const (
	IntervalActive  = "active"
	IntervalClosed  = "closed"
	IntervalExpired = "expired"

	ModeManual = "manual"
	ModeAuto   = "auto"

	FinishManual   = "manual"
	FinishDuration = "duration"
	FinishQuota    = "sample_quota"
)

const (
	DefaultIntervalMaxIntervals = 8
	DefaultIntervalMaxSamples   = 96
	DefaultIntervalRetention    = 10 * time.Minute
	DefaultAutoPeriod           = 250 * time.Millisecond
	MinIntervalPeriod           = 10 * time.Millisecond
	MaxIntervalPeriod           = 60 * time.Second
	MaxIntervalDuration         = time.Hour
	MinIntervalRetention        = 10 * time.Millisecond
	MaxIntervalRetention        = 24 * time.Hour
	IntervalTombstoneLimit      = 64
	MaxIntervalNameBytes        = 96
	MaxIntervalSeriesWindows    = MaxSeriesWindows
)

var (
	ErrIntervalUnknown = errors.New("observation interval does not exist")
	ErrIntervalExpired = errors.New("observation interval evidence has expired")
	ErrIntervalClosed  = errors.New("observation interval is already closed")
	ErrIntervalFull    = errors.New("observation interval sample capacity reached")
	ErrIntervalQuota   = errors.New("observation interval limit reached")
	ErrIntervalPoint   = errors.New("observation interval sample does not exist")
	ErrIntervalSpec    = errors.New("observation interval specification invalid")
)

// IntervalLimits are the hard resource bounds for interval evidence.
type IntervalLimits struct {
	MaxIntervals     int
	MaxSamples       int
	DefaultRetention time.Duration
	MinRetention     time.Duration
	MaxRetention     time.Duration
	MinPeriod        time.Duration
	MaxPeriod        time.Duration
	MaxDuration      time.Duration
	Tombstones       int
}

func DefaultIntervalLimits() IntervalLimits {
	return IntervalLimits{
		MaxIntervals:     DefaultIntervalMaxIntervals,
		MaxSamples:       DefaultIntervalMaxSamples,
		DefaultRetention: DefaultIntervalRetention,
		MinRetention:     MinIntervalRetention,
		MaxRetention:     MaxIntervalRetention,
		MinPeriod:        MinIntervalPeriod,
		MaxPeriod:        MaxIntervalPeriod,
		MaxDuration:      MaxIntervalDuration,
		Tombstones:       IntervalTombstoneLimit,
	}
}

// IntervalSpec is the operator-declared shape of one observation interval.
// Duration zero with Period zero is a manual interval: the caller adds points
// and finishes it. A positive Period drives server-side periodic capture; a
// positive Duration schedules automatic completion at the deadline.
type IntervalSpec struct {
	Name       string
	Duration   time.Duration
	Period     time.Duration
	Retention  time.Duration
	MaxSamples int
}

// Normalize validates the spec against the configured bounds and fills defaults.
func (l IntervalLimits) Normalize(spec IntervalSpec) (IntervalSpec, error) {
	if len(spec.Name) > MaxIntervalNameBytes {
		return spec, fmt.Errorf("%w: name exceeds %d bytes", ErrIntervalSpec, MaxIntervalNameBytes)
	}
	for _, r := range spec.Name {
		if r < 32 || r == 127 {
			return spec, fmt.Errorf("%w: name contains a control character", ErrIntervalSpec)
		}
	}
	if spec.MaxSamples == 0 {
		spec.MaxSamples = l.MaxSamples
	}
	if spec.MaxSamples < 2 || spec.MaxSamples > l.MaxSamples {
		return spec, fmt.Errorf("%w: max_samples must be between 2 and %d", ErrIntervalSpec, l.MaxSamples)
	}
	if spec.Retention == 0 {
		spec.Retention = l.DefaultRetention
	}
	if spec.Retention < l.MinRetention || spec.Retention > l.MaxRetention {
		return spec, fmt.Errorf("%w: retention must be between %s and %s", ErrIntervalSpec, l.MinRetention, l.MaxRetention)
	}
	if spec.Duration < 0 || spec.Period < 0 {
		return spec, fmt.Errorf("%w: durations must be non-negative", ErrIntervalSpec)
	}
	if spec.Duration > l.MaxDuration {
		return spec, fmt.Errorf("%w: duration must not exceed %s", ErrIntervalSpec, l.MaxDuration)
	}
	if spec.Period != 0 {
		if spec.Period < l.MinPeriod || spec.Period > l.MaxPeriod {
			return spec, fmt.Errorf("%w: period must be between %s and %s", ErrIntervalSpec, l.MinPeriod, l.MaxPeriod)
		}
	} else if spec.Duration > 0 {
		// A deadline without an explicit cadence still records periodic evidence.
		spec.Period = DefaultAutoPeriod
		if spec.Period < l.MinPeriod {
			spec.Period = l.MinPeriod
		}
	}
	return spec, nil
}

// IntervalSummary is the metadata projected for lists and detail headers.
type IntervalSummary struct {
	ID            uint64     `json:"id"`
	Name          string     `json:"name,omitempty"`
	Status        string     `json:"status"`
	Mode          string     `json:"mode"`
	CreatedAt     time.Time  `json:"created_at"`
	StartedAt     time.Time  `json:"started_at"`
	ClosedAt      *time.Time `json:"closed_at,omitempty"`
	EndsAt        *time.Time `json:"ends_at,omitempty"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
	DurationMS    int64      `json:"duration_ms,omitempty"`
	PeriodMS      int64      `json:"period_ms,omitempty"`
	RetentionMS   int64      `json:"retention_ms"`
	MaxSamples    int        `json:"max_samples"`
	SampleCount   int        `json:"sample_count"`
	StartSequence uint64     `json:"start_sequence"`
	EndSequence   uint64     `json:"end_sequence,omitempty"`
	FinishReason  string     `json:"finish_reason,omitempty"`
	TickCount     uint64     `json:"tick_count,omitempty"`
	CaptureErrors uint64     `json:"capture_errors,omitempty"`
	QuotaExceeded bool       `json:"quota_exceeded,omitempty"`
}

// IntervalView is one interval with per-point summaries. Full raw samples are
// fetched through the sample sub-resource.
type IntervalView struct {
	IntervalSummary
	Samples []SampleSummary `json:"samples"`
}

type IntervalLimitsView struct {
	MaxIntervals       int   `json:"max_intervals"`
	MaxSamples         int   `json:"max_samples"`
	DefaultRetentionMS int64 `json:"default_retention_ms"`
	MinRetentionMS     int64 `json:"min_retention_ms"`
	MaxRetentionMS     int64 `json:"max_retention_ms"`
	MinPeriodMS        int64 `json:"min_period_ms"`
	MaxPeriodMS        int64 `json:"max_period_ms"`
	MaxDurationMS      int64 `json:"max_duration_ms"`
}

type IntervalIndex struct {
	Intervals []IntervalSummary  `json:"intervals"`
	Limits    IntervalLimitsView `json:"limits"`
	Active    int                `json:"active"`
	Closed    int                `json:"closed"`
}

// Interval is the live evidence holder. All mutable state is guarded by mu;
// captureMu serializes the slow /proc read within this interval so stored
// points are strictly ordered even when manual and automatic captures race.
type Interval struct {
	id         uint64
	name       string
	auto       bool
	createdAt  time.Time
	duration   time.Duration
	period     time.Duration
	retention  time.Duration
	maxSamples int

	mu           sync.Mutex
	status       string
	startedAt    time.Time
	closedAt     time.Time
	endsAt       time.Time
	expiresAt    time.Time
	finishReason string
	tickCount    uint64
	captureError uint64
	quotaHit     bool
	samples      []Sample

	captureMu sync.Mutex
	stopOnce  sync.Once
	stop      chan struct{}
}

func (iv *Interval) mode() string {
	if iv.auto {
		return ModeAuto
	}
	return ModeManual
}

// summaryLocked projects metadata; caller holds iv.mu.
func (iv *Interval) summaryLocked() IntervalSummary {
	result := IntervalSummary{
		ID:            iv.id,
		Name:          iv.name,
		Status:        iv.status,
		Mode:          iv.mode(),
		CreatedAt:     iv.createdAt,
		StartedAt:     iv.startedAt,
		RetentionMS:   iv.retention.Milliseconds(),
		MaxSamples:    iv.maxSamples,
		SampleCount:   len(iv.samples),
		StartSequence: 1,
		FinishReason:  iv.finishReason,
		TickCount:     iv.tickCount,
		CaptureErrors: iv.captureError,
		QuotaExceeded: iv.quotaHit,
	}
	if iv.duration > 0 {
		result.DurationMS = iv.duration.Milliseconds()
		end := iv.endsAt
		result.EndsAt = &end
	}
	if iv.period > 0 {
		result.PeriodMS = iv.period.Milliseconds()
	}
	if !iv.closedAt.IsZero() {
		closed := iv.closedAt
		result.ClosedAt = &closed
		expires := iv.expiresAt
		result.ExpiresAt = &expires
		result.EndSequence = uint64(len(iv.samples))
	}
	return result
}

func (iv *Interval) viewLocked() IntervalView {
	summary := iv.summaryLocked()
	view := IntervalView{IntervalSummary: summary, Samples: make([]SampleSummary, 0, len(iv.samples))}
	for _, sample := range iv.samples {
		view.Samples = append(view.Samples, SampleSummary{
			ID:         sample.ID,
			AtUnixNano: sample.CapturedAt.UnixNano(),
			DurationNS: sample.CapturedAt.Sub(sample.StartedAt).Nanoseconds(),
			Process:    sample.Process,
			TaskListed: sample.TaskListed,
			TaskRead:   len(sample.Tasks),
		})
	}
	return view
}

func (iv *Interval) View() IntervalView {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	return iv.viewLocked()
}

func (iv *Interval) Summary() IntervalSummary {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	return iv.summaryLocked()
}

func (iv *Interval) snapshotSamples() []Sample {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	if len(iv.samples) == 0 {
		return nil
	}
	out := make([]Sample, len(iv.samples))
	copy(out, iv.samples)
	return out
}

// appendLocked assigns the interval-local sequence and stores a point. The
// caller holds iv.mu.
func (iv *Interval) appendLocked(sample Sample) Sample {
	seq := uint64(len(iv.samples) + 1)
	sample.ID = seq
	iv.samples = append(iv.samples, sample)
	return sample
}

// appendInterior stores a periodic or manual point while reserving the final
// anchor slot used when the interval finishes.
func (iv *Interval) appendInterior(sample Sample) (Sample, error) {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	if iv.status != IntervalActive {
		return Sample{}, ErrIntervalClosed
	}
	if len(iv.samples) >= iv.maxSamples-1 {
		iv.quotaHit = true
		return Sample{}, ErrIntervalFull
	}
	return iv.appendLocked(sample), nil
}

// appendEnd stores the closing anchor and transitions the interval to closed.
func (iv *Interval) appendEnd(sample Sample, now time.Time, reason string) (IntervalView, error) {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	if iv.status != IntervalActive {
		return iv.viewLocked(), ErrIntervalClosed
	}
	if len(iv.samples) >= iv.maxSamples {
		iv.quotaHit = true
		return iv.viewLocked(), ErrIntervalFull
	}
	iv.appendLocked(sample)
	iv.status = IntervalClosed
	iv.closedAt = now
	iv.finishReason = reason
	iv.expiresAt = now.Add(iv.retention)
	return iv.viewLocked(), nil
}

func (iv *Interval) markExpired() bool {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	if iv.status != IntervalClosed || iv.expiresAt.IsZero() {
		return false
	}
	iv.status = IntervalExpired
	iv.samples = nil
	return true
}

func (iv *Interval) signalStop() {
	iv.stopOnce.Do(func() { close(iv.stop) })
}

// IntervalStore owns all intervals for one process. Its mutex guards the map
// and identity counters; per-interval mutexes guard evidence. Slow sampling
// never holds the store lock.
type IntervalStore struct {
	mu        sync.Mutex
	limits    IntervalLimits
	sample    func() (Sample, error)
	now       func() time.Time
	intervals map[uint64]*Interval
	deleted   map[uint64]struct{}
	lastID    uint64
	closed    bool
	wg        sync.WaitGroup
}

func NewIntervalStore(limits IntervalLimits, sample func() (Sample, error)) *IntervalStore {
	if sample == nil {
		sample = func() (Sample, error) { return Sample{}, errors.New("interval sampler is missing") }
	}
	return &IntervalStore{
		limits:    limits,
		sample:    sample,
		now:       time.Now,
		intervals: make(map[uint64]*Interval),
		deleted:   make(map[uint64]struct{}),
	}
}

// NewLiveIntervalStore wires the real /proc reader and the application
// activity measurement (CPU-independent relay and socket counters).
func NewLiveIntervalStore(reader *Reader, measure func() Activity, limits IntervalLimits) *IntervalStore {
	sample := func() (Sample, error) {
		var before Activity
		if measure != nil {
			before = measure()
		}
		captured, err := reader.Capture()
		if err != nil {
			return Sample{}, err
		}
		if measure != nil {
			captured.Activity = &Bracket{Before: before, After: measure()}
		}
		return captured, nil
	}
	return NewIntervalStore(limits, sample)
}

// Close stops every background runner. In-flight captures finish quickly; the
// store itself is not usable for new intervals afterwards.
func (s *IntervalStore) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for _, iv := range s.intervals {
		iv.signalStop()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *IntervalStore) limitsView() IntervalLimitsView {
	l := s.limits
	return IntervalLimitsView{
		MaxIntervals:       l.MaxIntervals,
		MaxSamples:         l.MaxSamples,
		DefaultRetentionMS: l.DefaultRetention.Milliseconds(),
		MinRetentionMS:     l.MinRetention.Milliseconds(),
		MaxRetentionMS:     l.MaxRetention.Milliseconds(),
		MinPeriodMS:        l.MinPeriod.Milliseconds(),
		MaxPeriodMS:        l.MaxPeriod.Milliseconds(),
		MaxDurationMS:      l.MaxDuration.Milliseconds(),
	}
}

// Create validates the spec, captures the pinned start anchor before publishing
// the interval, and starts the optional periodic runner.
func (s *IntervalStore) Create(spec IntervalSpec) (IntervalView, error) {
	prepared, err := s.limits.Normalize(spec)
	if err != nil {
		return IntervalView{}, err
	}
	// The declaration clock precedes the anchor capture so created_at never
	// trails the anchor's captured_at.
	now := s.now()
	anchor, err := s.sample()
	if err != nil {
		return IntervalView{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return IntervalView{}, errors.New("interval store is closed")
	}
	s.reapLocked(now)
	if s.evidenceCountLocked() >= s.limits.MaxIntervals {
		return IntervalView{}, fmt.Errorf("%w: at most %d intervals may retain evidence", ErrIntervalQuota, s.limits.MaxIntervals)
	}
	if s.lastID == math.MaxUint64 {
		return IntervalView{}, fmt.Errorf("%w: identity space exhausted", ErrIntervalQuota)
	}
	s.lastID++
	id := s.lastID
	iv := &Interval{
		id:         id,
		name:       prepared.Name,
		auto:       prepared.Duration > 0 || prepared.Period > 0,
		createdAt:  now,
		duration:   prepared.Duration,
		period:     prepared.Period,
		retention:  prepared.Retention,
		maxSamples: prepared.MaxSamples,
		status:     IntervalActive,
		startedAt:  anchor.CapturedAt,
		stop:       make(chan struct{}),
	}
	if prepared.Duration > 0 {
		iv.endsAt = now.Add(prepared.Duration)
	}
	anchor.ID = 1
	iv.samples = []Sample{anchor}
	s.intervals[id] = iv
	s.wg.Add(1)
	go s.run(iv)
	return iv.View(), nil
}

// evidenceCountLocked counts intervals still holding evidence (active plus
// closed within retention). Expired tombstones do not consume the quota.
func (s *IntervalStore) evidenceCountLocked() int {
	count := 0
	for _, iv := range s.intervals {
		iv.mu.Lock()
		if iv.status != IntervalExpired {
			count++
		}
		iv.mu.Unlock()
	}
	return count
}

// reapLocked transitions retention-expired closed intervals to tombstones and
// bounds the tombstone ring. Caller holds s.mu.
func (s *IntervalStore) reapLocked(now time.Time) {
	expired := make([]uint64, 0)
	for id, iv := range s.intervals {
		if iv.markExpiredAt(now) {
			expired = append(expired, id)
		}
	}
	if len(expired) <= s.limits.Tombstones {
		return
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i] < expired[j] })
	for _, id := range expired[:len(expired)-s.limits.Tombstones] {
		delete(s.intervals, id)
	}
}

func (iv *Interval) markExpiredAt(now time.Time) bool {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	if iv.status != IntervalClosed || iv.expiresAt.IsZero() || now.Before(iv.expiresAt) {
		return false
	}
	iv.status = IntervalExpired
	iv.samples = nil
	return true
}

// lookupLocked resolves an ID to a live record or the explicit unknown/expired
// sentinel. Caller holds s.mu.
func (s *IntervalStore) lookupLocked(id uint64) (*Interval, error) {
	if _, deleted := s.deleted[id]; deleted {
		return nil, ErrIntervalUnknown
	}
	iv, ok := s.intervals[id]
	if !ok {
		if id == 0 || id > s.lastID {
			return nil, ErrIntervalUnknown
		}
		return nil, ErrIntervalExpired
	}
	iv.mu.Lock()
	status := iv.status
	iv.mu.Unlock()
	if status == IntervalExpired {
		return nil, ErrIntervalExpired
	}
	return iv, nil
}

// rememberDelete records an explicit deletion so subsequent reads answer 404
// rather than the expiry-style 410 used for retention-purged evidence. The
// set is bounded by the tombstone limit. Caller holds s.mu.
func (s *IntervalStore) rememberDelete(id uint64) {
	s.deleted[id] = struct{}{}
	if len(s.deleted) <= s.limits.Tombstones {
		return
	}
	ids := make([]uint64, 0, len(s.deleted))
	for deletedID := range s.deleted {
		ids = append(ids, deletedID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, old := range ids[:len(ids)-s.limits.Tombstones] {
		delete(s.deleted, old)
	}
}

// List returns all retained intervals in ID order plus the effective limits.
func (s *IntervalStore) List() IntervalIndex {
	now := s.now()
	s.mu.Lock()
	s.reapLocked(now)
	ids := make([]uint64, 0, len(s.intervals))
	for id := range s.intervals {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	index := IntervalIndex{
		Intervals: make([]IntervalSummary, 0, len(ids)),
		Limits:    s.limitsView(),
	}
	for _, id := range ids {
		iv := s.intervals[id]
		summary := iv.Summary()
		index.Intervals = append(index.Intervals, summary)
		switch summary.Status {
		case IntervalActive:
			index.Active++
		case IntervalClosed:
			index.Closed++
		}
	}
	s.mu.Unlock()
	return index
}

// View returns one interval detail; expired evidence yields ErrIntervalExpired.
func (s *IntervalStore) View(id uint64) (IntervalView, error) {
	now := s.now()
	s.mu.Lock()
	s.reapLocked(now)
	iv, err := s.lookupLocked(id)
	s.mu.Unlock()
	if err != nil {
		return IntervalView{}, err
	}
	view := iv.View()
	if view.Status == IntervalExpired {
		return IntervalView{}, ErrIntervalExpired
	}
	return view, nil
}

// AddSample captures one interior point into the interval's private log.
func (s *IntervalStore) AddSample(id uint64) (Sample, error) {
	s.mu.Lock()
	s.reapLocked(s.now())
	iv, err := s.lookupLocked(id)
	s.mu.Unlock()
	if err != nil {
		return Sample{}, err
	}
	iv.captureMu.Lock()
	captured, err := s.sample()
	iv.captureMu.Unlock()
	if err != nil {
		return Sample{}, err
	}
	return iv.appendInterior(captured)
}

// Finish captures the closing anchor and finalizes the interval.
func (s *IntervalStore) Finish(id uint64) (IntervalView, error) {
	s.mu.Lock()
	s.reapLocked(s.now())
	iv, err := s.lookupLocked(id)
	s.mu.Unlock()
	if err != nil {
		return IntervalView{}, err
	}
	return s.finish(iv, FinishManual)
}

// Delete discards an interval and its evidence immediately and releases its
// quota slot.
func (s *IntervalStore) Delete(id uint64) error {
	s.mu.Lock()
	iv, ok := s.intervals[id]
	if !ok {
		if _, deleted := s.deleted[id]; deleted {
			s.mu.Unlock()
			return ErrIntervalUnknown
		}
		s.mu.Unlock()
		if id == 0 || id > s.lastID {
			return ErrIntervalUnknown
		}
		return ErrIntervalExpired
	}
	delete(s.intervals, id)
	s.rememberDelete(id)
	s.mu.Unlock()
	iv.signalStop()
	return nil
}

// Samples returns the ordered raw samples of an interval.
func (s *IntervalStore) Samples(id uint64) ([]Sample, error) {
	s.mu.Lock()
	s.reapLocked(s.now())
	iv, err := s.lookupLocked(id)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return iv.snapshotSamples(), nil
}

// SampleAt returns one raw sample by interval-local sequence.
func (s *IntervalStore) SampleAt(id, seq uint64) (Sample, error) {
	samples, err := s.Samples(id)
	if err != nil {
		return Sample{}, err
	}
	for _, sample := range samples {
		if sample.ID == seq {
			return sample, nil
		}
	}
	return Sample{}, ErrIntervalPoint
}

// Window recomputes the interval window from its original anchors. Empty from/to
// select the pinned start and the latest (closing) sample.
func (s *IntervalStore) Window(id, fromSeq, toSeq uint64) (Window, error) {
	samples, err := s.Samples(id)
	if err != nil {
		return Window{}, err
	}
	if len(samples) == 0 {
		return Window{}, ErrIntervalExpired
	}
	from := samples[0]
	to := samples[len(samples)-1]
	if fromSeq != 0 {
		point, ok := findSample(samples, fromSeq)
		if !ok {
			return Window{}, ErrIntervalPoint
		}
		from = point
	}
	if toSeq != 0 {
		point, ok := findSample(samples, toSeq)
		if !ok {
			return Window{}, ErrIntervalPoint
		}
		to = point
	}
	return Compare(from, to)
}

// Series builds the consecutive-window series over the interval's own points.
func (s *IntervalStore) Series(id, step uint64) (Series, error) {
	samples, err := s.Samples(id)
	if err != nil {
		return Series{}, err
	}
	return SeriesFromSamples(samples, step)
}

func findSample(samples []Sample, seq uint64) (Sample, bool) {
	for _, sample := range samples {
		if sample.ID == seq {
			return sample, true
		}
	}
	return Sample{}, false
}

// run drives periodic capture and the optional deadline. It exits when the
// interval is stopped, finalized, or the deadline fires.
func (s *IntervalStore) run(iv *Interval) {
	defer s.wg.Done()

	var ticks <-chan time.Time
	var ticker *time.Ticker
	if iv.period > 0 {
		ticker = time.NewTicker(iv.period)
		ticks = ticker.C
		defer ticker.Stop()
	}
	var deadline <-chan time.Time
	var timer *time.Timer
	if iv.duration > 0 {
		timer = time.NewTimer(iv.duration)
		deadline = timer.C
		defer timer.Stop()
	}
	for {
		select {
		case <-iv.stop:
			return
		case <-deadline:
			_, _ = s.finish(iv, FinishDuration)
			return
		case <-ticks:
			s.tick(iv)
		}
	}
}

func (s *IntervalStore) tick(iv *Interval) {
	iv.mu.Lock()
	if iv.status != IntervalActive {
		iv.mu.Unlock()
		return
	}
	iv.tickCount++
	iv.mu.Unlock()

	iv.captureMu.Lock()
	captured, err := s.sample()
	iv.captureMu.Unlock()
	if err != nil {
		iv.mu.Lock()
		iv.captureError++
		iv.mu.Unlock()
		return
	}
	stored, err := iv.appendInterior(captured)
	if err == nil {
		_ = stored
		return
	}
	if errors.Is(err, ErrIntervalFull) {
		// Capacity is an explicit terminal condition: preserve the closing
		// anchor and report why collection stopped.
		_, _ = s.finish(iv, FinishQuota)
	}
}

// finish captures the closing anchor under the per-interval capture lock so
// the end point is strictly ordered after every preceding capture.
func (s *IntervalStore) finish(iv *Interval, reason string) (IntervalView, error) {
	iv.signalStop()
	iv.captureMu.Lock()
	captured, err := s.sample()
	iv.captureMu.Unlock()
	if err != nil {
		return IntervalView{}, err
	}
	return iv.appendEnd(captured, s.now(), reason)
}

// SeriesFromSamples builds a series from an ordered, contiguous-ID sample log.
func SeriesFromSamples(points []Sample, step uint64) (Series, error) {
	if len(points) < 2 || step == 0 {
		return Series{}, ErrIncomparable
	}
	first := points[0]
	last := points[len(points)-1]
	if last.ID <= first.ID {
		return Series{}, ErrIncomparable
	}
	count := 1 + (last.ID-first.ID-1)/step
	if count > MaxIntervalSeriesWindows {
		return Series{}, fmt.Errorf("%w: maximum is %d", ErrSeriesSize, MaxIntervalSeriesWindows)
	}
	byID := make(map[uint64]Sample, len(points))
	for _, point := range points {
		byID[point.ID] = point
	}
	selected := make([]Sample, 0, count+1)
	selected = append(selected, first)
	for id := first.ID; step < last.ID-id; {
		id += step
		point, ok := byID[id]
		if !ok {
			return Series{}, ErrIncomparable
		}
		selected = append(selected, point)
	}
	selected = append(selected, last)
	return summarize(selected)
}
