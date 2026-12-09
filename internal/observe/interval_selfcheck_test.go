package observe

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// selfCheckClock is a controllable clock for deterministic expiry tests.
type selfCheckClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *selfCheckClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *selfCheckClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// selfCheckSampler emits ordered synthetic samples: every capture advances the
// clock by 100ms and adds 10 process ticks at 100 Hz, which is exactly one
// logical CPU core at 100%.
type selfCheckSampler struct {
	clock *selfCheckClock
	mu    sync.Mutex
	n     uint64
}

func (s *selfCheckSampler) capture() (Sample, error) {
	s.mu.Lock()
	n := s.n
	s.n++
	s.mu.Unlock()
	at := s.clock.now()
	captured := at.Add(100 * time.Millisecond)
	s.clock.advance(100 * time.Millisecond)
	ticks := 10 * (n + 1)
	return Sample{
		StartedAt:      captured.Add(-2 * time.Millisecond),
		CapturedAt:     captured,
		TicksPerSecond: 100,
		Process: Proc{
			ID:          100,
			State:       "R",
			StartTicks:  50,
			UserTicks:   ticks,
			SystemTicks: 0,
		},
		Tasks: []Task{{
			Proc:     Proc{ID: 11, StartTicks: 500, UserTicks: ticks},
			Switches: &Switches{Voluntary: n * 3, Involuntary: n},
			Schedule: &Schedule{RunNS: uint64(n) * 1_000_000, WaitNS: uint64(n) * 2_000_000, Slices: n + 1},
		}},
		TaskListed: 1,
		TaskLimit:  64,
	}, nil
}

func selfCheckLimits() IntervalLimits {
	limits := DefaultIntervalLimits()
	limits.MaxIntervals = 8
	limits.MaxSamples = 16
	limits.MinRetention = time.Millisecond
	limits.DefaultRetention = time.Minute
	limits.MaxRetention = time.Hour
	limits.Tombstones = 8
	return limits
}

func TestSelfCheckParallelIntervalsAreIndependentAndRecompute(t *testing.T) {
	clock := &selfCheckClock{t: time.Unix(1700000000, 0)}
	store := NewIntervalStore(selfCheckLimits(), (&selfCheckSampler{clock: clock}).capture)
	store.now = clock.now
	defer store.Close()

	a, err := store.Create(IntervalSpec{Name: "operator-a"})
	if err != nil || a.ID != 1 || a.Status != IntervalActive || a.SampleCount != 1 || a.StartSequence != 1 {
		t.Fatalf("create A: %+v %v", a, err)
	}
	b, err := store.Create(IntervalSpec{Name: "operator-b"})
	if err != nil || b.ID != 2 {
		t.Fatalf("create B: %+v %v", b, err)
	}
	if _, err := store.AddSample(a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AddSample(a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AddSample(b.ID); err != nil {
		t.Fatal(err)
	}

	aSamples, err := store.Samples(a.ID)
	if err != nil || len(aSamples) != 3 {
		t.Fatalf("A samples: %d %v", len(aSamples), err)
	}
	for i, sample := range aSamples {
		if sample.ID != uint64(i+1) {
			t.Fatalf("A sequence %d has id %d", i, sample.ID)
		}
	}
	bSamples, err := store.Samples(b.ID)
	if err != nil || len(bSamples) != 2 || bSamples[0].ID != 1 || bSamples[1].ID != 2 {
		t.Fatalf("B samples: %+v %v", bSamples, err)
	}

	closedA, err := store.Finish(a.ID)
	if err != nil || closedA.Status != IntervalClosed || closedA.FinishReason != FinishManual ||
		closedA.SampleCount != 4 || closedA.EndSequence != 4 {
		t.Fatalf("finish A: %+v %v", closedA, err)
	}
	windowA, err := store.Window(a.ID, 0, 0)
	if err != nil {
		t.Fatalf("window A: %v", err)
	}
	if windowA.From != 1 || windowA.To != 4 || windowA.PID != 100 ||
		windowA.CPUOneCorePercent < 99 || windowA.CPUOneCorePercent > 101 {
		t.Fatalf("window A: %+v", windowA)
	}
	if windowA.StableTasks != 1 || windowA.AppearedTasks != 0 || windowA.MissingTasks != 0 ||
		windowA.UnmeasuredSwitches != 0 || windowA.TaskCoveragePartial {
		t.Fatalf("coverage A: stable=%d appeared=%d missing=%d unsw=%d partial=%v",
			windowA.StableTasks, windowA.AppearedTasks, windowA.MissingTasks, windowA.UnmeasuredSwitches, windowA.TaskCoveragePartial)
	}
	if windowA.TaskSwitches.Voluntary == 0 || windowA.TaskSchedule.RunNS == 0 {
		t.Fatalf("task counters A: %+v %+v", windowA.TaskSwitches, windowA.TaskSchedule)
	}
	partialFrom, err := store.Window(a.ID, 2, 0)
	if err != nil || partialFrom.From != 2 || partialFrom.To != 4 || partialFrom.CPUOneCorePercent < 99 {
		t.Fatalf("partial from window: %+v %v", partialFrom, err)
	}
	partialTo, err := store.Window(a.ID, 0, 2)
	if err != nil || partialTo.From != 1 || partialTo.To != 2 || partialTo.CPUOneCorePercent < 99 {
		t.Fatalf("partial to window: %+v %v", partialTo, err)
	}

	closedB, err := store.Finish(b.ID)
	if err != nil || closedB.SampleCount != 3 || closedB.EndSequence != 3 {
		t.Fatalf("finish B: %+v %v", closedB, err)
	}
	windowB, err := store.Window(b.ID, 0, 0)
	if err != nil || windowB.From != 1 || windowB.To != 3 || windowB.CPUOneCorePercent < 99 {
		t.Fatalf("window B: %+v %v", windowB, err)
	}

	seriesA, err := store.Series(a.ID, 1)
	if err != nil || len(seriesA.Intervals) != 3 {
		t.Fatalf("series A: %+v %v", seriesA, err)
	}
	if seriesA.Total.From != 1 || seriesA.Total.To != 4 || seriesA.Total.CPUOneCorePercent < 99 {
		t.Fatalf("series total: %+v", seriesA.Total)
	}

	index := store.List()
	if len(index.Intervals) != 2 || index.Active != 0 || index.Closed != 2 || index.Limits.MaxIntervals != 8 {
		t.Fatalf("index: %+v", index)
	}
}

func TestSelfCheckQuotaCapAndDeleteReleasesSlot(t *testing.T) {
	clock := &selfCheckClock{t: time.Unix(1700000000, 0)}
	limits := selfCheckLimits()
	limits.MaxIntervals = 2
	limits.MaxSamples = 3
	store := NewIntervalStore(limits, (&selfCheckSampler{clock: clock}).capture)
	store.now = clock.now
	defer store.Close()

	first, err := store.Create(IntervalSpec{})
	if err != nil || first.ID != 1 {
		t.Fatalf("create first: %+v %v", first, err)
	}
	second, err := store.Create(IntervalSpec{})
	if err != nil || second.ID != 2 {
		t.Fatalf("create second: %+v %v", second, err)
	}
	if _, err := store.Create(IntervalSpec{}); !errors.Is(err, ErrIntervalQuota) {
		t.Fatalf("third create want ErrIntervalQuota, got %v", err)
	}
	if err := store.Delete(second.ID); err != nil {
		t.Fatal(err)
	}
	third, err := store.Create(IntervalSpec{})
	if err != nil || third.ID != 3 {
		t.Fatalf("create after delete: %+v %v", third, err)
	}
	if _, err := store.View(999); !errors.Is(err, ErrIntervalUnknown) {
		t.Fatalf("missing view want ErrIntervalUnknown, got %v", err)
	}
	store.Close()

	capClock := &selfCheckClock{t: time.Unix(1700000000, 0)}
	capLimits := selfCheckLimits()
	capLimits.MaxIntervals = 4
	capLimits.MaxSamples = 3
	capStore := NewIntervalStore(capLimits, (&selfCheckSampler{clock: capClock}).capture)
	capStore.now = capClock.now
	defer capStore.Close()

	capped, err := capStore.Create(IntervalSpec{MaxSamples: 3})
	if err != nil {
		t.Fatal(err)
	}
	if capped.MaxSamples != 3 || capped.SampleCount != 1 {
		t.Fatalf("capped view: %+v", capped)
	}
	if _, err := capStore.AddSample(capped.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := capStore.AddSample(capped.ID); !errors.Is(err, ErrIntervalFull) {
		t.Fatalf("second interior want ErrIntervalFull, got %v", err)
	}
	closed, err := capStore.Finish(capped.ID)
	if err != nil || closed.SampleCount != 3 || closed.EndSequence != 3 || !closed.QuotaExceeded {
		t.Fatalf("finish capped: %+v %v", closed, err)
	}
	if _, err := capStore.Window(capped.ID, 0, 0); err != nil {
		t.Fatalf("window after cap: %v", err)
	}
	if _, err := capStore.Create(IntervalSpec{MaxSamples: 1}); !errors.Is(err, ErrIntervalSpec) {
		t.Fatalf("max_samples=1 want ErrIntervalSpec, got %v", err)
	}
}

func TestSelfCheckExpiryIsExplicit(t *testing.T) {
	clock := &selfCheckClock{t: time.Unix(1700000000, 0)}
	limits := selfCheckLimits()
	limits.DefaultRetention = time.Second
	limits.Tombstones = 0
	store := NewIntervalStore(limits, (&selfCheckSampler{clock: clock}).capture)
	store.now = clock.now
	defer store.Close()

	view, err := store.Create(IntervalSpec{Retention: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	closed, err := store.Finish(view.ID)
	if err != nil || closed.Status != IntervalClosed {
		t.Fatalf("finish: %+v %v", closed, err)
	}
	if _, err := store.View(view.ID); err != nil {
		t.Fatalf("not yet expired: %v", err)
	}
	clock.advance(2 * time.Second)
	if _, err := store.View(view.ID); !errors.Is(err, ErrIntervalExpired) {
		t.Fatalf("after retention want ErrIntervalExpired, got %v", err)
	}
	// The tombstone ring with zero slots purges the record; the ID space still
	// remembers it, so access remains an explicit 410-style expiry.
	if _, err := store.Window(view.ID, 0, 0); !errors.Is(err, ErrIntervalExpired) {
		t.Fatalf("window after purge want ErrIntervalExpired, got %v", err)
	}
}

func TestSelfCheckAutoDurationAndQuotaClose(t *testing.T) {
	limits := DefaultIntervalLimits()
	limits.MaxIntervals = 4
	limits.MaxSamples = 16
	limits.MinPeriod = time.Millisecond

	store := NewIntervalStore(limits, newSelfCheckRealSampler())
	defer store.Close()

	timed, err := store.Create(IntervalSpec{Duration: 250 * time.Millisecond, Period: 20 * time.Millisecond, MaxSamples: 16})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		view, err := store.View(timed.ID)
		if err == nil && view.Status == IntervalClosed {
			if view.FinishReason != FinishDuration || view.SampleCount < 3 {
				t.Fatalf("auto duration view: %+v", view)
			}
			window, err := store.Window(timed.ID, 0, 0)
			if err != nil || window.ElapsedNS <= 0 || window.CPUOneCorePercent < 0 {
				t.Fatalf("auto window: %+v %v", window, err)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if view, _ := store.View(timed.ID); view.Status != IntervalClosed {
		t.Fatalf("duration interval did not close: %+v", view)
	}

	capped, err := store.Create(IntervalSpec{Duration: 5 * time.Second, Period: 5 * time.Millisecond, MaxSamples: 4})
	if err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		view, err := store.View(capped.ID)
		if err == nil && view.Status == IntervalClosed {
			if view.FinishReason != FinishQuota || !view.QuotaExceeded || view.SampleCount != 4 {
				t.Fatalf("quota auto close: %+v", view)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if view, _ := store.View(capped.ID); view.Status != IntervalClosed {
		t.Fatalf("quota interval did not close: %+v", view)
	}
}

func TestSelfCheckSeriesBounds(t *testing.T) {
	points := make([]Sample, 70)
	for i := range points {
		points[i] = Sample{ID: uint64(i + 1), CapturedAt: time.Unix(1000, int64(i)*int64(time.Millisecond)),
			StartedAt: time.Unix(1000, int64(i)*int64(time.Millisecond)-1), TicksPerSecond: 100,
			Process: Proc{ID: 1, StartTicks: 1, UserTicks: uint64(i)}}
	}
	if _, err := SeriesFromSamples(points, 1); !errors.Is(err, ErrSeriesSize) {
		t.Fatalf("70 points step 1 want ErrSeriesSize, got %v", err)
	}
	short := points[:10]
	series, err := SeriesFromSamples(short, 2)
	if err != nil || len(series.Intervals) != 5 {
		t.Fatalf("step 2 series: intervals=%d %+v %v", len(series.Intervals), series, err)
	}
	if _, err := SeriesFromSamples(short, 0); !errors.Is(err, ErrIncomparable) {
		t.Fatalf("zero step want ErrIncomparable, got %v", err)
	}
}

// selfCheckRealSampler produces time-based samples for timer-driven tests.
type selfCheckRealSampler struct {
	mu sync.Mutex
	n  uint64
}

func newSelfCheckRealSampler() func() (Sample, error) {
	s := &selfCheckRealSampler{}
	return s.capture
}

func (s *selfCheckRealSampler) capture() (Sample, error) {
	s.mu.Lock()
	s.n++
	n := s.n
	s.mu.Unlock()
	now := time.Now()
	return Sample{
		StartedAt:      now.Add(-time.Millisecond),
		CapturedAt:     now,
		TicksPerSecond: 100,
		Process:        Proc{ID: 1, StartTicks: 1, UserTicks: n * 7},
		Tasks:          []Task{{Proc: Proc{ID: 2, StartTicks: 1, UserTicks: n * 7}}},
		TaskListed:     1,
	}, nil
}
