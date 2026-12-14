package opportunistic

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pranav-gupta1/microvm-placement/internal/scheduler"
)

func readyFleet(t *testing.T, s *scheduler.Scheduler, n, capacity int) {
	t.Helper()
	for i := 0; i < n; i++ {
		id := scheduler.HostID(fmt.Sprintf("host-%d", i))
		if err := s.AddHost(id, capacity); err != nil {
			t.Fatal(err)
		}
		if err := s.SetHostState(id, scheduler.HostReady); err != nil {
			t.Fatal(err)
		}
	}
}

// fakeClock lets tests decide how much time a run has had.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newHarvester(t *testing.T, s *scheduler.Scheduler, cfg Config) *Harvester {
	t.Helper()
	h, err := New(s, cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	s.SetPreemptHandler(h.OnPreempt)
	return h
}

func TestConfigValidate(t *testing.T) {
	ok := Config{Teams: []Team{{Name: "a", Quota: 1}}}
	ok.applyDefaults()
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"no teams", func(c *Config) { c.Teams = nil }},
		{"empty name", func(c *Config) { c.Teams = []Team{{Quota: 1}} }},
		{"duplicate team", func(c *Config) { c.Teams = []Team{{"a", 1}, {"a", 2}} }},
		{"zero quota", func(c *Config) { c.Teams = []Team{{"a", 0}} }},
		{"reserve fraction too high", func(c *Config) { c.ReserveFraction = 1 }},
		{"negative reserve fraction", func(c *Config) { c.ReserveFraction = -0.1 }},
		{"negative min reserve", func(c *Config) { c.MinReserve = -1 }},
		{"zero checkpoint", func(c *Config) { c.CheckpointInterval = -1 }},
		{"zero tick", func(c *Config) { c.TickInterval = -1 }},
	}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := ok
			tc.mutate(&c)
			if err := c.Validate(); err == nil {
				t.Error("Validate() = nil, want error")
			}
		})
	}
	if _, err := New(nil, ok); err == nil {
		t.Error("New(nil scheduler) = nil error")
	}
}

func TestSubmitValidation(t *testing.T) {
	s := scheduler.New(scheduler.BestFit)
	h := newHarvester(t, s, Config{Teams: []Team{{"ads-training", 2}}})
	for _, j := range []Job{
		{ID: "", Team: "ads-training", Work: time.Second},
		{ID: "x", Team: "ads-training", Work: 0},
		{ID: "x", Team: "nobody", Work: time.Second},
	} {
		if err := h.Submit(j); err == nil {
			t.Errorf("Submit(%+v) = nil, want error", j)
		}
	}
}

func TestFillHonoursReserveAndQuotas(t *testing.T) {
	s := scheduler.New(scheduler.BestFit)
	readyFleet(t, s, 2, 8) // 16 slots
	h := newHarvester(t, s, Config{
		Teams:      []Team{{"ads-training", 3}, {"ads-pipelines", 100}},
		MinReserve: 4,
	})
	for i := 0; i < 20; i++ {
		_ = h.Submit(Job{ID: fmt.Sprintf("t%d", i), Team: "ads-training", Work: time.Hour})
		_ = h.Submit(Job{ID: fmt.Sprintf("p%d", i), Team: "ads-pipelines", Work: time.Hour})
	}

	placed := h.Fill()
	if placed != 12 {
		t.Fatalf("Fill() placed %d, want 12 (16 slots minus a reserve of 4)", placed)
	}
	st := h.Stats()
	if got := st.PerTeam["ads-training"].Running; got != 3 {
		t.Errorf("ads-training running %d, want its quota of 3", got)
	}
	if got := st.PerTeam["ads-pipelines"].Running; got != 9 {
		t.Errorf("ads-pipelines running %d, want 9", got)
	}
	if free := s.Stats().Capacity - s.Stats().Used; free != 4 {
		t.Errorf("%d slots free after Fill, want the reserve of 4", free)
	}
	h.Stop()
	if used := s.Stats().Used; used != 0 {
		t.Errorf("%d slots still held after Stop, want 0", used)
	}
}

func TestPreemptionKeepsCheckpointedProgress(t *testing.T) {
	s := scheduler.New(scheduler.BestFit)
	readyFleet(t, s, 1, 2)
	h := newHarvester(t, s, Config{
		Teams:              []Team{{"ads-training", 10}},
		CheckpointInterval: 100 * time.Millisecond,
	})
	clock := &fakeClock{t: time.Unix(0, 0)}
	h.now = clock.now

	if err := h.Submit(Job{ID: "j", Team: "ads-training", Work: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if h.Fill() != 1 {
		t.Fatal("job was not placed")
	}

	// 350ms in, serving fills the host and takes the job's slot. Three
	// checkpoints have been written, so 300ms is kept and 50ms is lost.
	clock.advance(350 * time.Millisecond)
	if _, err := s.Place("srv-0"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Place("srv-1"); err != nil {
		t.Fatal(err)
	}

	st := h.Stats()
	if st.PreemptedForServing != 1 {
		t.Fatalf("PreemptedForServing = %d, want 1", st.PreemptedForServing)
	}
	if st.UsefulWork != 300*time.Millisecond || st.LostWork != 50*time.Millisecond {
		t.Fatalf("useful %s lost %s, want 300ms and 50ms", st.UsefulWork, st.LostWork)
	}
	if st.Queued != 1 || st.Running != 0 {
		t.Fatalf("queued %d running %d, want the job back in the queue", st.Queued, st.Running)
	}
	h.mu.Lock()
	done := h.queues["ads-training"][0].done
	h.mu.Unlock()
	if done != 300*time.Millisecond {
		t.Fatalf("resumed job starts from %s, want its checkpoint at 300ms", done)
	}

	// Capacity comes back and the job resumes from its checkpoint.
	if err := s.Release("srv-0"); err != nil {
		t.Fatal(err)
	}
	if err := s.Release("srv-1"); err != nil {
		t.Fatal(err)
	}
	if h.Fill() != 1 {
		t.Fatal("preempted job did not resume")
	}
	h.Stop()
}

func TestDrainEvictsAndRequeues(t *testing.T) {
	s := scheduler.New(scheduler.BestFit)
	readyFleet(t, s, 1, 4)
	h := newHarvester(t, s, Config{Teams: []Team{{"ads-experiments", 10}}, MinReserve: 2})
	for i := 0; i < 3; i++ {
		_ = h.Submit(Job{ID: fmt.Sprintf("e%d", i), Team: "ads-experiments", Work: time.Hour})
	}
	if h.Fill() != 2 {
		t.Fatal("want 2 placed with a minimum reserve of 2")
	}
	if err := s.SetHostState("host-0", scheduler.HostDraining); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EvictOpportunistic("host-0"); err != nil {
		t.Fatal(err)
	}
	st := h.Stats()
	if st.PreemptedForDrain != 2 || st.Running != 0 || st.Queued != 3 {
		t.Fatalf("after drain: %+v, want 2 drain preemptions and all 3 jobs queued", st)
	}
	if st.Preemptions() != 2 {
		t.Fatalf("Preemptions() = %d, want 2", st.Preemptions())
	}
	h.Stop()
}

func TestJobsCompleteAndFreeTheirSlots(t *testing.T) {
	s := scheduler.New(scheduler.BestFit)
	readyFleet(t, s, 1, 8)
	h := newHarvester(t, s, Config{
		Teams:        []Team{{"ads-pipelines", 8}},
		TickInterval: 2 * time.Millisecond,
	})
	for i := 0; i < 10; i++ {
		_ = h.Submit(Job{ID: fmt.Sprintf("p%d", i), Team: "ads-pipelines", Work: 20 * time.Millisecond})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.Start(ctx)

	deadline := time.Now().Add(5 * time.Second)
	for h.Stats().Completed < 10 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of 10 jobs completed", h.Stats().Completed)
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.Stop()

	st := h.Stats()
	if st.LostWork != 0 || st.Preemptions() != 0 {
		t.Fatalf("lost %s with %d preemptions on an uncontended fleet", st.LostWork, st.Preemptions())
	}
	if st.UsefulWork < 200*time.Millisecond {
		t.Fatalf("useful work %s, want at least the 200ms submitted", st.UsefulWork)
	}
	if st.LostFraction() != 0 {
		t.Fatalf("LostFraction() = %v, want 0", st.LostFraction())
	}
	if used := s.Stats().Used; used != 0 {
		t.Fatalf("%d slots still held after every job finished", used)
	}
}

func TestStopWithoutStartDoesNotBlock(t *testing.T) {
	s := scheduler.New(scheduler.BestFit)
	h := newHarvester(t, s, Config{Teams: []Team{{"a", 1}}})
	done := make(chan struct{})
	go func() {
		h.Stop()
		h.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop() blocked without Start()")
	}
}
