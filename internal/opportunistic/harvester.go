// Package opportunistic runs latency-tolerant jobs on capacity that serving
// has paid for but is not using.
//
// The serving tier sizes the fleet for its own peak plus headroom, so between
// peaks a large share of slots sit empty. The harvester fills them with jobs
// that can tolerate being stopped: batch pipelines, model training, offline
// experiments. Each job checkpoints its progress at a fixed interval, so when
// serving needs a slot back, or the autoscaler drains the host, the job loses
// at most one interval of work and resumes later from its last checkpoint.
//
// Three rules keep this safe for serving:
//
//   - The scheduler only grants opportunistic slots beyond a reserve of free
//     slots, so most serving arrivals never have to evict anything.
//   - Serving placement evicts opportunistic work instead of waiting for it.
//   - The autoscaler never sees opportunistic demand, so the fleet is never
//     bigger because of it, and drained hosts evict their opportunistic work
//     immediately rather than staying alive for it.
package opportunistic

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/pranav-gupta1/microvm-placement/internal/scheduler"
)

// Defaults for the harvester. The reserve has no default because zero is a
// meaningful choice; the simulator's values are in internal/sim.
const (
	DefaultTickInterval       = 20 * time.Millisecond
	DefaultCheckpointInterval = 250 * time.Millisecond
)

// Team is a tenant with its own job queue and a cap on how many slots its jobs
// may hold at once, so one team's backlog cannot crowd out the others.
type Team struct {
	Name  string
	Quota int
}

// Config tunes the harvester.
type Config struct {
	Teams []Team

	// ReserveFraction of ready slots, and at least MinReserve slots, are kept
	// free for serving bursts. Opportunistic work only ever takes what is left.
	ReserveFraction float64
	MinReserve      int

	// CheckpointInterval is how often a running job saves its progress. A
	// preempted job loses the work done since its last checkpoint.
	CheckpointInterval time.Duration

	// TickInterval is how often the harvester looks for spare capacity.
	TickInterval time.Duration
}

func (c *Config) applyDefaults() {
	if c.TickInterval == 0 {
		c.TickInterval = DefaultTickInterval
	}
	if c.CheckpointInterval == 0 {
		c.CheckpointInterval = DefaultCheckpointInterval
	}
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error {
	if len(c.Teams) == 0 {
		return errors.New("opportunistic: at least one team is required")
	}
	seen := make(map[string]bool, len(c.Teams))
	for _, t := range c.Teams {
		if t.Name == "" {
			return errors.New("opportunistic: team name must not be empty")
		}
		if seen[t.Name] {
			return fmt.Errorf("opportunistic: duplicate team %q", t.Name)
		}
		seen[t.Name] = true
		if t.Quota < 1 {
			return fmt.Errorf("opportunistic: team %q quota must be positive, got %d", t.Name, t.Quota)
		}
	}
	if c.ReserveFraction < 0 || c.ReserveFraction >= 1 {
		return fmt.Errorf("opportunistic: ReserveFraction must be in [0,1), got %v", c.ReserveFraction)
	}
	if c.MinReserve < 0 {
		return fmt.Errorf("opportunistic: MinReserve must not be negative, got %d", c.MinReserve)
	}
	if c.CheckpointInterval <= 0 {
		return fmt.Errorf("opportunistic: CheckpointInterval must be positive, got %s", c.CheckpointInterval)
	}
	if c.TickInterval <= 0 {
		return fmt.Errorf("opportunistic: TickInterval must be positive, got %s", c.TickInterval)
	}
	return nil
}

// Job is a unit of latency-tolerant work: Work is how much slot time it needs
// to finish, ignoring interruptions.
type Job struct {
	ID   string
	Team string
	Work time.Duration
}

// Stats are cumulative counters for the end-of-run report.
type Stats struct {
	Submitted int
	Completed int
	Running   int
	Queued    int

	PreemptedForServing int
	PreemptedForDrain   int

	// UsefulWork is slot time that counts toward a job: checkpointed progress
	// plus the final stretch of every completed job.
	UsefulWork time.Duration
	// LostWork is slot time thrown away because a preemption landed between
	// checkpoints.
	LostWork time.Duration

	PerTeam map[string]TeamStats
}

// TeamStats are per-team counters.
type TeamStats struct {
	Completed  int
	Running    int
	Queued     int
	PeakSlots  int
	UsefulWork time.Duration
}

// Preemptions is the total number of evictions.
func (s Stats) Preemptions() int { return s.PreemptedForServing + s.PreemptedForDrain }

// LostFraction is the share of harvested slot time that was thrown away.
func (s Stats) LostFraction() float64 {
	total := s.UsefulWork + s.LostWork
	if total == 0 {
		return 0
	}
	return float64(s.LostWork) / float64(total)
}

// jobState is a job and how far it has got.
type jobState struct {
	job      Job
	done     time.Duration
	attempts int
}

func (j *jobState) remaining() time.Duration { return j.job.Work - j.done }

// run is one attempt at a job, holding one slot.
type run struct {
	js      *jobState
	vm      scheduler.VMID
	started time.Time
	timer   *time.Timer
}

// Harvester places queued jobs onto spare capacity and keeps them going
// through preemptions.
type Harvester struct {
	cfg   Config
	sched *scheduler.Scheduler
	now   func() time.Time

	mu      sync.Mutex
	queues  map[string][]*jobState
	order   []string
	quota   map[string]int
	running map[scheduler.VMID]*run
	perTeam map[string]*TeamStats
	next    int
	stats   Stats
	started bool
	stopped bool

	kick chan struct{}
	done chan struct{}
}

// New returns a Harvester. Register its OnPreempt with the scheduler so it hears
// about evictions.
func New(sched *scheduler.Scheduler, cfg Config) (*Harvester, error) {
	if sched == nil {
		return nil, errors.New("opportunistic: scheduler must not be nil")
	}
	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	h := &Harvester{
		cfg:     cfg,
		sched:   sched,
		now:     time.Now,
		queues:  make(map[string][]*jobState),
		quota:   make(map[string]int),
		running: make(map[scheduler.VMID]*run),
		perTeam: make(map[string]*TeamStats),
		kick:    make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	for _, t := range cfg.Teams {
		h.order = append(h.order, t.Name)
		h.quota[t.Name] = t.Quota
		h.perTeam[t.Name] = &TeamStats{}
	}
	return h, nil
}

// Submit queues a job.
func (h *Harvester) Submit(job Job) error {
	if job.ID == "" {
		return errors.New("opportunistic: job ID must not be empty")
	}
	if job.Work <= 0 {
		return fmt.Errorf("opportunistic: job %s work must be positive", job.ID)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.quota[job.Team]; !ok {
		return fmt.Errorf("opportunistic: unknown team %q", job.Team)
	}
	h.queues[job.Team] = append(h.queues[job.Team], &jobState{job: job})
	h.stats.Submitted++
	h.kickLocked()
	return nil
}

// Start runs the placement loop until ctx is cancelled or Stop is called.
func (h *Harvester) Start(ctx context.Context) {
	h.mu.Lock()
	if h.started {
		h.mu.Unlock()
		return
	}
	h.started = true
	h.mu.Unlock()
	go func() {
		defer close(h.done)
		ticker := time.NewTicker(h.cfg.TickInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-h.kick:
			}
			h.mu.Lock()
			stopped := h.stopped
			h.mu.Unlock()
			if stopped {
				return
			}
			h.Fill()
		}
	}()
}

// Kick asks the loop to look for capacity now, for example because a host just
// went ready.
func (h *Harvester) Kick() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.kickLocked()
}

func (h *Harvester) kickLocked() {
	select {
	case h.kick <- struct{}{}:
	default:
	}
}

// Fill places queued jobs until spare capacity, quotas or the queues run out.
// Teams take turns, one job each, so placement is fair across teams.
func (h *Harvester) Fill() int {
	stats := h.sched.Stats()
	reserve := int(math.Ceil(h.cfg.ReserveFraction * float64(stats.Capacity)))
	if reserve < h.cfg.MinReserve {
		reserve = h.cfg.MinReserve
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped {
		return 0
	}

	placed := 0
	for {
		progress := false
		for _, team := range h.order {
			if len(h.queues[team]) == 0 || h.perTeam[team].Running >= h.quota[team] {
				continue
			}
			js := h.queues[team][0]
			js.attempts++
			h.next++
			vm := scheduler.VMID(fmt.Sprintf("job-%s-a%d-%d", js.job.ID, js.attempts, h.next))
			if _, err := h.sched.PlaceOpportunistic(vm, reserve); err != nil {
				js.attempts--
				return placed
			}
			h.queues[team] = h.queues[team][1:]
			h.startLocked(js, vm)
			placed++
			progress = true
		}
		if !progress {
			return placed
		}
	}
}

// startLocked begins one attempt at a job on a slot already placed for it.
func (h *Harvester) startLocked(js *jobState, vm scheduler.VMID) {
	r := &run{js: js, vm: vm, started: h.now()}
	h.running[vm] = r
	ts := h.perTeam[js.job.Team]
	ts.Running++
	if ts.Running > ts.PeakSlots {
		ts.PeakSlots = ts.Running
	}
	r.timer = time.AfterFunc(js.remaining(), func() { h.complete(vm) })
}

// complete finishes a job whose remaining work has elapsed.
func (h *Harvester) complete(vm scheduler.VMID) {
	h.mu.Lock()
	r, ok := h.running[vm]
	if !ok {
		h.mu.Unlock()
		return
	}
	delete(h.running, vm)
	elapsed := h.now().Sub(r.started)
	if rem := r.js.remaining(); elapsed > rem {
		elapsed = rem
	}
	r.js.done += elapsed
	ts := h.perTeam[r.js.job.Team]
	ts.Running--
	ts.Completed++
	ts.UsefulWork += elapsed
	h.stats.Completed++
	h.stats.UsefulWork += elapsed
	h.kickLocked()
	h.mu.Unlock()

	// The slot may already be gone if serving took it in the instant between
	// the timer firing and here. The work finished either way.
	_ = h.sched.Release(vm)
}

// OnPreempt is the scheduler.PreemptHandler. The evicted job keeps its last
// checkpoint, loses the work after it, and goes back to the front of its
// team's queue so it resumes as soon as capacity allows.
func (h *Harvester) OnPreempt(vm scheduler.VMID, _ scheduler.HostID, reason scheduler.PreemptReason) {
	h.mu.Lock()
	defer h.mu.Unlock()

	r, ok := h.running[vm]
	if !ok {
		return
	}
	delete(h.running, vm)
	r.timer.Stop()

	elapsed := h.now().Sub(r.started)
	if rem := r.js.remaining(); elapsed > rem {
		elapsed = rem
	}
	saved := elapsed.Truncate(h.cfg.CheckpointInterval)
	lost := elapsed - saved
	r.js.done += saved

	team := r.js.job.Team
	ts := h.perTeam[team]
	ts.Running--
	ts.UsefulWork += saved
	h.stats.UsefulWork += saved
	h.stats.LostWork += lost
	switch reason {
	case scheduler.PreemptedForServing:
		h.stats.PreemptedForServing++
	case scheduler.PreemptedForDrain:
		h.stats.PreemptedForDrain++
	}

	if !h.stopped {
		h.queues[team] = append([]*jobState{r.js}, h.queues[team]...)
	}
}

// Stop halts placement, releases every slot the harvester holds, and waits for
// the loop to exit. Work in progress is counted as useful: it was not thrown
// away, the run simply ended.
func (h *Harvester) Stop() {
	h.mu.Lock()
	started := h.started
	if h.stopped {
		h.mu.Unlock()
		if started {
			<-h.done
		}
		return
	}
	h.stopped = true
	now := h.now()
	vms := make([]scheduler.VMID, 0, len(h.running))
	for vm, r := range h.running {
		r.timer.Stop()
		elapsed := now.Sub(r.started)
		if rem := r.js.remaining(); elapsed > rem {
			elapsed = rem
		}
		r.js.done += elapsed
		ts := h.perTeam[r.js.job.Team]
		ts.Running--
		ts.UsefulWork += elapsed
		h.stats.UsefulWork += elapsed
		delete(h.running, vm)
		vms = append(vms, vm)
	}
	h.kickLocked()
	h.mu.Unlock()

	for _, vm := range vms {
		_ = h.sched.Release(vm)
	}
	if started {
		<-h.done
	}
}

// Stats returns a snapshot of the counters.
func (h *Harvester) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.stats
	out.Running = len(h.running)
	out.PerTeam = make(map[string]TeamStats, len(h.perTeam))
	for name, ts := range h.perTeam {
		t := *ts
		t.Queued = len(h.queues[name])
		out.Queued += t.Queued
		out.PerTeam[name] = t
	}
	return out
}
