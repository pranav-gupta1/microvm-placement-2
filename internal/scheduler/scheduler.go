// Package scheduler decides which vmhost pod a microVM is placed on.
package scheduler

import (
	"errors"
	"fmt"
	"sync"
)

// MinSlotsPerHost is the floor the assignment imposes: a pod virtualises
// several microVMs, never a single one.
const MinSlotsPerHost = 2

// Errors returned by the scheduler.
var (
	ErrNoCapacity      = errors.New("scheduler: no ready host has a free slot")
	ErrUnknownHost     = errors.New("scheduler: unknown host")
	ErrUnknownVM       = errors.New("scheduler: unknown vm")
	ErrDuplicateHost   = errors.New("scheduler: host already exists")
	ErrDuplicateVM     = errors.New("scheduler: vm already placed")
	ErrInvalidCapacity = errors.New("scheduler: host capacity below minimum")
	ErrNoSpareCapacity = errors.New("scheduler: no spare capacity beyond the serving reserve")
)

// HostID identifies a vmhost pod.
type HostID string

// VMID identifies a single placed microVM.
type VMID string

// HostState controls whether a host may receive new microVMs.
type HostState int

// Host lifecycle states. Only HostReady accepts new microVMs; HostDraining
// keeps serving the ones it has so scale-down never orphans a guest.
const (
	HostPending HostState = iota
	HostReady
	HostDraining
)

// String implements fmt.Stringer.
func (s HostState) String() string {
	switch s {
	case HostPending:
		return "Pending"
	case HostReady:
		return "Ready"
	case HostDraining:
		return "Draining"
	default:
		return fmt.Sprintf("HostState(%d)", int(s))
	}
}

// Policy selects among hosts that have free capacity.
type Policy int

// Placement policies. BestFit packs onto the fullest host so the rest drain
// to empty and become reclaimable; WorstFit exists for comparison in tests.
const (
	BestFit Policy = iota
	WorstFit
)

// String implements fmt.Stringer.
func (p Policy) String() string {
	switch p {
	case BestFit:
		return "BestFit"
	case WorstFit:
		return "WorstFit"
	default:
		return fmt.Sprintf("Policy(%d)", int(p))
	}
}

// Class is a microVM's priority class.
//
// Serving microVMs carry user-facing traffic and are never evicted.
// Opportunistic microVMs run latency-tolerant work, such as batch pipelines or
// model training, on capacity serving has paid for but is not using. They are
// evicted the moment serving needs the slot or the host is drained.
type Class int

// Priority classes, highest first.
const (
	Serving Class = iota
	Opportunistic
)

// String implements fmt.Stringer.
func (c Class) String() string {
	switch c {
	case Serving:
		return "serving"
	case Opportunistic:
		return "opportunistic"
	default:
		return fmt.Sprintf("Class(%d)", int(c))
	}
}

// PreemptReason says why an opportunistic microVM lost its slot.
type PreemptReason int

// Preemption reasons.
const (
	// PreemptedForServing means a serving request found no free slot and took
	// this one.
	PreemptedForServing PreemptReason = iota
	// PreemptedForDrain means the host is being scaled down. Opportunistic
	// work never keeps a host alive.
	PreemptedForDrain
)

// String implements fmt.Stringer.
func (r PreemptReason) String() string {
	switch r {
	case PreemptedForServing:
		return "serving"
	case PreemptedForDrain:
		return "drain"
	default:
		return fmt.Sprintf("PreemptReason(%d)", int(r))
	}
}

// PreemptHandler is told about every opportunistic microVM the scheduler
// evicts. It is always called after the scheduler's lock is released, so it may
// call back into the scheduler, and it must not block for long because serving
// admission waits for it.
type PreemptHandler func(vm VMID, host HostID, reason PreemptReason)

// host is the scheduler's private view of a vmhost pod.
type host struct {
	id       HostID
	capacity int
	used     int
	state    HostState
	// opp holds the opportunistic microVMs on this host. used counts them too:
	// a slot is a slot, whoever holds it.
	opp map[VMID]struct{}
}

func (h *host) free() int { return h.capacity - h.used }

// Scheduler tracks host capacity and assigns microVMs to hosts.
type Scheduler struct {
	mu       sync.Mutex
	policy   Policy
	hosts    map[HostID]*host
	assigned map[VMID]HostID
	buckets  []hostSet
	maxCap   int

	// oppVMs is every placed opportunistic microVM. oppHosts is the set of
	// ready hosts holding at least one, which is where a serving request looks
	// for a slot to take when nothing is free.
	oppVMs    map[VMID]struct{}
	oppHosts  hostSet
	onPreempt PreemptHandler
}

// New returns an empty scheduler using the given policy.
func New(policy Policy) *Scheduler {
	return &Scheduler{
		policy:   policy,
		hosts:    make(map[HostID]*host),
		assigned: make(map[VMID]HostID),
		oppVMs:   make(map[VMID]struct{}),
		oppHosts: newHostSet(),
	}
}

// SetPreemptHandler registers the callback told about evicted opportunistic
// microVMs. Without one, evictions still happen but nobody hears about them.
func (s *Scheduler) SetPreemptHandler(h PreemptHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onPreempt = h
}

// AddHost registers a host with the given slot capacity, in HostPending state.
func (s *Scheduler) AddHost(id HostID, capacity int) error {
	if capacity < MinSlotsPerHost {
		return fmt.Errorf("%w: host %s declared %d slots, minimum is %d", ErrInvalidCapacity, id, capacity, MinSlotsPerHost)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.hosts[id]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateHost, id)
	}
	s.growBuckets(capacity)
	s.hosts[id] = &host{id: id, capacity: capacity, state: HostPending, opp: make(map[VMID]struct{})}
	return nil
}

// growBuckets widens the bucket slice so index `capacity` is addressable.
func (s *Scheduler) growBuckets(capacity int) {
	for len(s.buckets) <= capacity {
		s.buckets = append(s.buckets, newHostSet())
	}
	if capacity > s.maxCap {
		s.maxCap = capacity
	}
}

// SetHostState moves a host between pending, ready and draining.
func (s *Scheduler) SetHostState(id HostID, state HostState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	h, ok := s.hosts[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownHost, id)
	}
	if h.state == state {
		return nil
	}
	if h.state == HostReady {
		s.buckets[h.free()].remove(id)
		s.oppHosts.remove(id)
	}
	h.state = state
	if state == HostReady {
		s.buckets[h.free()].add(id)
		if len(h.opp) > 0 {
			s.oppHosts.add(id)
		}
	}
	return nil
}

// RemoveHost forgets a host entirely and returns the IDs of microVMs that were
// running on it.
func (s *Scheduler) RemoveHost(id HostID) ([]VMID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	h, ok := s.hosts[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownHost, id)
	}
	if h.state == HostReady {
		s.buckets[h.free()].remove(id)
	}
	s.oppHosts.remove(id)
	delete(s.hosts, id)

	var orphaned []VMID
	for vm, hostID := range s.assigned {
		if hostID == id {
			orphaned = append(orphaned, vm)
			delete(s.assigned, vm)
			delete(s.oppVMs, vm)
		}
	}
	return orphaned, nil
}

// Place assigns a serving microVM to a host and returns the chosen host.
//
// A free slot is always preferred. When none exists and an opportunistic
// microVM is running somewhere, that microVM is evicted and its slot handed to
// this request: serving never waits behind work that can be redone. The
// eviction is reported to the PreemptHandler after the lock is released.
func (s *Scheduler) Place(vm VMID) (HostID, error) {
	s.mu.Lock()

	if _, exists := s.assigned[vm]; exists {
		s.mu.Unlock()
		return "", fmt.Errorf("%w: %s", ErrDuplicateVM, vm)
	}

	var victim VMID
	id, ok := s.selectHost()
	if !ok {
		id, victim, ok = s.preemptLocked()
		if !ok {
			s.mu.Unlock()
			return "", ErrNoCapacity
		}
	}

	s.occupyLocked(id, vm)
	handler := s.onPreempt
	s.mu.Unlock()

	if victim != "" && handler != nil {
		handler(victim, id, PreemptedForServing)
	}
	return id, nil
}

// PlaceOpportunistic assigns an opportunistic microVM, but only out of spare
// capacity: after placing it, at least reserve slots across ready hosts must
// still be free. The reserve is what keeps preemption rare. Most serving
// arrivals find a free slot and never touch opportunistic work; preemption is
// reserved for bursts the reserve could not cover.
//
// It uses the same best-fit policy as serving, so opportunistic work packs
// onto busy hosts first and empty hosts stay empty for as long as possible.
func (s *Scheduler) PlaceOpportunistic(vm VMID, reserve int) (HostID, error) {
	if reserve < 0 {
		reserve = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.assigned[vm]; exists {
		return "", fmt.Errorf("%w: %s", ErrDuplicateVM, vm)
	}
	if s.freeSlotsLocked()-1 < reserve {
		return "", ErrNoSpareCapacity
	}
	id, ok := s.selectHost()
	if !ok {
		return "", ErrNoSpareCapacity
	}

	s.occupyLocked(id, vm)
	h := s.hosts[id]
	h.opp[vm] = struct{}{}
	s.oppVMs[vm] = struct{}{}
	s.oppHosts.add(id)
	return id, nil
}

// EvictOpportunistic removes every opportunistic microVM from a host and
// reports each to the PreemptHandler. Scale-down calls it on a host it has just
// marked draining, so opportunistic work never holds a host the autoscaler
// wants to give back.
func (s *Scheduler) EvictOpportunistic(id HostID) ([]VMID, error) {
	s.mu.Lock()
	h, ok := s.hosts[id]
	if !ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrUnknownHost, id)
	}
	evicted := make([]VMID, 0, len(h.opp))
	for vm := range h.opp {
		s.vacateLocked(h, vm)
		evicted = append(evicted, vm)
	}
	handler := s.onPreempt
	s.mu.Unlock()

	if handler != nil {
		for _, vm := range evicted {
			handler(vm, id, PreemptedForDrain)
		}
	}
	return evicted, nil
}

// preemptLocked frees one slot by evicting an opportunistic microVM from a
// ready host. It returns the host whose slot is now free and the evicted VM.
func (s *Scheduler) preemptLocked() (HostID, VMID, bool) {
	id, ok := s.oppHosts.any()
	if !ok {
		return "", "", false
	}
	h := s.hosts[id]
	var victim VMID
	for vm := range h.opp {
		victim = vm
		break
	}
	s.vacateLocked(h, victim)
	return id, victim, true
}

// occupyLocked takes one slot on a host for vm.
func (s *Scheduler) occupyLocked(id HostID, vm VMID) {
	h := s.hosts[id]
	if h.state == HostReady {
		s.buckets[h.free()].remove(id)
	}
	h.used++
	if h.state == HostReady {
		s.buckets[h.free()].add(id)
	}
	s.assigned[vm] = id
}

// vacateLocked gives back the slot an opportunistic vm holds on h.
func (s *Scheduler) vacateLocked(h *host, vm VMID) {
	delete(h.opp, vm)
	delete(s.oppVMs, vm)
	delete(s.assigned, vm)
	if h.state == HostReady {
		s.buckets[h.free()].remove(h.id)
	}
	h.used--
	if h.state == HostReady {
		s.buckets[h.free()].add(h.id)
	}
	if len(h.opp) == 0 {
		s.oppHosts.remove(h.id)
	}
}

// freeSlotsLocked counts unoccupied slots across ready hosts from the bucket
// sizes, in O(max slots per host) rather than O(hosts).
func (s *Scheduler) freeSlotsLocked() int {
	free := 0
	for k := 1; k <= s.maxCap; k++ {
		free += k * s.buckets[k].len()
	}
	return free
}

// selectHost applies the policy over the free-slot buckets.
func (s *Scheduler) selectHost() (HostID, bool) {
	if s.policy == WorstFit {
		for k := s.maxCap; k >= 1; k-- {
			if id, ok := s.buckets[k].any(); ok {
				return id, true
			}
		}
		return "", false
	}
	for k := 1; k <= s.maxCap; k++ {
		if id, ok := s.buckets[k].any(); ok {
			return id, true
		}
	}
	return "", false
}

// Release frees the slot a microVM was occupying.
func (s *Scheduler) Release(vm VMID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	id, ok := s.assigned[vm]
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownVM, vm)
	}
	delete(s.assigned, vm)

	h, ok := s.hosts[id]
	if !ok {
		delete(s.oppVMs, vm)
		return nil
	}
	if _, isOpp := h.opp[vm]; isOpp {
		delete(h.opp, vm)
		delete(s.oppVMs, vm)
		if len(h.opp) == 0 {
			s.oppHosts.remove(id)
		}
	}
	if h.state == HostReady {
		s.buckets[h.free()].remove(id)
	}
	h.used--
	if h.state == HostReady {
		s.buckets[h.free()].add(id)
	}
	return nil
}

// Stats is a point-in-time summary of fleet state, used for metrics and for
// the autoscaling signal.
type Stats struct {
	Hosts            int
	ReadyHosts       int
	DrainingHosts    int
	IdleHosts        int
	UnderfilledHosts int
	Capacity         int
	Used             int
	InflightVMs      int

	// ServingVMs and OpportunisticVMs split InflightVMs by class. Autoscaling
	// must use ServingVMs: opportunistic work fills capacity that serving
	// already paid for and must never be the reason the fleet grows.
	ServingVMs       int
	OpportunisticVMs int
	// ServingUsed and OpportunisticUsed split Used, over ready hosts only.
	ServingUsed       int
	OpportunisticUsed int
}

// ServingUtilisation is the fraction of ready-host slots running serving work.
func (s Stats) ServingUtilisation() float64 {
	if s.Capacity == 0 {
		return 0
	}
	return float64(s.ServingUsed) / float64(s.Capacity)
}

// Utilisation is the fraction of ready-host slots currently occupied.
func (s Stats) Utilisation() float64 {
	if s.Capacity == 0 {
		return 0
	}
	return float64(s.Used) / float64(s.Capacity)
}

// Stats returns a snapshot of fleet state.
func (s *Scheduler) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := Stats{
		Hosts:            len(s.hosts),
		InflightVMs:      len(s.assigned),
		OpportunisticVMs: len(s.oppVMs),
	}
	out.ServingVMs = out.InflightVMs - out.OpportunisticVMs
	for _, h := range s.hosts {
		out.Used += h.used
		switch h.state {
		case HostReady:
			out.ReadyHosts++
			out.Capacity += h.capacity
			out.OpportunisticUsed += len(h.opp)
			out.ServingUsed += h.used - len(h.opp)
			switch h.used {
			case 0:
				out.IdleHosts++
			case 1:
				out.UnderfilledHosts++
			}
		case HostDraining:
			out.DrainingHosts++
		case HostPending:
		}
	}
	return out
}

// HostSnapshot is an exported view of a single host, ordered by ID when
// returned from Hosts.
type HostSnapshot struct {
	ID       HostID
	Capacity int
	Used     int
	State    HostState
	// Opportunistic is how many of Used are opportunistic microVMs.
	Opportunistic int
}

// ServingUsed is the number of slots held by serving microVMs.
func (h HostSnapshot) ServingUsed() int { return h.Used - h.Opportunistic }

// Hosts returns a snapshot of every host, useful for the debug endpoint.
func (s *Scheduler) Hosts() []HostSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]HostSnapshot, 0, len(s.hosts))
	for _, h := range s.hosts {
		out = append(out, HostSnapshot{ID: h.id, Capacity: h.capacity, Used: h.used, State: h.state, Opportunistic: len(h.opp)})
	}
	return out
}

// ClassOf returns a placed microVM's priority class.
func (s *Scheduler) ClassOf(vm VMID) (Class, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.assigned[vm]; !ok {
		return 0, false
	}
	if _, ok := s.oppVMs[vm]; ok {
		return Opportunistic, true
	}
	return Serving, true
}

// HostOf returns the host a microVM is placed on.
func (s *Scheduler) HostOf(vm VMID) (HostID, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.assigned[vm]
	return id, ok
}
