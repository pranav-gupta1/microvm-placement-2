package scheduler

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
)

// preemptLog records every eviction the scheduler reports.
type preemptLog struct {
	mu     sync.Mutex
	events []preemptEvent
}

type preemptEvent struct {
	vm     VMID
	host   HostID
	reason PreemptReason
}

func (l *preemptLog) handler(vm VMID, host HostID, reason PreemptReason) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, preemptEvent{vm, host, reason})
}

func (l *preemptLog) snapshot() []preemptEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]preemptEvent(nil), l.events...)
}

func TestOpportunisticRespectsTheServingReserve(t *testing.T) {
	s := New(BestFit)
	readyFleet(t, s, 2, 4) // 8 slots

	// With a reserve of 3, five opportunistic VMs fit and the sixth would
	// leave only two slots free.
	for i := 0; i < 5; i++ {
		if _, err := s.PlaceOpportunistic(VMID(fmt.Sprintf("opp-%d", i)), 3); err != nil {
			t.Fatalf("PlaceOpportunistic(opp-%d) error = %v", i, err)
		}
	}
	if _, err := s.PlaceOpportunistic("opp-5", 3); !errors.Is(err, ErrNoSpareCapacity) {
		t.Fatalf("sixth PlaceOpportunistic error = %v, want ErrNoSpareCapacity", err)
	}
	s.checkInvariants(t)

	st := s.Stats()
	if st.OpportunisticVMs != 5 || st.ServingVMs != 0 || st.OpportunisticUsed != 5 {
		t.Fatalf("stats = %+v, want 5 opportunistic and 0 serving", st)
	}
}

func TestServingUsesFreeSlotsBeforePreempting(t *testing.T) {
	s := New(BestFit)
	log := &preemptLog{}
	s.SetPreemptHandler(log.handler)
	readyFleet(t, s, 2, 4)

	for i := 0; i < 6; i++ {
		if _, err := s.PlaceOpportunistic(VMID(fmt.Sprintf("opp-%d", i)), 0); err != nil {
			t.Fatalf("PlaceOpportunistic error = %v", err)
		}
	}
	// Two slots are still free, so two serving placements evict nothing.
	for i := 0; i < 2; i++ {
		if _, err := s.Place(VMID(fmt.Sprintf("srv-%d", i))); err != nil {
			t.Fatalf("Place error = %v", err)
		}
	}
	if got := len(log.snapshot()); got != 0 {
		t.Fatalf("%d preemptions with free slots available, want 0", got)
	}
	s.checkInvariants(t)
}

func TestServingPreemptsOpportunisticWhenFull(t *testing.T) {
	s := New(BestFit)
	log := &preemptLog{}
	s.SetPreemptHandler(log.handler)
	readyFleet(t, s, 2, 4)

	for i := 0; i < 8; i++ {
		if _, err := s.PlaceOpportunistic(VMID(fmt.Sprintf("opp-%d", i)), 0); err != nil {
			t.Fatalf("PlaceOpportunistic error = %v", err)
		}
	}

	// The fleet is full of opportunistic work. All eight serving requests must
	// still be placed, each by evicting one opportunistic VM.
	for i := 0; i < 8; i++ {
		host, err := s.Place(VMID(fmt.Sprintf("srv-%d", i)))
		if err != nil {
			t.Fatalf("Place(srv-%d) error = %v", i, err)
		}
		events := log.snapshot()
		if len(events) != i+1 {
			t.Fatalf("after %d serving placements, %d preemptions, want %d", i+1, len(events), i+1)
		}
		last := events[len(events)-1]
		if last.reason != PreemptedForServing || last.host != host {
			t.Fatalf("preemption = %+v, want reason serving on host %s", last, host)
		}
		if _, still := s.HostOf(last.vm); still {
			t.Fatalf("evicted VM %s is still placed", last.vm)
		}
		s.checkInvariants(t)
	}

	if _, err := s.Place("srv-8"); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("ninth Place error = %v, want ErrNoCapacity: serving never evicts serving", err)
	}
	st := s.Stats()
	if st.ServingVMs != 8 || st.OpportunisticVMs != 0 {
		t.Fatalf("stats = %+v, want 8 serving and 0 opportunistic", st)
	}
}

func TestEvictOpportunisticClearsADrainingHost(t *testing.T) {
	s := New(BestFit)
	log := &preemptLog{}
	s.SetPreemptHandler(log.handler)
	readyFleet(t, s, 1, 4)

	if _, err := s.Place("srv-0"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := s.PlaceOpportunistic(VMID(fmt.Sprintf("opp-%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetHostState("host-0", HostDraining); err != nil {
		t.Fatal(err)
	}
	evicted, err := s.EvictOpportunistic("host-0")
	if err != nil {
		t.Fatalf("EvictOpportunistic error = %v", err)
	}
	if len(evicted) != 3 {
		t.Fatalf("evicted %d VMs, want 3", len(evicted))
	}
	for _, e := range log.snapshot() {
		if e.reason != PreemptedForDrain {
			t.Fatalf("preemption reason = %s, want drain", e.reason)
		}
	}
	// The serving VM stays; only it holds the host now.
	snap := s.Hosts()[0]
	if snap.Used != 1 || snap.Opportunistic != 0 || snap.ServingUsed() != 1 {
		t.Fatalf("host after eviction = %+v, want one serving VM", snap)
	}
	s.checkInvariants(t)

	if _, err := s.EvictOpportunistic("nope"); !errors.Is(err, ErrUnknownHost) {
		t.Fatalf("EvictOpportunistic(unknown) error = %v, want ErrUnknownHost", err)
	}
}

func TestReleaseOfOpportunisticVM(t *testing.T) {
	s := New(BestFit)
	readyFleet(t, s, 1, 2)
	if _, err := s.PlaceOpportunistic("opp-0", 0); err != nil {
		t.Fatal(err)
	}
	if c, ok := s.ClassOf("opp-0"); !ok || c != Opportunistic {
		t.Fatalf("ClassOf(opp-0) = %v, %v", c, ok)
	}
	if err := s.Release("opp-0"); err != nil {
		t.Fatalf("Release error = %v", err)
	}
	if _, ok := s.ClassOf("opp-0"); ok {
		t.Fatal("released VM still has a class")
	}
	if st := s.Stats(); st.Used != 0 || st.OpportunisticVMs != 0 {
		t.Fatalf("stats after release = %+v", st)
	}
	s.checkInvariants(t)
}

func TestClassAndReasonStrings(t *testing.T) {
	cases := map[string]string{
		Serving.String():             "serving",
		Opportunistic.String():       "opportunistic",
		Class(9).String():            "Class(9)",
		PreemptedForServing.String(): "serving",
		PreemptedForDrain.String():   "drain",
		PreemptReason(9).String():    "PreemptReason(9)",
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("String() = %q, want %q", got, want)
		}
	}
}

// TestInvariantsWithMixedClassesUnderRandomOperations drives every operation in
// random order, with both classes, and checks the bookkeeping after each one.
func TestInvariantsWithMixedClassesUnderRandomOperations(t *testing.T) {
	s := New(BestFit)
	log := &preemptLog{}
	s.SetPreemptHandler(log.handler)
	rng := rand.New(rand.NewPCG(7, 11))

	hosts := 0
	var placed []VMID
	next := 0
	for step := 0; step < 5000; step++ {
		switch op := rng.IntN(10); {
		case op == 0:
			id := HostID(fmt.Sprintf("h-%d", hosts))
			hosts++
			if err := s.AddHost(id, 2+rng.IntN(6)); err != nil {
				t.Fatal(err)
			}
			_ = s.SetHostState(id, HostReady)
		case op == 1 && hosts > 0:
			id := HostID(fmt.Sprintf("h-%d", rng.IntN(hosts)))
			if err := s.SetHostState(id, HostState(rng.IntN(3))); err != nil && !errors.Is(err, ErrUnknownHost) {
				t.Fatal(err)
			}
		case op == 2 && hosts > 0:
			_, _ = s.EvictOpportunistic(HostID(fmt.Sprintf("h-%d", rng.IntN(hosts))))
		case op == 3 && hosts > 0:
			_, _ = s.RemoveHost(HostID(fmt.Sprintf("h-%d", rng.IntN(hosts))))
		case op <= 5:
			vm := VMID(fmt.Sprintf("vm-%d", next))
			next++
			if _, err := s.Place(vm); err == nil {
				placed = append(placed, vm)
			}
		case op <= 7:
			vm := VMID(fmt.Sprintf("vm-%d", next))
			next++
			if _, err := s.PlaceOpportunistic(vm, rng.IntN(4)); err == nil {
				placed = append(placed, vm)
			}
		default:
			if len(placed) > 0 {
				i := rng.IntN(len(placed))
				_ = s.Release(placed[i])
				placed[i] = placed[len(placed)-1]
				placed = placed[:len(placed)-1]
			}
		}
		s.checkInvariants(t)
	}
	if len(log.snapshot()) == 0 {
		t.Fatal("random run never exercised preemption")
	}
}
