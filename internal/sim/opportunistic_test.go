package sim

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/pranav-gupta1/microvm-placement/internal/opportunistic"
)

// adsTeams is the preemptible workload: three teams with different appetites.
// Experiments has a deliberately small quota so the report shows quotas
// binding rather than every team simply taking whatever is free.
func adsTeams() []opportunistic.Team {
	return []opportunistic.Team{
		{Name: "ads-model-training", Quota: 400},
		{Name: "ads-batch-pipelines", Quota: 250},
		{Name: "ads-experiments", Quota: 60},
	}
}

// withOpportunistic adds a backlog large enough never to run dry. Job work is
// compressed in the same proportion as the rest of the run: a 2 second mean
// against a 500 ms serving lifetime.
func withOpportunistic(cfg Config) Config {
	cfg.Opportunistic = &OpportunisticConfig{
		Harvester: opportunistic.Config{
			Teams:              adsTeams(),
			ReserveFraction:    0.05,
			MinReserve:         cfg.SlotsPerHost,
			CheckpointInterval: 250 * time.Millisecond,
			TickInterval:       10 * time.Millisecond,
		},
		JobsPerTeam: 6000,
		MeanWork:    2 * time.Second,
	}
	return cfg
}

func reportOpportunistic(t *testing.T, res Result) {
	t.Helper()
	o := res.Opportunistic
	if o == nil {
		return
	}
	teams := make([]string, 0, len(o.PerTeam))
	for name := range o.PerTeam {
		teams = append(teams, name)
	}
	sort.Strings(teams)
	lines := ""
	for _, name := range teams {
		ts := o.PerTeam[name]
		lines += fmt.Sprintf("\n    %-20s completed %5d  peak slots %4d  useful %8.1fs",
			name, ts.Completed, ts.PeakSlots, ts.UsefulWork.Seconds())
	}
	t.Logf("  opportunistic\n"+
		"    jobs completed     %d\n"+
		"    useful work        %.1f slot-seconds\n"+
		"    lost work          %.1f slot-seconds (%.2f%% of harvested)\n"+
		"    preemptions        %d  (for serving %d, for drain %d)"+
		"%s",
		o.Completed,
		o.UsefulWork.Seconds(),
		o.LostWork.Seconds(), o.LostFraction()*100,
		o.Preemptions(), o.PreemptedForServing, o.PreemptedForDrain,
		lines)
}

func reportUtilisation(t *testing.T, res Result) {
	t.Helper()
	t.Logf("  slot utilisation   serving %.1f%%  total %.1f%%",
		res.ServingUtilisation()*100, res.TotalUtilisation()*100)
}

// writeTimeline saves the sampled timeline as CSV when SIM_TIMELINE_DIR is set,
// for docs/plot_timeline.py.
func writeTimeline(t *testing.T, name string, res Result) {
	t.Helper()
	dir := os.Getenv("SIM_TIMELINE_DIR")
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	f, err := os.Create(filepath.Join(dir, name+".csv"))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"elapsed_s", "offered_rps", "ready_hosts", "idle_hosts", "slots_total", "serving_used", "opportunistic_used", "queue_depth", "dropped"})
	for _, s := range res.Timeline {
		_ = w.Write([]string{
			strconv.FormatFloat(s.Elapsed.Seconds(), 'f', 3, 64),
			strconv.FormatFloat(s.OfferedRate, 'f', 1, 64),
			strconv.Itoa(s.ReadyHosts),
			strconv.Itoa(s.IdleHosts),
			strconv.Itoa(s.SlotsTotal),
			strconv.Itoa(s.ServingUsed),
			strconv.Itoa(s.OpportunisticUsed),
			strconv.Itoa(s.QueueDepth),
			strconv.FormatUint(s.Dropped, 10),
		})
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// assertServingUntouched is the whole point: opportunistic work must not cost
// serving a single placement.
func assertServingUntouched(t *testing.T, res Result) {
	t.Helper()
	if res.Dropped != 0 {
		t.Errorf("serving dropped %d requests with opportunistic work running, want 0", res.Dropped)
	}
	if res.PlacementRate() != 1.0 {
		t.Errorf("serving placement rate = %.6f with opportunistic work running, want exactly 1.0", res.PlacementRate())
	}
}

func TestOpportunisticConfigValidate(t *testing.T) {
	base := withOpportunistic(config(time.Second, 100, 100*time.Millisecond))
	for name, mutate := range map[string]func(*OpportunisticConfig){
		"no jobs":        func(o *OpportunisticConfig) { o.JobsPerTeam = 0 },
		"zero work":      func(o *OpportunisticConfig) { o.MeanWork = 0 },
		"bad harvester":  func(o *OpportunisticConfig) { o.Harvester.Teams = nil },
		"negative quota": func(o *OpportunisticConfig) { o.Harvester.Teams = []opportunistic.Team{{Name: "a", Quota: -1}} },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			o := *base.Opportunistic
			mutate(&o)
			cfg.Opportunistic = &o
			if _, err := Run(context.Background(), cfg); err == nil {
				t.Error("Run() = nil error, want a validation error")
			}
		})
	}
}

// TestOpportunisticModestRamp is the fast always-on version.
func TestOpportunisticModestRamp(t *testing.T) {
	cfg := withOpportunistic(config(2*time.Second, 200, 400*time.Millisecond))
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	report(t, "modest double ramp, 200 rps peak, with opportunistic work", res)
	reportUtilisation(t, res)
	reportOpportunistic(t, res)

	assertServingUntouched(t, res)
	if res.Opportunistic == nil || res.Opportunistic.UsefulWork <= 0 {
		t.Fatal("no opportunistic work was done")
	}
	if res.TotalUtilisation() <= res.ServingUtilisation() {
		t.Errorf("total utilisation %.3f not above serving %.3f", res.TotalUtilisation(), res.ServingUtilisation())
	}
	if res.OpportunisticSlotSeconds <= 0 {
		t.Error("timeline recorded no opportunistic occupancy")
	}
}

// TestOpportunisticHarvestsIdleCapacityAtPeakRPS runs the headline 1000 rps
// double ramp twice on the same seed, once serving-only and once with a
// preemptible backlog, and compares them.
func TestOpportunisticHarvestsIdleCapacityAtPeakRPS(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the paired 1000 rps runs in short mode")
	}
	base := config(8*time.Second, 1000, 1500*time.Millisecond)

	before, err := Run(context.Background(), base)
	if err != nil {
		t.Fatalf("serving-only Run() error = %v", err)
	}
	report(t, "serving only, 1000 rps peak", before)
	reportUtilisation(t, before)
	writeTimeline(t, "serving-only", before)

	after, err := Run(context.Background(), withOpportunistic(base))
	if err != nil {
		t.Fatalf("with-opportunistic Run() error = %v", err)
	}
	report(t, "serving + opportunistic, 1000 rps peak", after)
	reportUtilisation(t, after)
	reportOpportunistic(t, after)
	writeTimeline(t, "with-opportunistic", after)

	assertServingUntouched(t, before)
	assertServingUntouched(t, after)

	// The fleet must not grow to accommodate opportunistic work.
	if ratio := after.HostSeconds / before.HostSeconds; ratio > 1.10 {
		t.Errorf("host-seconds grew %.1f%% with opportunistic work, want within 10%%", (ratio-1)*100)
	}
	// The spare capacity must actually be used.
	if gain := after.TotalUtilisation() - before.TotalUtilisation(); gain < 0.15 {
		t.Errorf("utilisation rose %.1f points, want at least 15", gain*100)
	}
	if after.IdleFraction() >= before.IdleFraction() {
		t.Errorf("idle host fraction %.3f not below serving-only %.3f", after.IdleFraction(), before.IdleFraction())
	}
	// Checkpointing has to keep wasted work small.
	if lf := after.Opportunistic.LostFraction(); lf > 0.10 {
		t.Errorf("%.1f%% of harvested slot time was lost to preemption, want under 10%%", lf*100)
	}
	// Serving tail latency: preemption is a bookkeeping step, so p99 admission
	// wait should not move by more than noise.
	if limit := before.WaitP99 + before.WaitP99/2 + 50*time.Millisecond; after.WaitP99 > limit {
		t.Errorf("serving p99 wait %s with opportunistic work, serving-only %s", after.WaitP99, before.WaitP99)
	}

	t.Logf("summary\n"+
		"  %-26s %16s %22s\n"+
		"  %-26s %16s %22s\n"+
		"  %-26s %16.1f %22.1f\n"+
		"  %-26s %15.1f%% %21.1f%%\n"+
		"  %-26s %15.1f%% %21.1f%%\n"+
		"  %-26s %16s %22s\n"+
		"  %-26s %16s %22s",
		"", "serving only", "serving + opportunistic",
		"serving placed", fmt.Sprintf("%d/%d", before.Placed, before.Offered), fmt.Sprintf("%d/%d", after.Placed, after.Offered),
		"host-seconds", before.HostSeconds, after.HostSeconds,
		"idle host time", before.IdleFraction()*100, after.IdleFraction()*100,
		"slot utilisation", before.TotalUtilisation()*100, after.TotalUtilisation()*100,
		"serving p99 wait", before.WaitP99.Round(time.Millisecond), after.WaitP99.Round(time.Millisecond),
		"opportunistic work done", "0", fmt.Sprintf("%.0f slot-s", after.Opportunistic.UsefulWork.Seconds()))
}
