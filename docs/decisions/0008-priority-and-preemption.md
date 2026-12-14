# 8. Spare capacity runs preemptible work, and serving always wins

Status: accepted

## Context

The serving fleet is sized for its own peak plus headroom: target utilisation is
80%, scale-down waits out a stabilisation window, and a pod is paid for from the
moment it starts until it is reaped. All three are deliberate, and together they
leave 30.7% of host time running nothing during the 1000 rps double ramp.

That idle time is the price of never dropping a request, so the fix is not to
shrink the fleet. It is to give the idle slots work that can be interrupted:
batch pipelines, model training, offline experiments. The constraint is that
none of it may cost serving a single placement or any tail latency.

## Decision

Two priority classes share one scheduler: **serving** and **opportunistic**.

**Serving always wins.** A serving request takes a free slot if one exists. If
none does and an opportunistic microVM is running anywhere, that microVM is
evicted and its slot is handed to the serving request in the same scheduler
step. Serving never waits behind work that can be redone. Serving never evicts
serving.

**Opportunistic work only takes spare capacity.** It is placed only if, after
placing it, a reserve of free slots remains: 5% of ready slots and at least one
host's worth. The reserve is what keeps preemption rare. Most serving arrivals
find a free slot and never touch opportunistic work; eviction is for bursts the
reserve could not cover.

**The autoscaler never sees opportunistic demand.** It scales on serving
microVMs only, so the fleet is never bigger because of opportunistic work.

**Opportunistic work never keeps a host alive.** Scale-down picks hosts by
serving occupancy alone and evicts their opportunistic work the moment they
start draining, so a host full of batch jobs is as cheap to give back as an
idle one.

**Jobs checkpoint.** Every running job saves its progress on a fixed interval
(250 ms in the compressed simulation). An evicted job loses at most one interval
of work, goes back to the front of its team's queue, and resumes from its
checkpoint.

**Teams have quotas.** Each team caps how many slots its jobs may hold at once,
and teams take turns when capacity appears, so one large backlog cannot crowd
out the others.

## Rejected alternatives

**Let opportunistic work scale the fleet.** It would use capacity that exists
only because of it, which is just a second serving tier with a worse SLO. The
point is to use what serving already paid for.

**Queue serving behind opportunistic work until jobs finish.** Jobs run for
seconds to hours; serving placements are measured in milliseconds.

**Evict without checkpoints.** At this preemption rate most evicted jobs would
restart from zero, and the harvested time would be mostly wasted. With 250 ms
checkpoints the measured loss is 3.2% of harvested slot time.

**Pick the eviction victim by least work since its last checkpoint.** It would
lower lost work slightly but turns an O(1) choice into a scan on the serving
hot path. Not worth it at a 3.2% loss.

## Results

Same 1000 rps double ramp, same seed, run twice. Full numbers are in
[results.md](../results.md#8-spare-capacity-put-to-work).

| | Serving only | Serving + opportunistic |
|---|---|---|
| Serving placed | 16172 / 16172 | 16172 / 16172 |
| Host-seconds | 1644.5 | 1637.8 |
| Idle host time | 30.7% | 2.2% |
| Slot utilisation | 60.8% | 95.3% |
| Serving p99 admission wait | 442 ms | 442 ms |
| Opportunistic work completed | none | 4744 slot-seconds |

## What this costs, and what is not done

Eviction is modelled as instantaneous. On real hosts, killing a guest and
reclaiming its memory takes time, and a serving request that triggers an
eviction would wait for it. Restoring from a snapshot keeps this short, but it
is not zero, and it would show up in the p99.

Checkpoint cost is not modelled. Real checkpoints write state somewhere and take
slot time; a shorter interval trades lower lost work for more overhead. 250 ms
was chosen for the compressed simulation, not tuned.

The opportunistic tier is implemented in the scheduler and exercised end to end
in the simulator. The HTTP API and vmhostd do not expose it yet: doing so needs
a priority field on `POST /v1/vms` and an eviction call from the placement API
to the agent holding the guest.
