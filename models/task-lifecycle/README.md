# Task admission, wakes, and shutdown

This model checks task admission, wakes, slot reuse, cancellation and shutdown.
The [correspondence table](#correspondence) maps each action to Rust.
The owner of a local task keeps its state in thread-local cells. Other threads update its remote word.

The [33 profiles](#evidence-record) check the design at finite bounds.
The [worker exit regression](#worker-exit-in-the-runtime) checks the implementation separately.

## The promise and a concrete failure

The promise: a spawn reserves a task slot before it admits the task, and no task is admitted after
the shutdown request closes ingress. One owner polls a task at a time. A local task is polled,
queued, and dropped only on its home. A wake from any thread, also from a signal handler that owns
no worker, reaches its task. A task that waits for a timer of its owner gets
its wake, because the owner parks with the deadline of its next timer. A wake or a cancel of an
earlier generation changes no task. Cancellation drops a future at a poll boundary. block_on
cancels the tasks that remain on its owner and waits for them. Shutdown ends each task, and a
worker exits only after the last task ends.

Eight concrete failures:

- A future checks its event, and then registers its waker. A publish between the two finds no
  waker, so the task waits forever with its event set (`NoRecheck_bad`).
- A wake comes while the task is polled. The poll end does not schedule the task again, so the
  task waits forever (`LoseCoalesced_bad`).
- A waker of a task that ended runs after its slot holds a new task, and it schedules the new task
  (`StaleGen_bad`).
- After the shutdown request, a worker with empty queues exits while a task that it would poll is
  still idle (`EarlyExit_bad`).
- A home parks with no deadline while a task waits for its timer. The timer never fires
  (`NoDeadline_bad`).
- A wake from another thread comes during the poll of a local task. The poll end takes the wake
  from the remote word as if the poll had seen it, and the harvest then finds no wake
  (`PollEndTakesRemote_bad`).
- The end of a local task keeps the woken bit of its remote word. A wake that came before the end
  then wakes the next task in the slot (`EndKeepsWoken_bad`).
- The end of a local task clears the listed bit while its slot is still in the remote-ready list.
  A later wake then lists the slot a second time (`EndClearsListed_bad`).

## Run it

```sh
cargo xtask model task-lifecycle                                   # every profile
cargo xtask model task-lifecycle/TaskLifecycle.cfg                 # one profile
```

[Check the design models](../../docs/content/design-models.md) tells how to install the checkers,
where the output goes, and what a failure means.

## Files and profiles

| File | Role |
| --- | --- |
| `TaskLifecycle.tla` | The module: the state, the actions, the properties, and the reachability targets |
| `TaskLifecycle.cfg` | The declared profile: every property |
| `TaskLifecycle.Workers3.cfg`, `Slots3`, `Gens3` | One argued bound raised by one: three workers, three task slots, or three generations of each slot |
| `TaskLifecycle.<Name>_bad.cfg` | The known-bad variants: each must violate its one property |
| `TaskLifecycle.<Name>_reach.cfg` | The reachability witnesses: each must violate its `Unreached<Name>` property, which shows a trace to the target |

## What the model contains

| Part | Model |
| --- | --- |
| Workers | `Workers = {w1, w2}`. Both can poll movable tasks in the model. Only the worker other than the signal home `SH` hosts local tasks (reduction 11). Only `SH` parks. It holds the timers and watches the signal descriptor (reduction 2) |
| block_on | The owner `B`, the thread that calls block_on. `bo` is `off`, `on` (the root runs and can spawn local tasks on `B`), or `ending` (the root completed). A call can start again after it returned. Each block_on call starts and ends while the runtime runs |
| Slots | `NSlots = 2` task slots, each with `MaxGen = 2` generations. `ss[s]` is `free`, `rsv` (reserved), `idle`, `sched` (in exactly one queue), or `run`. `gen[s]` names the task in slot `s`; `MaxGen + 1` retires the slot |
| Tasks | `kind[s]` is `local` or `movable`. `home[s]` is the home of a local task, or the location of a movable task: the worker that last polled it. A movable spawn reserves a slot and then admits the task at a worker. A local spawn runs on its owner |
| Queues | `rq[o]`, the run queue of each owner. `rr`, the remote-ready list of the signal home. A push that finds `rr` empty signals the signal home |
| Remote word | The remote word of the slot of a local task: `ls[s]` (listed), `wr[s]` (woken), and `cr[s]` (cancel). A wake of a local task from another thread, and each cancel of a local task, sets them (`RemoteWake`). The wake that set `ls[s]` pushes the slot later (`RemotePush`). `lp[s]` is the entry of the slot: `none`, `owed` (the push follows), `in` the list of the local owner `lo[s]`, or `twice` (only a known-bad variant). The local owner takes its list (`Harvest`). `wg[s]` is a ghost: the generation of the wake that set `wr[s]` |
| Senders | Each push to `rr` has a sender. `Ext` is each thread other than the home. It signals a parked home at once: `sig` is then readable (reductions 14 and 18). `SH` sends itself no signal. A publish of a local task on its home (`B`, or the worker that is its home) takes the local path, with no remote word |
| Polls | `cur[o]`, the task that `o` polls. A poll can return Ready (`Finish`), register its waker and recheck its event (`Register`), or arm its timer (`TimerArm`). It can return Pending with its registration, or after a wake during the poll, on the home or from another thread (`Keep`). It can wake itself and return Pending when its poll budget is spent (`Yield`) |
| Events | `ev[s]`, the event of the task in slot `s`, and `reg[s]`, its registered waker. A publish from any thread sets the event, takes the waker, and wakes it. `nt[s]` records a wake during a poll; `cx[s]` records a cancel request |
| Timers | `tm[s]`: the task in slot `s` waits for its timer in the storage of `SH`, and the timer is its event. A turn of `SH` fires the timer (`TimerFire`). While a timer waits, the park of `SH` has a deadline (reduction 13) |
| Signal | The handler sets `sf` and writes the descriptor of the signal home. A turn of the signal home takes the flag and publishes the event of the task that waits for the signal |
| Shutdown | `ing` is `open` or `closed`. After closure, a reservation is refused at its admission, and each task gets its cancel (`Doom`). A worker exits after the last task ended (`wk`) |

## Physical and design assumptions

The model gives fairness only to a step that the design promises to take, or to a physical event.

| Assumption | Source | Fairness in the model, and why |
| --- | --- | --- |
| Each poll returns: a future returns from its poll or reaches a cooperative checkpoint | The design: "User code must return from a poll or reach a cooperative checkpoint before the runtime can schedule it again" (Future and Wake Contract). This is the stated condition of the progress properties | Weak fairness on `PollStep(o)` |
| A running owner polls the tasks in its queues in order, and it harvests its remote-ready list at each turn | The design: "Every drive turn bounds task polls, completion harvest, timers, wakes, cancellation, and maintenance" | Weak fairness on `PollStart(o)`. The run queue is first in, first out |
| A readable descriptor wakes its parked thread | eventfd(2): a read blocks until the counter is nonzero. `std::thread::park` returns when an unpark came before it. The ring of a home polls its wake descriptor, so a write posts a completion there, and the wait of the home (`io_uring_enter` with `IORING_ENTER_GETEVENTS`) returns. The one movable worker that waits in the readiness queue of its pool has its ring, or its poller, in that queue (R432, `Driver::lead`): the completion is an event there, and deferred work of the kernel ends that wait with `EINTR`. On a 7.0.y kernel with the eventfd defect (R302 note), this holds because the home never parks on the registered eventfd | Weak fairness on `Unpark` |
| Each drive turn of the signal home takes the signal flag | The design: the home's native signal; each turn handles the descriptor | Weak fairness on `SigHandle`, which can come at any step while the home runs (reduction 15) |
| The clock passes each deadline, a timed park ends at its deadline, and the next drive turn of the signal home fires each due timer | The design: "A deadline already in the past fires on the next drive turn". The due timers above the bound of a turn "fire in deadline order in the turns that follow" (Time, Hardware, and Backends). A timed park ends with `thread::park_timeout`, or with `IORING_ENTER_EXT_ARG`, which gives `-ETIME` | Weak fairness on `TimerFire(s)`, which also ends a park and can come at any step while the home runs (reductions 13 and 15) |
| The grace timer fires, and the cancellation of each task follows; the end of block_on cancels each task that remains on its owner | The design: "Grace expiry escalates task cancellation" (Startup, Shutdown, and Failures); "After the root completes, block_on cancels each task that is still on that owner" | Weak fairness on `Doom(s)` for each slot |
| A local owner harvests its list of local tasks at each turn, before it polls or steals | R330: `Local::turn` takes the list (`Shared::harvest`) before its polls, and each loop iteration of a worker turns before its root future runs the pool | Weak fairness on `Harvest(o)` for each local owner. A local owner starts no poll and no steal while its list holds a slot, so the step stays enabled until it is taken (reduction 19) |
| The thread of a wake that listed a slot pushes it | `Shared::request` pushes the slot right after its compare-exchange, with no wait between | Weak fairness on `RemotePush(s)` for each slot |
| A worker exits, and block_on returns, when no task remains | The design: "A worker exits after the last task ends"; block_on "returns" after terminal release | Weak fairness on `Exit(w)` and `BlockOnEnd` |
| Spawns, publishes, signals, timers, old wakers and cancel handles, the root, the shutdown request, and steals are free | The design gives the caller no obligation; a steal is an optimization | None |

Each fairness condition names the failure that it could hide, and a known-bad variant with that
failure still fails under it:

| Fairness | Failure that it could hide | Known-bad variant that still fails |
| --- | --- | --- |
| `PollStep(o)` | A wake that is lost while a poll never returns | `NoRecheck_bad`, `LoseCoalesced_bad` (`OwedWakeDelivered`) |
| `PollStart(o)` | A queued task that its owner never polls | `NoRecheck_bad`, `LoseCoalesced_bad` |
| `Unpark` | A parked worker with work and no readable descriptor | `ParkBeforeDrainLive_bad` (`OwedWakeDelivered`) |
| `SigHandle` | A signal flag that the home never takes | `ParkWithFlag_bad` (`OwedWakeDelivered`) |
| `TimerFire(s)` | A timer that its home never fires, for example because the home parks with no deadline | `NoDeadline_bad` (`OwedWakeDelivered`) |
| `Harvest(o)`, `RemotePush(s)` | A wake from another thread that stays in the remote word of its slot | `PollEndTakesRemote_bad` (`OwedWakeDelivered`) |
| `Doom(s)` | A cancel that never schedules its task | `NoGraceWake_bad` (`ShutdownJoins`), `BlockOnNoCancel_bad` (`BlockOnReturns`) |
| `Exit(w)`, `BlockOnEnd` | A worker or a block_on call that waits for a task that never ends | `NoGraceWake_bad`, `BlockOnNoCancel_bad` |

## Reductions and their soundness

Each reduction removes states or steps that no property can tell apart, or adds behaviors. After
all of them, each known-bad variant still fails its own property (see the evidence record).

1. Each wake of a movable task pushes it to a queue of its location (`schedule` in
   `task/pool.rs`). In the code, the compare-exchange of the slot word
   and the push of the list are two atomic steps. In the model, they are one step. Between them,
   the task is scheduled and in no list. Another wake or cancel then only sets bits of the word,
   and no worker can take the task. A park of the home finds the list empty, so the push signals
   it. So each step between the two gives the same state before or after the push. The model
   gives the run queue of an owner other than `SH` each push (reduction 3). A wake of a local
   task on its home is one step too (reduction 20). A wake of a local task from another thread
   keeps its two code steps, `RemoteWake` and `RemotePush`: between them, the owner can end the
   task and reuse its slot, and the listing that the end left then reaches the next task (R330).
   Known-bad: `DoublePush_bad`, `EndKeepsWoken_bad`.
2. Only the signal home parks. A worker that does not park only takes steps sooner. The park
   protocol is the same for each owner. The signal home checks it with each kind of signal: the
   signal of a push, the signal flag, and the deadline of a timer. The block_on owner is a thread
   home: each signal to it is an unpark, so its park is a case of this protocol. Known-bad:
   `ParkBeforeDrain_bad`, `ParkWithFlag_bad`, `NoDeadline_bad`.
3. An owner that does not park (`B` and each worker other than the signal home) gets each remote
   push of a movable task in its run queue. Its harvest at each turn only changes the order of a
   first-in, first-out queue, and no property reads the order. A steal can then take a task that
   the real victim has not harvested yet; this only adds behaviors. A local task from another
   thread goes through the remote word of its slot and the list of its owner (reduction 19).
4. The harvest of the remote-ready list and the start of the next poll are one step. A push
   between the two lands in the list for the next turn, which is the same as a push just after
   the step.
5. The exit notice and exit form one step. The model requires closed ingress and no live tasks before that step.
   The [runtime](#worker-exit-in-the-runtime) counts active owners. `EarlyExit_bad` omits the check for tasks on other workers.
6. Grace expiry is no separate step. After the shutdown request, `Doom(s)` cancels each task, and
   each task can run until its own cancel, so the model has each drain and each order of the
   cancels. Known-bad: `NoGraceWake_bad`.
7. The end of a task and the release of its slot are one step: the join handle takes the output
   at once. A later release only keeps the slot taken, as a live task does, and delays its reuse.
8. The environment holds old wakers and cancel handles only. A current wake comes from an event
   (`Publish`, the signal, a timer) or from the poll budget (`Yield`). A current cancel comes from
   `Doom`, which is the same step as a cancel handle: a wake with the cancel bit. `Doom` runs while
   the runtime runs (at the end of block_on) and after the shutdown request, during polls and
   before slot reuse. Known-bad: `StaleGen_bad`.
9. A spawn takes the first free slot among the free slots of its generation. Two such slots are
   equal in every variable, so each other choice is the mirror image of a kept behavior under a
   permutation of the slots, and each property and fairness condition treats the slots the same.
   This is not TLC symmetry reduction, which can be unsound with liveness: the model keeps one
   choice from each set of images.
10. In the correct model, the registration of a waker and the recheck of the event are one step.
    A publish between the two takes the waker of a running task and sets its event; the recheck
    then sees the event, so the state is the same as after a publish just before the
    registration. The `noRecheck` variant keeps the check and the registration as two steps.
    Known-bad: `NoRecheck_bad`.
11. The signal home hosts no local task. A local task there behaves as a movable task located
    there that no worker steals. Known-bad: `StealLocal_bad` takes a local task from the other
    worker.
12. Each liveness known-bad variant runs at one slot and one generation. TLC checks liveness only
    after the complete search, so these bounds keep the run short. The consumer and the
    environment have no fairness, so a fair behavior at these bounds is also a fair behavior at
    the declared bounds, where the other slot stays free and no slot is reused.
13. Only the signal home has timers, and the deadline of a timer and its fire are one step. The
    other owners do not park (reduction 2), so a timer there is an event that a turn of its owner
    publishes, which `Publish` has. When a deadline passes, no variable of the code changes: the
    storage changes only when a turn fires the timer. A park while a timer waits ends at its
    deadline, and the turn after it fires the timer, so `TimerFire` also ends a park. A
    task arms its timer only in a poll on the signal home, so no timer starts during a park. So
    the model can read the deadline from `tm` at each step. The end of a stolen task can leave a
    park with no timer. In the code, that park ends at its old deadline and finds no work, and the
    next park is a state of the model. So the model has no wake at a deadline with no timer. The
    arm and the registration of the waker are one step: the poll of a timer is the handshake of
    reduction 10 (`Waiter::poll_wait`). A turn fires at most 64 timers, which is more than the
    slots, and a turn with more due timers does not park. Known-bad: `NoDeadline_bad`.
14. A push and its signal are one step. In the code, `Shared::push` changes the head, and then
    `Shared::signal` writes the descriptor or unparks the thread, with no wait between. Only
    `Unpark` reads `sig`, and a parked home takes no other step.
    So each step of another thread between the two gives the same state before or after the
    write. If the descriptor was readable already, the home can wake between the two, and the
    write then only ends a later park at once. A push on the thread of the signal home itself
    sends no signal (`Shared::signal` returns). `SigHandle` and `TimerFire` have that sender. A
    publish, a spawn, or a cancel on that thread has the sender `Ext` in the model. Its extra
    signal only ends a later park at once, and `Park` reads no signal.
15. A step of a turn, `SigHandle` and `TimerFire` of the signal home, can come at any step while
    its thread runs, also during a poll on that thread. In the code, such a step comes between
    polls. The argument has two parts:
    - Safety: a timer fire or a signal during a poll only adds behaviors, and it removes none. So
      each safety result covers the code.
    - Progress: a behavior of the code is a fair behavior of the model while the home keeps
      turning: its turn steps come at each turn, and weak fairness only asks that a step that
      stays enabled is taken. Thus a code behavior that violates a progress property is a fair
      model behavior that violates it.

    Each such step stays enabled until it is taken: `Park` needs the flag clear, and `TimerFire`
    ends a park. Strong fairness is then not necessary, and it is costly. Known-bad:
    `ParkWithFlag_bad` and `NoDeadline_bad` still fail under weak fairness.

16. A batch steal (R401) takes the oldest movable task of the victim's queue and polls it, and it
    moves the next movable task, if one is there, to the thief's run queue. The code moves each
    other task of the older half of the run queue, or of the whole remote-ready list, in queue
    order. Each moved task stays scheduled, with one queue entry, and the thief polls it in queue
    order, as the model does with its one moved task. Each further moved task repeats that step.
    The steal polls the oldest task: in the first form of this action, a steal could poll a newer
    task and move an older one, and two workers then moved one task back and forth with no poll,
    which violated `OwedWakeDelivered` (2026-11-22). So the remote-ready list of the code gives
    its tasks in the order of their pushes.
17. A wake or a cancel of an earlier generation changes no variable in the correct model (reduction
    8): it is a stuttering step, which `[Next]_vars` allows at each state, so the model gives it no
    step of its own (R409, 2026-11-25). The behaviors are the same, and a stuttering step changes
    no fairness condition. Only the `staleGen` variant has the step, because there the stale wake
    changes a task. The distinct states of each profile stay the same (425,220 declared, 1,017,966
    `Gens3`, 2,212,365 `Workers3`), and the generated states fall by a fifth (4,956,462 to
    3,982,218 declared). Known-bad: `StaleGen_bad` still violates `StaleWakeRejected`.
18. A signal waits only for a parked signal home (R409, 2026-11-25). The home reads its
    descriptor only in `Unpark`, and it parks only with an empty list and a clear signal flag. So
    a signal that comes while the home runs carries no work: it only ends the next park at once,
    and the home then finds nothing. The model gives such a signal no state. A push or the signal
    handler sets `sig` only while the home is parked, and each step that ends a park (`Unpark`,
    `TimerFire`, and the exit of the home) clears `sig`. `RunningHasNoSignal` states this. The
    distinct states fell by 60% (425,220 to 168,895 declared).

    Soundness: each fair behavior of the model before this reduction (the full model) has a fair
    behavior of this model with the same values of each other variable. A full state and a state
    of this model are related when they are equal but for `pk` and `sig`, and one of these holds:
    - (a) both homes run, and this home has no signal;
    - (b) both homes are parked, with equal `sig`;
    - (c) the full home is parked with a readable descriptor, and this home runs with no signal.

    For each step of the full model from a related pair, this model takes the same step or no
    step, and the pair stays related:
    - From (a), each step is the same step. A signal that the full step sets is dropped here. A
      `Park` with no signal gives (b). A `Park` with a signal is no step here, and it gives (c).
    - From (b), each step is the same step: a push and the handler signal a parked home in both
      models. `Unpark`, `TimerFire`, and the exit of the home give (a).
    - From (c), the full home takes only `Unpark`, `TimerFire`, or its exit, which give (a):
      `Unpark` is no step here, and the two others are the same step. A step of another thread
      is the same step, and the full home keeps its signal: only these three steps remove it.

    No other guard reads `pk` or `sig`. The steps of the home that need a running home
    are not enabled in a full state of (c), so this model must match none of them there. Each
    property but `ParkedHasSignal` reads only the equal variables. `ParkedHasSignal` holds in a
    full state of (a), where the home runs, and of (c), where it has a signal, and (b) has equal
    states. So a violation in the full model is a violation here.

    Fairness: a stay in (c) ends. A readable descriptor keeps `Unpark` enabled, and its weak
    fairness is in `Fairness`. Then take a fair step that stays enabled in the behavior of this
    model. If its guard reads neither variable, it is enabled in the full behavior too, so the
    full behavior takes it. `Unpark` is enabled here only in (b), where the states are equal. A
    poll start, a poll step, or
    `SigHandle` of the home needs a task in its queue, a running poll, or the signal flag, and
    `Park` is not enabled with one of them. So the full home parks no more, its stay in (c)
    ends, and the step is enabled in the full behavior from then on.

    Known-bad: `ParkBeforeDrain_bad`, `ParkBeforeDrainLive_bad`, `ParkWithFlag_bad`, and
    `NoDeadline_bad` still fail. In these variants, a wrong park now fails also when a signal
    came before it: the full model let that signal end the park. Witnesses: `SignalWake_reach`
    and `TimerWake_reach` are still reached.

19. A local owner takes its whole list of local tasks in one step (`Harvest`), before it starts
    a poll or a steal, and the model keeps no order of the list (R330, 2026-12-02). In the code, a
    turn takes the list with one swap, and then clears the remote word of each slot with its own
    read-modify-write, before the polls of the turn. Three parts give the same behaviors:
    - The order: a harvest only appends the woken idle tasks to the end of the first-in,
      first-out run queue, and no property reads the order. The model appends them in the order
      of their slot numbers.
    - One step: a wake of a slot between the swap and the clear of that slot finds it listed, and
      sets only bits that the clear then reads. That is the state of the same wake just before
      the swap.
    - The harvest before the polls: in the code, a push that lands during the polls of a turn
      waits for the next turn. Place the step `RemotePush` of the model at the swap that takes the
      slot. Between the push of the code and that swap, no step of the owner reads the list (a
      local owner does not park in the model, reduction 2), and another wake of the slot finds it
      listed in both. So each behavior of the code is a behavior of the model.

    The two last parts remove states that differ only in an order of steps, and the first
    removes only orders. On the declared profile, the order of the list and the harvest of one
    slot for each step gave 454,139 distinct states, and this reduction gives 438,549. Known-bad:
    `PollEndTakesRemote_bad`, `EndKeepsWoken_bad`, and `EndClearsListed_bad` still fail.
    Witness: `StaleListing_reach` is still reached.
20. A publish on the home of a local task takes the local path, as the waker of a task does on its
    home thread (`task::wake_task`): `B` and each worker other than `SH` publish to their own
    local tasks with no remote word. A local owner publishes only to its own local tasks: each
    other wake from its thread is the step of `Ext`. A cancel of a local task takes the remote
    word, also on its home (`CancelHandle`,
    `Local::cancel_all`). On a target with no driver, a waker on the home thread takes the remote
    word, which a wake from `Ext` gives.

The declared bounds are argued, not proven: two workers, two slots, and two generations. Each one
has a raise-by-one profile.

## Memory-order assumptions

Each action is one atomic step, or code steps that reductions 1, 14, and 19 join. The code proofs
of R102, R301, R302, R330, and R401 must show that the production code gives each step below its
atomicity:

| Step | Assumption |
| --- | --- |
| `Wake`, `WakeEffect`, `Doom` of a movable task | The slot word of the pool holds the generation and the scheduling bits (scheduled, running, notified, cancelled). A wake or a cancel is one compare-exchange on it (acquire-release), so the generation check and the state change are one step (`slot::wake_tagged`, `slot::cancel`). The push of a task that was idle follows (reduction 1) |
| `Take`, `EndPending` of a movable task | The poll start is one read-modify-write from scheduled to running (acquire), and it also reads the cancel bit (`slot::poll_start`). The poll end is one compare-exchange (release) that reads the notified and cancel bits in the same change to idle or scheduled (`slot::poll_end`). A steal (R401) claims the older half of the victim's run queue with one compare-exchange of its head (`Deque::steal_into`), or takes its whole remote-ready list with one swap (`Shared::take_list` in `task/pool.rs`) |
| `Schedule` on the home, `Take`, `EndPending`, `EndSlot` of a local task | The state of a local task is in cells that only the thread of its owner changes (`Local::state`): the generation, and the bits queued, running, notified, and cancelled. The owner thread takes one step at a time, so each step is atomic with no atomic operation (`Local::wake`, `Local::schedule`, `Local::poll_slot`) |
| `RemoteWake`, `Doom` of a local task | The remote word of the slot holds the generation and the bits listed, woken, and cancel. A wake from another thread, and each cancel, is one compare-exchange on it (acquire-release) that checks the generation, sets woken, and sets listed if it was clear (`Shared::request`). `Release` publishes the event of the wake to the harvest |
| `RemotePush` | The waker that set listed pushes the slot (`Shared::push`), with the release of `Push` below. The acquire of its compare-exchange reads the release of the clear of the last harvest, so its write of the link comes after the read of the link by that harvest |
| `Harvest` | The owner swaps the list (acquire). For each slot, it reads the link, and then clears listed, woken, and cancel and reads them with one read-modify-write (acquire-release, `Shared::take_list`). Its acquire reads the release of each wake that set a bit, so the poll sees the event |
| `EndSlot` of a local task | One read-modify-write gives the remote word the next generation, clears woken and cancel, and keeps listed (`slot::end_local`). It continues the release sequence of the last clear of the harvest |
| `Push` | The remote-ready push is one compare-exchange on the list head (release) that also tells whether the list was empty, then the signal (`Shared::push`, `Shared::signal`). The harvest looks at the head with no order, and swaps it (acquire) only when the list is not empty (`Shared::harvest`). A look that reads an empty list comes before the push in the order of the head, and that push found the list empty, so it signals the home: the step is a harvest before the push. The take of the root flag is the same (`Shared::take_root`) |
| `Park`, `Unpark` | The signal is sticky: the eventfd counter, the completion of its poll, and the token of `Thread::unpark` stay until the home takes them. The owner harvests its list, takes the signal flag, and then reads the list head again (`Shared::has_remote`) before it parks. A push after the harvest found the list empty and signals. The state of the driver of a home (`driver/sleep.rs`) tells the sender whether the home waits. A wake that finds no wait makes the next one return at once: the owner changes that state before each wait, and each change is a read-modify-write. Loom checks each order of a wake and a wait |
| `TimerArm`, `TimerFire` | The timer storage and the park deadline belong to the owner's thread (`Local::timers`, `Local::fire_timers`). The state of a timer and its waiter registration follow the R102 handshake (`Waiter::poll_wait`, `Waiter::wake`) |
| `Register`, `PublishEffect` | The event and the waiter registration are one atomic word, or a sequentially consistent fence orders each side: the publisher stores the event before it takes the waker, and the waiter registers before it rechecks |
| `Admit`, `SpawnLocal`, `Refuse`, `Exit` | A local owner places its tasks. A movable spawn starts its task and then reads the close. The close of the pool sets its flag and then visits each used slot. A sequentially consistent fence on each side orders the two (`Table::is_late`, `Table::close`), so the close cancels the task, or the spawn takes it back before a queue has it. `Pool::ended` requires the close and as many ends as starts. `Lifecycle::leave` publishes the end of each owner's tasks to the last owner with `AcqRel` |
| `SigRaise`, `SigHandle` | The handler adds one to the delivery count of the signal (sequentially consistent) before it writes the descriptor. The turn of the home compares the count with the count of its last wake (`signal::wake`) |

## Correspondence

Each action is one atomic step. The rule column names the design rule that the action implements.
The last column names the Rust transition or the task that adds it. Check the mapping again when either side changes.

| Action | Design rule | Atomicity | Production transition |
| --- | --- | --- | --- |
| `Reserve`, `Admit`, `Refuse` | Local and Movable Work: spawning reserves a task slot before it accepts the future; a refused spawn returns the future with a typed reason. Startup, Shutdown, and Failures: closing ingress refuses admission | The reservation; the admission or refusal | `Pool::reserve` (`task/pool.rs`) takes a free slot (`Table::take` in `task/table.rs`), the charge, and the memory. `Pool::spawn` starts the task (`slot::start_live`), reads the close (`Table::is_late`), and then pushes the task. After a close, `Pool::take_back` gives the future back. A failure before the start gives the slot back |
| `SpawnLocal` | Local and Movable Work: spawn on the current local owner keeps polling and destruction there | One step on the owner's thread | `Local::spawn` (`task/owner.rs`), through `spawn_local` (`task.rs`), with `Local::start`, which queues the task in the cells of the owner |
| `Publish`, `Register`, `Keep`, `Finish` | Channels and Synchronization: a wait registers interest, rechecks the condition, and parks | One poll step | R102, in `wait.rs`: `Publish` is the change of the condition and then `Waiter::wake`. `Register` is `Waiter::register` and the recheck in `Waiter::poll_wait` (the model's one step is two changes of the state word and a load; reduction 10). `Keep` is `Waiter::poll_wait` that gives `Pending` with its registration. `Finish` is the `Ready` of the future, then `Local::free` and `slot::end_local` |
| `Yield` | Future and Wake Contract: the poll budget returns Pending once and schedules its task again | One poll step | R303: `coop::poll` (`rstypes/src/coop.rs`) calls `wake_by_ref` when no unit is left, so the wake on the home thread sets the notified bit of the running task (`Local::schedule`), and the end of its poll in `Local::poll_slot` queues it again. A movable task: `slot::wake_tagged` and `slot::poll_end` |
| `TimerArm`, `TimerFire` | Time, Hardware, and Backends: a timer never fires before its deadline; a deadline in the past fires on the next drive turn | One poll step; one step of a turn | R312: `task::timer` (`task.rs`) and `Timer::poll` (`timer.rs`, through `Waiter::poll_wait`); `Local::fire_timers` (`task/owner.rs`) through `Timers::turn` (`timer.rs`) |
| `Wake`, `WakeEffect`, `Schedule` | Future and Wake Contract: every waker is `Send + Sync`; a wake from another thread publishes the task to its home's remote-ready list; a wake after the task ended or its slot was reused has no effect | A movable task: one compare-exchange of the slot word, then the push (reduction 1). A local task on its home: one step of the owner thread | The waker of a slot (`task/table.rs`) calls the `wake` of its owner. A movable task: `Shared::wake` and `Shared::schedule` (`task/pool.rs`) with `slot::wake_tagged`. A local task on its home: `Local::wake` and `Local::schedule` (`task/owner.rs`), also from the completion of a home operation (`driver::home::Waiter::wake`) |
| `RemoteWake`, `RemotePush`, `Harvest` | Future and Wake Contract: a wake from another thread publishes the task to its home's remote-ready list, which holds at most one entry for each slot | One compare-exchange of the remote word, then the push; the harvest of a whole list (reduction 19) | `Shared::request` and `Shared::push` (`task/slot.rs`), through the waker of a slot on another thread and `CancelHandle`; `Shared::harvest` in `Local::turn` (`task/owner.rs`) |
| `PollStart`, `Take`, `EndPending` | Local and Movable Work: cancellation drops the future at a poll boundary, never during a poll. Future and Wake Contract: coalescing avoids duplicate scheduling without losing progress | One step at the owner | A local task: `Local::turn` (`task/owner.rs`: `Shared::harvest`, then the polls of the turn) and `Local::poll_slot`, which change the cells of the owner. `Local::free` ends a task and gives its slot the next generation (`slot::end_local`). A movable task: `Pool::run` (`task/pool.rs`) with `slot::poll_start` and `slot::poll_end` |
| `Steal` | Local and Movable Work: movable work moves; a local task stays on its home | One step at the idle worker | `Pool::steal` and `Pool::steal_from` (`task/pool.rs`), with `Deque::steal_into` (`task/deque.rs`); `Pool::run` starts the poll and records the location |
| `Push` | Future and Wake Contract: one signal of the home for each batch, and only a home that waits gets a system call | One step (reduction 14) | `Shared::push` and `Shared::signal` (`task/slot.rs`), and `Sleep::wake` (`driver/sleep.rs`) for a home with a driver |
| `Park`, `Unpark` | Future and Wake Contract: the home parks until its native signal; Time, Hardware, and Backends: the owner parks at most until its next timer | One step each | The loop of `Local::block_on` calls `Local::settle` (`task/owner.rs`). It parks only when no timer is due and `Local::woken` finds the local queue and the list empty and the root flag clear. `Drive::park` (`task/ring.rs`) looks again after `Driver::settle` took the wake, because a look before it could miss a push. `Driver::wait_in` then waits in the queue of the driver. `Local::fire_timers` gives the deadline. A home with no driver parks in `Thread::park` |
| `SigRaise`, `SigHandle` | Future and Wake Contract: a signal handler writes the event descriptor that the home watches | One step each | R220: the handler `handle` (`driver/signal.rs`), and `signal::wake` in `Driver::turn` (`driver.rs`) |
| `Shutdown`, `Doom`, `Exit` | Close ingress, request cancellation and wait for every task before exit | Separate steps | `Lifecycle::close` closes admission in both modes. `Local::cancel_all` cancels local tasks. The runtime requests cancellation immediately. The grace period limits the operation drain. `worker::run` waits for the [global exit condition](#worker-exit-in-the-runtime) |
| `BlockOnStart`, `RootDone`, `BlockOnEnd` | Startup, Shutdown, and Failures: block_on makes the calling thread a local owner; after the root completes, it cancels each task still on that owner and returns after they end | One step each | `LocalOwner::block_on` (`task.rs`) and `Local::block_on` (`task/owner.rs`). The wake of the root is `Shared::wake_root` and `Shared::take_root` (`task/slot.rs`) |
| `Terminated` | None. The end state stutters, so deadlock checking stays on | One step | None |

## Worker exit in the runtime

The design requires every worker to stay alive until the last runtime task ends.
`ExitAfterWork` checks this property. `EarlyExit_bad` violates it when one worker exits after its own queue drains.
The model checks the exit condition with one local worker and one signal home.
Two local workers reproduced the failure on macOS ARM64 at `e44f481` and `8e100f4` on 2026-12-19.

1. Start two local workers. On worker 0, install a thread-local destructor that signals a channel on thread exit.
2. Keep that task pending. Hold worker 1 inside a poll until the test releases it through a separate channel.
3. After both workers report ready, call `Runtime::shutdown` from another thread.
4. Check whether the thread destructor runs before the test releases the poll. Bound both channel waits.
5. Release the poll and join both tasks and the shutdown thread.

Worker 0 signalled before the release. Its task ended with `Cancelled`. Worker 1 completed its task.
Both threads joined and `Shutdown::expired()` was false.
The check observed thread exit independently of the order in which shutdown joins the threads.

The local worker checked only its own tasks. A movable worker also checked its pool.
Neither checked every local owner. This failure showed early thread exit. It gave no evidence of early kernel buffer release.

[Startup](../../src/runtime/worker.rs) registers each worker before its ready report.
[Lifecycle](../../src/runtime.rs) holds one extra place until admission closes.
Each worker releases its place after local cleanup and any handoff of movable work, including on unwind.
The last release publishes completion. No task needs a new global counter.

In mixed mode, the runtime publishes the deadline before it sets the [pool](../../src/task/pool.rs) closed bit.
Both modes stop admission at that bit. A pool failure alone leaves healthy local workers open.
With only local workers, publishing the deadline closes admission.

Shutdown uses one deadline. When the last owner finishes, the shutdown thread wakes each driver directly.
A [driver owner](../../src/task/ring.rs) checks for work again after a turn can clear that wake.
At grace expiry, teardown still waits for [terminal release](../operation-ownership/README.md#correspondence).
The thread waits for every owner's tasks even after teardown or a worker failure.

The model makes admission one step. Rust counts a movable reservation before the task becomes visible.
If closure wins after admission, the publisher checks for closure again and cancels the task.
Loom checks the [last owner](../../src/runtime/explore.rs) and [publication after worker failure](../../src/task/pool/explore.rs).
The [runtime tests](../../src/runtime/tests.rs) cover thread exit, deadlines and I/O outside the model.

- `a_spawn_after_the_start_of_a_shutdown_refuses_with_closed` checks both modes before the shutdown closes the local owners.
- `workers_stay_until_the_last_local_poll_ends` observes thread exit at zero grace, with and without a movable worker.
- `shutdown_drives_a_receive_for_a_poll_on_another_worker` delivers a TCP byte after the local task ends.
- `shutdown_cancels_local_tasks_before_the_pool_drains` checks a movable poll that needs a local task to release a resource.
- `shutdown_releases_the_peers_and_tasks_of_a_failed_worker` fails a local worker and each movable worker in turn.
- `a_nested_shutdown_ends_in_a_poll_of_a_runtime_with_a_driver` stops another runtime from a poll with a driver.
- `a_failure_at_worker_k_stops_and_joins_each_worker_before_it` checks a partial start on Unix.

## Properties

| Property | Acceptance text | Kind |
| --- | --- | --- |
| `OnePollOwner` | One poll owner: at most one owner polls a task, and a task in the run state has exactly that owner | Invariant |
| `HomeOnly` | Home-only local poll and drop: a local task is polled, queued, listed, and dropped only on its home | Invariant |
| `BoundedReservations` | Bounded reservations: each queue entry is a reserved task in the scheduled state, and each such task has exactly one entry | Invariant |
| `ListedOnce` | Bounded remote-ready lists: each slot has at most one entry in the lists of the local owners, done or owed, and it has one exactly when its listed bit is set | Invariant |
| `ExitAfterWork` | No worker exits while a task of the runtime remains | Invariant |
| `BlockOnJoins` | block_on returns only after each task on its owner ended | Invariant |
| `ParkedHasSignal` | The parked signal home has a readable descriptor when its remote-ready list holds work or the signal flag is set | Invariant |
| `RunningHasNoSignal` | The form of reduction 18: the signal home that runs has no readable descriptor | Invariant |
| `StaleWakeRejected` | Stale-wake rejection: a wake or a cancel of an earlier generation changes no task, and a harvest changes the task of a slot only for a wake of its generation | Action property |
| `NoAdmissionAfterClose` | No admission after ingress closure | Action property |
| `StablePhases` | The side condition of the arguments below | Action property |
| `OwedWakeDelivered` | Eventual owed wake delivery: each task whose event happened, whose cancel was requested (in the cells of its owner or in its remote word), or that waits for its timer, is polled. The signal flag is taken while the signal home runs | `[]<>`, equal to `Owed(s) ~> ~Owed(s)` and to `sf ~> (~sf \/ wk[SH] = "exit")` |
| `ShutdownJoins` | Shutdown: every worker exits | `[]<>`, equal to `ing = "closed" ~> Done` |
| `BlockOnReturns` | block_on returns | `[]<>`, equal to `bo = "ending" ~> bo = "off"` |
| Deadlock | No state deadlocks | TLC deadlock check, on |

`TypeOK` is also an invariant of each main profile. For each progress property, `P ~> Q` gives
`[]<>(~P \/ Q)`. The other direction needs an argument:

- `OwedWakeDelivered`: each target includes the negation of its source, so `[]<>(~P \/ Q)` is
  `[]<>Q`, and `[]<>Q` gives `P ~> Q` with no side condition.
- `ShutdownJoins`: `StablePhases` checks that closed ingress stays closed. So from a closed
  state, `~P` never holds again, and the form gives `Done`.
- `BlockOnReturns`: `StablePhases` checks that "ending" leaves only to "off". So a state that is
  not "ending" after an "ending" state is "off".

## Bounds, faults, and fairness

The declared bounds: two workers and the block_on owner, two task slots, two generations of each
slot, local and movable tasks, and capacity refusal. A larger bound needs only a change of the
constants in a `.cfg` file. The model has no count of wakes, polls, parks, or timers: a task can
be woken, polled, and parked again forever, and repeated cycles use no finite event allowance.

The faults and free choices:

- A spawn, a publish, a signal, a timer, an old waker, an old cancel handle, the root of
  block_on, the shutdown request, and a steal can come at any time, or never.
- The sender of a publish, a spawn, or a cancel is any thread.
- A future can return Ready, register and recheck, arm its timer on the signal home, return
  Pending with its registration, or yield at any poll.
- A wake can come during a poll, while the task waits in a queue, or after its slot was reused.

The fairness is weak fairness for each step in [Physical and design assumptions](#physical-and-design-assumptions).
The model has no strong fairness (reduction 15).

## Known-bad variants

Each variant changes one rule through the constant `Bug`, and its profile checks only its own
property. The safety variants run at the declared bounds; the liveness variants run at the bounds
of reduction 12.

| Profile | Changed rule | Must violate |
| --- | --- | --- |
| `NoRecheck_bad` | The future checks its event, then registers its waker with no recheck | `OwedWakeDelivered` |
| `LoseCoalesced_bad` | The poll end loses a wake that came during the poll | `OwedWakeDelivered` |
| `StaleGen_bad` | A wake does not check the generation | `StaleWakeRejected` |
| `EarlyExit_bad` | A worker exits after shutdown when its own queues are empty, while accepted work remains | `ExitAfterWork` |
| `DoublePush_bad` | A wake of a queued task pushes it again | `BoundedReservations` |
| `DoublePushPoll_bad` | The same rule change | `OnePollOwner` |
| `StealLocal_bad` | A steal takes a local task | `HomeOnly` |
| `AdmitClosed_bad` | Admission does not check ingress | `NoAdmissionAfterClose` |
| `ParkBeforeDrain_bad` | The signal home parks again before it harvests its remote-ready list | `ParkedHasSignal` |
| `ParkBeforeDrainLive_bad` | The same rule change | `OwedWakeDelivered` |
| `ParkWithFlag_bad` | The signal home parks with the signal flag set | `OwedWakeDelivered` |
| `NoGraceWake_bad` | A cancel after the shutdown request sets the cancel bit of an idle task and does not schedule it | `ShutdownJoins` |
| `BlockOnNoCancel_bad` | After the root completes, block_on waits for its tasks and does not cancel them | `BlockOnReturns` |
| `BlockOnNoWait_bad` | block_on returns before its cancelled tasks end | `BlockOnJoins` |
| `NoDeadline_bad` | The signal home parks with no deadline while a task waits for its timer | `OwedWakeDelivered` |
| `PollEndTakesRemote_bad` | The poll end of a local task clears the woken bit of its remote word | `OwedWakeDelivered` |
| `EndKeepsWoken_bad` | The end of a local task keeps the woken bit of its remote word | `StaleWakeRejected` |
| `EndClearsListed_bad` | The end of a local task clears the listed bit of its remote word | `ListedOnce` |

The counterexamples of the evidence run, as actions:

- `NoRecheck_bad`: `Reserve`; `Admit` at `w1`; `PollStart(w1)`; `Check` (the event is not set);
  `Publish` (no waker is registered, so no wake); `RegisterLate`; `Keep`; then a cycle of parks,
  signals, and block_on calls. The task waits with its event set.
- `LoseCoalesced_bad`: `BlockOnStart`; `Park`; `SpawnLocal(b)`; `Publish` (no waker yet);
  `PollStart(b)`; `Yield` (the variant loses the wake of the spent poll budget); then
  stuttering. The task is idle with its event set.
- `StaleGen_bad`: `BlockOnStart`; `SpawnLocal(b)`; `PollStart(b)`; `Finish` (the slot frees with
  generation 2); `SpawnLocal(b)`; a `Wake` of generation 1 with the cancel bit, which changes the
  new task.
- `EarlyExit_bad`: `Reserve`; `Admit` at `w1`; `Shutdown`; `Exit(w2)` while the task waits at
  `w1`.
- `DoublePushPoll_bad`: `Reserve`; `Admit` at `w1`; `PollStart(w1)`; `Register`; a yield leaves
  the task queued at `w1`; `Publish` pushes it again; `w2` steals one entry, and `PollStart(w1)`
  takes the other.
- `NoDeadline_bad`: `Reserve`; `Admit` at `w1`; `PollStart(w1)`; `TimerArm(w1)`; `Keep(w1)`; then
  block_on calls, signals, and parks with no deadline, again and again. The task waits for its
  timer. Each park disables `TimerFire`, so weak fairness does not make the timer fire. In the
  correct model, `TimerFire` also ends a park.
- `PollEndTakesRemote_bad`: `BlockOnStart`; `SpawnLocal(b)`; `SigRaise`; `PollStart(b)`;
  `Register(b)`; `Publish(1, ext)`, a wake from another thread during the poll; `RemotePush(1)`;
  `Keep(b)`, whose poll end clears the woken bit; `Harvest(b)`, which finds no wake; then signals
  and turns of the signal home, again and again. The task is idle with its event set.
- `EndKeepsWoken_bad`: `BlockOnStart`; `SpawnLocal(b)`; `PollStart(b)`; `Register(b)`;
  `Publish(1, ext)`, whose push is owed; `Finish(b)`, which keeps the woken bit; `SpawnLocal(b)`
  in the same slot; `PollStart(b)`; `RemotePush(1)`; `Keep(b)`; `Harvest(b)`, which wakes the new
  task for the wake of the task before.
- `EndClearsListed_bad`: `BlockOnStart`; `SpawnLocal(b)`; `PollStart(b)`; `Register(b)`;
  `Publish(1, ext)`, whose push is owed; `Finish(b)`, which clears the listed bit of the slot.
- Each current trace is retained in `target/model/task-lifecycle/<profile>/<run>/trace.json`.

## Reachability

| Profile | Target | Shows |
| --- | --- | --- |
| `CancelInPoll_reach` | A cancel request comes during a poll, and the poll end schedules the task for its drop at the next poll boundary | Cancellation during a poll |
| `Reuse_reach` | A reused slot holds a live task of the second generation while wakers of the first generation can run | Slot reuse; `StaleWakeRejected` is not vacuous |
| `ShutdownRemoteWake_reach` | After the shutdown request, a wake from another thread publishes a task to a queue | Shutdown with a remote wake |
| `Refusal_reach` | A spawn finds no free slot | Capacity refusal |
| `AdmitRefused_reach` | A reservation is refused at its admission after the shutdown request | `NoAdmissionAfterClose` is not vacuous |
| `Coalesced_reach` | A wake during a poll schedules the task again at the poll end | Wake coalescing |
| `Steal_reach` | An idle worker steals a movable task and polls it | Stealing |
| `SignalWake_reach` | The signal flag waits for the parked signal home, whose descriptor is readable, while a task waits for the signal | A wake from a context that owns no worker |
| `BlockOnCancel_reach` | The end of block_on cancels a task that still waits on its owner | block_on cancels its remaining tasks |
| `TimerWake_reach` | The deadline of its park wakes the signal home, whose descriptor is not readable, while a task waits for its timer | The timed park |
| `StaleListing_reach` | A harvest takes a listing that the task before left, while a later task holds the slot | The listing of an ended task; the harvest part of `StaleWakeRejected` is not vacuous |

## Limits

The model does not cover these items. Each one is outside the task, or a later task owns it.

- A shutdown request while a block_on call runs. Each block_on call starts and ends while the
  runtime runs.
- The drain of the driver at the end of block_on. block_on drives its driver until each operation
  that it homes reaches terminal release (the design of 2026-11-14). The operation-ownership
  model checks that rule: its `Exit` of a home waits for the terminal release of each operation
  that the home holds ([operation ownership](../operation-ownership/README.md)). In this model,
  `BlockOnEnd` waits only for the tasks of its owner.
- The factory that initializes another local owner, typed messages to a state owner, and the
  waiting form of spawn.
- Join handles and their outcomes (completed, cancelled, panicked, owner failure), panics, and
  output that waits for its handle (reduction 7).
- A task with more than one event, and the replacement or the cancel of one waiter among several.
  R102 owns those cases with its bounded exploration.
- Operations, drivers, and I/O: the operation-ownership model checks them.
- Durations: the grace period, the poll budget, the bounds of a drive turn, and the delay of a
  timer after its deadline are steps with no duration. R312 tests the coarsening of a timer.
- Mixed mode: each worker polls local and movable tasks. A worker of one mode has a subset of
  these behaviors.
- The model proves no Rust code. The loom models of R301, R302, and R330 explore the remote word
  of a local slot, the slot word of the pool, and the remote-ready lists, and the correspondence
  table maps each action to its code. Only the thread of an owner changes its cells, so loom has
  no order of them to explore.

## Evidence record

All 33 profiles gave their required verdict on 2026-12-28 (R805), for the inputs
`sha256:f9e1b9fedf9f41091c87a3af7c1666f9c98ccbb78a36270ecc288d7aba24c28f` (34 files).
The host was one EC2 m8g.4xlarge (16 vCPUs, 64 GiB) with Linux 7.0, of the target
`aws-linux-arm64-ubuntu2604-memory`, in the dev-machines run `20261228T093004Z-90353`. The checkers were
Temurin JRE 21.0.13+9, TLC 1.8.0+cc8aa015febd and Apalache 0.63.0. Each search ended with an empty queue:

| Profile | Distinct states | Depth | Time |
| --- | ---: | ---: | ---: |
| `TaskLifecycle.cfg` | 327,920 | 30 | 24 s |
| `TaskLifecycle.Gens3.cfg` | 948,732 | 36 | 70 s |
| `TaskLifecycle.Workers3.cfg` | 752,271 | 34 | 61 s |
| `TaskLifecycle.Slots3.cfg` | 63,995,151 | 45 | 1 hour 49 minutes |

All 18 known-bad variants violate their named property, and all 11 witnesses reach their named target.

One more variant checks the reductions: a steal that polls a newer task and moves an older one. In a scratch
copy of `49d1ec5` it violated `OwedWakeDelivered` (2026-11-25).
