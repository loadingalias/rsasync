# Check the design models

Two directories contain four TLA+ modules. Each profile checks one module at specified bounds.

| Module | Profiles | What it checks |
| --- | ---: | --- |
| [OperationOwnership](../../models/operation-ownership/README.md) | 61 | Ownership, cancellation, terminal release, detached buffers and shutdown on io_uring and IOCP |
| [RegisteredSend](../../models/operation-ownership/README.md#registered-sends) | 14 | Registration charges, failed sends, refusals, late notifications, reset and teardown |
| [SendQueue](../../models/operation-ownership/README.md#the-send-queue-r419) | 25 | Immediate and queued sends, file ranges, prefix counts, byte and region limits, order and close without peer progress |
| [TaskLifecycle](../../models/task-lifecycle/README.md) | 35 | Admission, wake delivery, reuse, polling, cancellation, parking and shutdown |

A pass covers the model at its stated bounds. The [worker exit regression](../../models/task-lifecycle/README.md#worker-exit-in-the-runtime) checks the runtime separately.
Native driver tests check [UDP](udp.md#request-a-zero-copy-send) and [TCP](tcp.md#request-a-zero-copy-send) release notices on io_uring and [epoll](epoll.md#zero-copy-sends).
They also cover [TCP close with a pending release](tcp.md#close-with-a-pending-release) and late notices after reset.
Use [Loom](concurrency-exploration.md) for shared state and native tests for kernel behavior.

## Install the checkers

The model command uses the Rust toolchain that `rust-toolchain.toml` pins and three tools. Put
one version of each tool under `~/.local/opt/<name>/<version>/`:

| Name | Version for the 2026-12-19 checks | Source | Path that the command uses |
| --- | --- | --- | --- |
| `temurin-jre` | 21.0.13.1+2 | [Eclipse Temurin](https://adoptium.net/temurin/releases/?version=21) JRE 21 | `bin/java` (on macOS, `Contents/Home/bin/java`) |
| `tla2tools` | 1.8.0+7c00e6c4f31e | [TLA+ release v1.8.0](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0) | `tla2tools.jar` |
| `apalache` | 0.63.0 | [Apalache release v0.63.0](https://github.com/apalache-mc/apalache/releases/tag/v0.63.0), `apalache-0.63.0.tgz` without its top directory | `bin/apalache-mc` |

Compare each download with the SHA-256 that its release publishes. The TLA+ project builds the
v1.8.0 release again from its main branch, so its `tla2tools.jar` changes in place. A newer build
can give other state counts, but it must give the same verdicts. Each evidence record names the
`TLC2 Version` line of its build.

The command does not install anything. If a checker is missing, or two versions of one are
present, it stops and names the directory.

## Run the model

From the repository root, select one profile for a focused check.
The full matrix includes the [large profiles](#large-profiles). Check the host limits first.

```sh
cargo xtask model operation-ownership/SendQueue.cfg                    # ordered sends
cargo xtask model operation-ownership/OperationOwnership.ZcWait_bad.cfg # one profile
cargo xtask model task-lifecycle/TaskLifecycle.cfg                      # the declared task-lifecycle profile
```

Use `cargo xtask model operation-ownership` for all three modules in that directory.
Use `cargo xtask model` for all 135 profiles. You can give several selections to one command.
Only one run holds the host lock at a time.

The command prints the digest of the model files, then one result for each profile:

```text
files of .../target/model/inputs/<run>/operation-ownership: sha256:<digest> (<count> files)
── tlc operation-ownership/OperationOwnership.ZcWait_bad.cfg
   `CloseReturns` is violated: as the known-bad variant requires, in 0.93s (exit status: 13)
```

- A main profile passes with `ok` and exit status 0: a complete search with no violation. The
  command reads the checker's own summary: TLC must report 0 states left on the queue, and
  Apalache the outcome `NoError` with no timed-out query. A search that stopped early fails as
  inconclusive, also when the checker exits with 0. Each checker runs with a cleared environment.
  Apalache uses an explicit empty JSON configuration and the pinned JRE on its path, so inherited
  options and user-wide settings cannot change the check.
- A `_bad` profile is a known-bad variant. It passes only when the checker reports a violation
  of its one property.
- A `_reach` profile is a reachability witness. It passes only when the checker reaches its
  target.

The command exits 0 when every selected profile passes. The output of each profile goes to
`target/model/<directory>/<profile>/<run>/`. Each run keeps `checker.log`,
`stderr.log`, and `trace.json` for a violation. It also keeps the exact profile and imported local
modules in `source/`, which is the directory that the checker reads. `run.txt` records the command,
source hashes, installed checker hashes, runner identity, original exit status, and verdict.
The command first retains the selected model directories under `target/model/inputs/<run>/`,
then validates and runs profiles from that revision. A new run never replaces an earlier one.
A record with no final verdict is incomplete.

TLC uses `-XX:+ExitOnOutOfMemoryError`: Java stops on heap exhaustion. This prevents the
pinned checker's [liveness index](https://github.com/tlaplus/tlaplus/blob/bc1b506bdcad/tlatools/org.lamport.tlatools/src/tlc2/tool/liveness/NodePtrTable.java)
from continuing after a failed allocation leaves its index arrays inconsistent. Such a run fails;
it gives no verification result.

Use a profile's source-closure hash to identify its exact inputs. Reuse a result only when those
inputs, the checker, and its assumptions still apply. The whole-directory digest also includes
`induction.matrix` when a model has one. Before any check, that file requires the whole
initialization, induction-step, and safety profiles for each declared domain. The step checks
`Next` and `IndInv` directly through Apalache, so adding a transition or invariant clause also adds
it to that obligation. A fault or witness cannot supply a proof. An induction profile can pair
`--discard-disabled=false` with `--no-deadlock=true` to omit enabledness prechecks. This does not
remove a transition or invariant check. The model must state its separate argument for enabledness
and for the complete, nonempty domain of its invariant initializer.

A Step profile can use `--tuning-options=search.invariantFilter=1->.*` when its initializer
already includes `IndInv`. This checks every invariant clause at the successor state and omits
the redundant initial-state check. The matrix rejects narrower filters, transition filters,
and filters on Init or Safety.

Apalache profiles can name a TLC configuration with `--config` and solver settings with
`--tuning-options-file`. Each input must be a file in the model directory, named without a directory
prefix. The command retains it with the profile. The runner owns `--config-file`; use the two model
input options for explicit settings.

## Large profiles

The 25 send queue profiles and 14 registered send profiles use small bounds.
`OperationOwnership` has 49 fault and witness checks and 12 complete searches.
The complete searches take longer. The largest profiles have these results on quiet EC2 hosts with
16 vCPUs and 32 GiB (2026-12-14):

| Profile | Distinct states | Time | Host |
| --- | --- | --- | --- |
| `OperationOwnership.UringWide.cfg` | 25,858,420 | 40.8 minutes | c8i.4xlarge |
| `OperationOwnership.UringOps3.cfg` | 22,667,262 | 35.5 minutes | c8g.4xlarge |
| `OperationOwnership.IocpOps3.cfg` | 5,346,830 | 7.9 minutes | c8g.4xlarge |
| `OperationOwnership.IocpWide.cfg` | 3,246,160 | 4.1 minutes | c8i.4xlarge |

The [model evidence record](../../models/operation-ownership/README.md#evidence-record)
gives every positive profile, its host, and its retained evidence.
Each profile must finish within one hour on a 16-vCPU host, so that a run of every profile after a
change stays short. The user set one exception, `TaskLifecycle.Slots3.cfg`, below. Before you run a new large profile in full, run it for 10 minutes, and estimate
its full size from the growth of the distinct states and the queue. An interrupted sample gives no result. The full profile must finish within one hour;
a larger host does not change that limit. Make the model smaller
only in a way that keeps the result sound: symmetry over identical processes, a bound that the
model proves, or an inductive proof. Each such change needs a known-bad variant that still fails
under it. A smaller bound must still reach each failure that the model names, and it needs a
profile with that bound raised by one.

The task-lifecycle gate has 35 profiles. Its 34 profiles other than `Slots3` take about 475
seconds of checker time on a Mac with 10 cores. Its largest profile has this result on an EC2
m8g.4xlarge (16 vCPUs, 64 GiB, 2026-12-03):

| Profile | Distinct states | Time |
| --- | --- | --- |
| `TaskLifecycle.Slots3.cfg` | 86,287,353 | 2 hours 43 minutes |

The split word of a local task (R330) made the model about three times larger, so `Slots3` has a
limit of three hours on a host with 64 GiB, in place of the one hour above (the user, 2026-12-02).
Run it on the target `aws-linux-arm64-ubuntu2604-memory` with a lease of 180 minutes. The model
README gives each reduction with its soundness argument. TLC takes a quarter of the memory of the
host for its heap by default. The [model evidence record](../../models/task-lifecycle/README.md#evidence-record)
gives every positive profile and its host. The model does not check a shutdown request during
block_on, join handles and their outcomes, a task with more than one event, operations and I/O,
or durations. Its [limits](../../models/task-lifecycle/README.md#limits) give the full list.

Use a host that fits each affected profile. Keep the results from each host with the same revision.

### Run a profile on a remote host

`models/remote.sh` runs the selected profiles on one Linux host. The host receives the commit at `HEAD`.
Commit the model first. From a clean detached worktree, preview the plan for [`Slots3`](#large-profiles).

```sh
MODEL_TARGET=aws-linux-arm64-ubuntu2604-memory DEV_MACHINE_MAX_LEASE_MINUTES=180 \
  ~/dev-machines/dev-machine run rsasync aws-linux-arm64-ubuntu2604-memory --ephemeral \
  --local bash models/remote.sh task-lifecycle/TaskLifecycle.Slots3.cfg
```

Check that the plan selects one `m8g.4xlarge` with 64 GiB. After approval, add `--execute` immediately after `--ephemeral`.

The script sends the commit to the host as a Git bundle, so the commit needs no push, and the
record of the run names the revision. It copies TLC and Apalache from `~/.local/opt` of your
host, so the remote host runs the same builds. The remote host downloads the JRE of its own
platform and compares it with the SHA-256 of its release. The output ends with the record
(`run.txt`) and the checker summary of each profile. The lease must cover the setup, the check,
and the collection.

## When a profile fails

- A main profile reports a violation. The trace in `trace.json` starts at an initial state.
  Compare each step with the design's transitions. If the model follows the design, the trace is
  a counterexample to a design rule: the design changes first, and then the model. If the model
  does not follow the design, correct the model.
- A `_bad` profile reports "no violation". It has not supplied the required failure. Check
  whether the bounds reach the fault, the faulty transition runs, and the property detects
  the violating result before you change the profile.
- A profile reports a violation of a property other than its own. The variant fails for another
  reason, so it shows nothing about its own property.

Run every profile whose inputs changed or whose earlier inputs you cannot verify.
Record the new digest and results in the model's README. Identify any results that you reuse.
