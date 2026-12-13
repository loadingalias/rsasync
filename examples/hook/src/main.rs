//! The hook example of rsasync. A consumer of the instrumentation hook keeps a trace across
//! suspension and movement: each task takes the trace of the task that spawned it, and each poll
//! makes the trace of its task the trace of its thread. So the code of a task reads its trace on
//! each worker that polls it, also after a wait, with no argument and no wrapper of its future.
//!
//! Run it on Linux, macOS, or Windows with `cargo run -p hook`. It prints one line for each outcome.

/// Runs the example, and prints its outcomes on standard output.
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn main() -> Result<(), Box<dyn core::error::Error>> {
    journey::run(&mut std::io::stdout().lock())
}

/// The hook needs Linux, macOS, or Windows on x86_64 or aarch64.
#[cfg(not(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn main() {}

#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod journey {
    use core::cell::Cell;
    use std::collections::BTreeMap;
    use std::io::Write;
    use std::sync::Mutex;

    use rsasync::hook::{self, Event, Hook, TaskId};
    use rsasync::runtime::Runtime;
    use rsasync::task::{Outcome, spawn_movable_spread};

    /// The trace of each live task, and the next trace.
    struct Traces(Mutex<(BTreeMap<TaskId, u64>, u64)>);

    std::thread_local! {
        /// The trace of the task that this thread polls.
        static TRACE: Cell<Option<u64>> = const { Cell::new(None) };
    }

    impl Hook for Traces {
        fn event(&self, event: Event) {
            let Ok(mut traces) = self.0.lock() else {
                return;
            };
            let (traces, next) = &mut *traces;
            match event {
                // A task that code outside a task spawns starts a new trace.
                Event::Spawn { task, parent } => {
                    let trace = parent
                        .and_then(|parent| traces.get(&parent).copied())
                        .unwrap_or_else(|| {
                            *next += 1;
                            *next
                        });
                    traces.insert(task, trace);
                }
                Event::Poll { task, .. } => TRACE.set(traces.get(&task).copied()),
                Event::Polled { .. } => TRACE.set(None),
                Event::End { task, .. } => {
                    traces.remove(&task);
                }
                _ => {}
            }
        }
    }

    static TRACES: Traces = Traces(Mutex::new((BTreeMap::new(), 0)));

    /// A task reads its trace, spawns a child on a parked worker, and waits for it. The child
    /// reads the trace on its worker, and the task reads it again after its wait.
    pub(super) fn run(out: &mut impl Write) -> Result<(), Box<dyn core::error::Error>> {
        hook::install(&TRACES)?;
        let runtime = Runtime::builder().movable_workers(2).build()?;
        let handle = runtime.handle()?;
        let task = handle
            .spawn_movable(async {
                let before = TRACE.get();
                let child = spawn_movable_spread(async { TRACE.get() }).ok()?;
                let Outcome::Completed(child) = child.join().await else {
                    return None;
                };
                Some((before, child, TRACE.get()))
            })
            .map_err(|_| "the runtime refused the spawn")?;
        let Outcome::Completed(Some((before, child, after))) = task.join_blocking() else {
            return Err("the task did not complete".into());
        };
        writeln!(out, "trace of the task: {before:?}")?;
        writeln!(out, "trace of its child on another worker: {child:?}")?;
        writeln!(out, "trace of the task after its wait: {after:?}")?;
        drop(handle);
        drop(runtime.shutdown());
        Ok(())
    }
}

#[cfg(test)]
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
// The same text as the expected output in `docs/content/hook.md`. Edit both.
const EXPECTED: &str = "\
trace of the task: Some(1)
trace of its child on another worker: Some(1)
trace of the task after its wait: Some(1)
";

/// The example prints the documented outcomes.
#[cfg(test)]
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[test]
fn the_example_prints_its_documented_outcomes() {
    let mut output = Vec::new();
    journey::run(&mut output).unwrap();
    assert_eq!(String::from_utf8(output).unwrap(), EXPECTED);
}
