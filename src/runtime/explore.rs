//! Shutdown races the last worker. Two callers compete for the last handle.

use super::{Active, Drain, Handle, HandleRefused, Lifecycle};
use crate::sync::Arc;

fn lifecycle() -> Arc<Lifecycle> {
    Arc::new(Lifecycle::new(
        1,
        #[cfg(feature = "movable")]
        None,
    ))
}

#[test]
fn workers_can_exit_only_after_close_and_the_last_owner_release() {
    loom::model(|| {
        let state = lifecycle();
        let owner = Active::new(&state);
        let peer = Active::new(&state);
        let closer = {
            let state = Arc::clone(&state);
            loom::thread::spawn(move || {
                assert!(state.done.get().is_none());
                state.close(Drain::Now);
            })
        };
        drop(peer);
        assert!(state.done.get().is_none());
        drop(owner);
        closer.join().unwrap();
        assert!(state.done.get().is_some());
    });
}

#[test]
fn only_one_caller_gets_the_last_handle_and_drop_returns_its_place() {
    loom::model(|| {
        let state = lifecycle();
        let caller = {
            let state = Arc::clone(&state);
            loom::thread::spawn(move || Handle::new(&state, None, None))
        };
        let first = Handle::new(&state, None, None);
        let second = caller.join().unwrap();
        assert!(matches!(
            (first, second),
            (Ok(_), Err(HandleRefused::TooMany)) | (Err(HandleRefused::TooMany), Ok(_))
        ));
        let next = Handle::new(&state, None, None).unwrap();
        assert!(matches!(next.try_clone(), Err(HandleRefused::TooMany)));
    });
}
