//! Scoped application-provided WASAPI thread lifecycle setup.
//!
//! Setup runs once on each stream thread before its callback loop. The returned
//! guard stays on that thread and is dropped after the loop, including unwind.
//! A custom setup replaces CPAL's default priority promotion. Other backends
//! are unchanged. No setup or guard destruction runs inside a data callback.

use std::{any::Any, cell::RefCell, sync::Arc};

/// Setup may capture shared reporting state; its returned guard need not be Send.
pub type ThreadSetup = Arc<dyn Fn() -> Box<dyn Any> + Send + Sync>;

thread_local! {
    static SETUP: RefCell<Option<ThreadSetup>> = const { RefCell::new(None) };
}

struct RestoreSetup(Option<ThreadSetup>);

impl Drop for RestoreSetup {
    fn drop(&mut self) {
        SETUP.with(|slot| *slot.borrow_mut() = self.0.take());
    }
}

/// Build WASAPI streams with thread-local, nestable lifecycle setup.
///
/// Only streams synchronously constructed by `build` capture this setup.
/// Registration is restored on return or unwind and never leaks to another
/// caller or builder thread. The host must keep scheduling failures nonfatal.
pub fn with_thread_setup<T>(setup: ThreadSetup, build: impl FnOnce() -> T) -> T {
    let _restore = RestoreSetup(SETUP.with(|slot| slot.replace(Some(setup))));
    build()
}

pub(crate) fn current_thread_setup() -> Option<ThreadSetup> {
    SETUP.with(|slot| slot.borrow().clone())
}

pub(crate) fn run_with_thread_setup(setup: Option<ThreadSetup>, run: impl FnOnce(bool)) {
    let custom = setup.is_some();
    let _guard = setup.map(|setup| setup());
    run(custom);
}

#[cfg(test)]
mod tests {
    use std::{panic, sync::Mutex, thread};

    use super::*;

    #[test]
    fn registration_is_nested_thread_local_and_restored_on_unwind() {
        let outer: ThreadSetup = Arc::new(|| Box::new(1_u8));
        let inner: ThreadSetup = Arc::new(|| Box::new(2_u8));
        assert!(current_thread_setup().is_none());
        with_thread_setup(Arc::clone(&outer), || {
            assert!(Arc::ptr_eq(&current_thread_setup().unwrap(), &outer));
            assert!(
                thread::spawn(|| current_thread_setup().is_none())
                    .join()
                    .unwrap()
            );
            let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                with_thread_setup(inner, || panic!("builder failed"));
            }));
            assert!(result.is_err());
            assert!(Arc::ptr_eq(&current_thread_setup().unwrap(), &outer));
        });
        assert!(current_thread_setup().is_none());
    }

    struct Guard(Arc<Mutex<Vec<(&'static str, thread::ThreadId)>>>);

    impl Drop for Guard {
        fn drop(&mut self) {
            self.0
                .lock()
                .unwrap()
                .push(("drop", thread::current().id()));
        }
    }

    #[test]
    fn setup_and_cleanup_surround_loop_on_owning_thread_even_on_unwind() {
        for unwind in [false, true] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let setup_events = Arc::clone(&events);
            let setup: ThreadSetup = Arc::new(move || {
                setup_events
                    .lock()
                    .unwrap()
                    .push(("setup", thread::current().id()));
                Box::new(Guard(Arc::clone(&setup_events)))
            });
            let captured = with_thread_setup(setup, current_thread_setup);
            let loop_events = Arc::clone(&events);
            let worker = thread::spawn(move || {
                run_with_thread_setup(captured, |custom| {
                    assert!(custom);
                    loop_events
                        .lock()
                        .unwrap()
                        .push(("loop", thread::current().id()));
                    if unwind {
                        panic!("loop failed");
                    }
                });
            });
            let owner = worker.thread().id();
            assert_eq!(worker.join().is_err(), unwind);
            assert_eq!(
                *events.lock().unwrap(),
                [("setup", owner), ("loop", owner), ("drop", owner)]
            );
        }
        run_with_thread_setup(None, |custom| assert!(!custom));
    }
}
