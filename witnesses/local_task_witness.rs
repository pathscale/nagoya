#![no_std]
#![no_main]

extern crate alloc;

use alloc::rc::Rc;
use alloc::sync::Arc;
use core::future::pending;
use core::sync::atomic::{AtomicUsize, Ordering};
use eko::thread::{ThreadId, current_id};

use nagoya::runtime::{LocalAdmissionError, Runtime};
use nagoya::sync::Notify;

#[global_allocator]
static ALLOCATOR: eko::heap::Malloc = eko::heap::Malloc;

#[cfg(not(feature = "std"))]
#[panic_handler]
fn panic(info: &core::panic::PanicInfo<'_>) -> ! {
    eko::eprintln!("{info}");
    eko::proc::abort();
}

struct Realm {
    owner: ThreadId,
    value: Rc<u8>,
    drops: Arc<AtomicUsize>,
}

impl Drop for Realm {
    fn drop(&mut self) {
        assert_eq!(current_id(), self.owner);
        self.drops.fetch_add(1, Ordering::Relaxed);
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn main(_argc: i32, _argv: *const *const u8) -> i32 {
    let runtime = Runtime::builder().workers(1).build_local(2);
    let ready = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let resumed = Arc::new(Notify::new());
    let drops = Arc::new(AtomicUsize::new(0));
    let submitter = current_id();
    let first = runtime
        .try_spawn_on(0, {
            let (ready, resume, resumed, drops) =
                (ready.clone(), resume.clone(), resumed.clone(), drops.clone());
            move || {
                let owner = current_id();
                assert_ne!(owner, submitter);
                let realm = Realm { owner, value: Rc::new(42), drops };
                async move {
                    ready.notify_one();
                    resume.notified().await;
                    assert_eq!(current_id(), realm.owner);
                    assert_eq!(*realm.value, 42);
                    resumed.notify_one();
                    pending::<()>().await;
                    drop(realm);
                }
            }
        })
        .ok()
        .expect("admit the first task");
    nagoya::block_on(ready.notified());

    let second_ran = Arc::new(Notify::new());
    let second = runtime
        .try_spawn_on(0, {
            let ran = second_ran.clone();
            move || async move {
                ran.notify_one();
                pending::<()>().await;
            }
        })
        .ok()
        .expect("admit alongside a pending realm");
    nagoya::block_on(second_ran.notified());
    let rejected = runtime.try_spawn_on(0, || async {}).err().expect("lane is full");
    assert_eq!(rejected.reason, LocalAdmissionError::Full);

    resume.notify_one();
    nagoya::block_on(resumed.notified());
    first.cancel();
    nagoya::block_on(first.finished());
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    let retried = runtime.try_spawn_on(0, rejected.factory).ok().expect("slot returned");
    nagoya::block_on(retried.finished());

    runtime.shutdown();
    nagoya::block_on(second.finished());
    let rejected = runtime.try_spawn_on(0, || async {}).err().expect("lane closed");
    assert_eq!(rejected.reason, LocalAdmissionError::Closed);
    0
}
