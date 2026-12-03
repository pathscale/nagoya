use std::sync::{Condvar, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

#[derive(Default)]
struct State {
    owner: [Option<ThreadId>; 4],
    calls: [u32; 4],
    release: bool,
}

static STATE: Mutex<State> = Mutex::new(State {
    owner: [None; 4],
    calls: [0; 4],
    release: false,
});
static CHANGED: Condvar = Condvar::new();

fn maintain(id: usize) {
    let mut state = STATE.lock().unwrap();
    assert_eq!(*state.owner[id].get_or_insert(thread::current().id()), thread::current().id());
    state.calls[id] += 1;
    CHANGED.notify_all();
    if id == 0 && state.calls[id] == 1 {
        while !state.release {
            state = CHANGED.wait(state).unwrap();
        }
    }
}

fn wait_for(check: impl Fn(&State) -> bool) {
    let start = Instant::now();
    let mut state = STATE.lock().unwrap();
    while !check(&state) {
        let timeout = Duration::from_secs(5).checked_sub(start.elapsed()).expect("worker timeout");
        state = CHANGED.wait_timeout(state, timeout).unwrap().0;
    }
}

fn main() {
    let pool = nagoya::runtime::Runtime::builder().workers(4).build_with_maintenance(maintain);
    let _ = pool.request_maintenance_all();
    wait_for(|s| s.calls.iter().all(|v| *v >= 1));
    let _ = pool.request_maintenance_all();
    let _ = pool.request_maintenance_all();
    STATE.lock().unwrap().release = true;
    CHANGED.notify_all();
    wait_for(|s| s.calls.iter().all(|v| *v >= 2));
    let s = STATE.lock().unwrap();
    assert_eq!(s.calls[0], 2);
    for i in 0..4 {
        for j in 0..i { assert_ne!(s.owner[i], s.owner[j]); }
    }
    println!("four distinct owners, startup and in-flight requests verified");
}
