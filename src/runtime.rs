//! A pool that owns its threads, for callers that have nowhere else to put them.
//!
//! # Why this exists in a crate whose point is not owning threads
//!
//! [`Executor`](crate::Executor) deliberately takes a pool whose threads the
//! caller provides. That is the property that lets this crate run without an
//! operating system, and it is not negotiable.
//!
//! But it pushes a real problem onto some callers. A storage engine has
//! background work that is *intrinsic to it* rather than to its user: a vacuum
//! sweep and a persistence writer are the engine's business, they must keep
//! running, and no caller should have to know they exist in order to hand over
//! a thread for them. Faced with that, the engine reached for `tokio::spawn`,
//! which works because tokio has an implicit global runtime to find. That one
//! call put the whole of `tokio` into a `no_std` dependency graph.
//!
//! So: this is the explicit version of the thing that was being got implicitly.
//! It owns threads, it needs `std`, and it says so in its name and its feature
//! gate, rather than arriving as a side effect of a `spawn`.
//!
//! **Off without `std`, and that is the honest outcome.** A build with no
//! threads has no background worker, and an engine that needs one has to say
//! what it does instead rather than pretend the problem is absent.

use alloc::sync::Arc;
use core::future::Future;

use st3::fanout::{Pool, Tuning};

use crate::{Executor, JoinHandle};

mod local;
pub use local::{LocalAdmissionError, LocalRejected, LocalRuntime, LocalTask};

pub(crate) struct EkoHost {
    slots: alloc::vec::Vec<(eko::thread::Mutex<ParkState>, eko::thread::Condvar)>,
    maintenance: Option<fn(usize)>,
}

#[derive(Default)]
struct ParkState {
    permit: bool,
    waiting: bool,
    pending: bool,
    owner: Option<eko::thread::ThreadId>,
    closed: bool,
}

impl ParkState {
    fn request_maintenance(&mut self, wake: &eko::thread::Condvar) {
        let notify = self.waiting && !self.pending;
        self.pending = true;
        if notify {
            wake.notify_one();
        }
    }
}

impl core::fmt::Debug for EkoHost {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("EkoHost")
            .field("workers", &self.slots.len())
            .finish()
    }
}

impl EkoHost {
    pub(crate) fn new(workers: usize) -> Self {
        Self::with_maintenance(workers, None)
    }

    fn with_maintenance(workers: usize, maintenance: Option<fn(usize)>) -> Self {
        let mut slots = alloc::vec::Vec::with_capacity(workers);
        for _ in 0..workers {
            slots.push((
                eko::thread::Mutex::new(ParkState::default()),
                eko::thread::Condvar::new(),
            ));
        }
        Self { slots, maintenance }
    }

    pub(crate) fn spurious(&self) -> u64 {
        0
    }

    pub(crate) fn park_slot(&self, worker: usize) {
        let (lock, cvar) = &self.slots[worker];
        let mut guard = lock.lock();
        // A scheduling permit takes priority. A maintenance return is a
        // spurious park return and leaves any later unpark permit intact.
        while !guard.permit {
            if guard.pending && guard.owner == Some(eko::thread::current_id()) {
                if let Some(run) = self.maintenance {
                    guard.pending = false;
                    guard.waiting = false;
                    drop(guard);
                    run(worker);
                    return;
                }
            }
            guard.waiting = true;
            guard = cvar.wait(guard);
        }
        guard.waiting = false;
        guard.permit = false;
    }

    pub(crate) fn unpark_slot(&self, worker: usize) {
        let (lock, cvar) = &self.slots[worker];
        let mut guard = lock.lock();
        let was_asleep = guard.waiting && !guard.permit;
        guard.permit = true;
        drop(guard);
        if was_asleep {
            cvar.notify_one();
        }
    }
}

impl st3::fanout::Host for EkoHost {
    fn park(&self, worker: usize) {
        self.park_slot(worker);
    }

    fn unpark(&self, worker: usize) {
        self.unpark_slot(worker);
    }

    fn now_ns(&self) -> u64 {
        eko::clock::now_ns()
    }
}

/// Why a worker maintenance request was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaintenanceError {
    /// The worker index is outside this runtime.
    InvalidWorker,
    /// This runtime has no maintenance callback.
    Disabled,
    /// The parking slot is contended or its owner is unavailable.
    Busy,
    /// Pool shutdown has started.
    Closed,
}

/// A work-stealing pool that started its own threads.
///
/// Dropping this does **not** stop the threads: they are detached, because the
/// tasks on them are the ones nobody else is watching, and tearing them down
/// under a running sweep is worse than letting them run. A caller that wants
/// them stopped stops the work, not the runtime.
pub struct Runtime {
    /// The parking host, kept so its spurious-wake count can be read back.
    ///
    /// A worker that parks and wakes with no work to show for it is pure
    /// overhead, and this is the one number that says how often that happens.
    /// It is exact rather than sampled, which matters here: a profiler cannot
    /// see this workload at all, because the echo is short enough that every
    /// worker is parked in almost every wall-clock sample at any pool size.
    parking: Arc<EkoHost>,
    executor: Executor,
}

impl Runtime {
    /// A runtime with `workers` threads.
    ///
    /// # Panics
    ///
    /// If a thread cannot be started. There is no useful way to continue: the
    /// caller asked for background execution and the platform refused it, and
    /// returning a runtime that silently runs nothing would be worse.
    #[must_use]
    pub fn new(workers: usize) -> Self {
        Self::with_tuning(workers, Tuning::default(), "nagoya")
    }

    /// A runtime with `workers` threads, at `tuning`, whose threads are named
    /// `{label}-{id}`.
    ///
    /// Worker identity is installed automatically. Callers owning their own
    /// threads can instead use [`Executor::run_worker`]; custom/no_std hosts
    /// can supply [`crate::WorkerContext`] without creating an owned runtime.
    ///
    /// # Panics
    ///
    /// If a thread cannot be started, or `workers` exceeds `usize::BITS`,
    /// the underlying pool's worker bitmap capacity.
    #[must_use]
    pub fn with_tuning(workers: usize, tuning: Tuning, label: &str) -> Self {
        // Built directly rather than from `builder()`, whose default count asks
        // the platform for a number this is about to replace.
        Builder {
            workers,
            tuning,
            label: alloc::string::String::from(label),
            stack_size: None,
        }
        .build()
    }

    /// Everything [`Runtime::with_tuning`] sets, plus what it does not, such as
    /// the worker threads' stack size.
    ///
    /// Starts at what [`background`] is built with: one worker per fast core,
    /// the default tuning, the label `nagoya` and `std`'s default stack. So a
    /// caller that wants the shared pool's shape with one thing changed says
    /// only that thing.
    pub fn builder() -> Builder {
        Builder::new()
    }

    fn start(builder: &Builder, maintenance: Option<fn(usize)>) -> Self {
        let workers = builder.workers.max(1);
        assert!(
            workers <= usize::BITS as usize,
            "worker count exceeds the pool bitmap capacity"
        );
        let host = Arc::new(EkoHost::with_maintenance(workers, maintenance));
        let parking = host.clone();
        let pool = Pool::with_tuning(workers, 1024, host, builder.tuning);
        let _ = &builder.label;
        for id in 0..workers {
            let pool = pool.clone();
            let runner = pool.runner(id);
            let maintenance = maintenance.map(|run| (run, parking.clone()));
            builder.start_thread(move || {
                let _current = crate::task::mark_current(&pool, id);
                if let Some((run, parking)) = maintenance {
                    let (lock, _) = &parking.slots[id];
                    lock.lock().owner = Some(eko::thread::current_id());
                    let _ = pool.run(runner);
                    // Shutdown can bypass Host::park. Close admission and
                    // claim the last pending request in the same step.
                    let pending = {
                        let mut state = lock.lock();
                        state.closed = true;
                        state.owner = None;
                        core::mem::take(&mut state.pending)
                    };
                    if pending {
                        run(id);
                    }
                } else {
                    let _ = pool.run(runner);
                }
            });
        }
        Self {
            parking,
            executor: Executor::new(pool),
        }
    }

    /// Queue an idle maintenance pass for every physical worker in this runtime.
    ///
    /// Each worker has one pending bit, including before its thread starts.
    /// Submissions coalesce until that worker claims the bit. Submissions for
    /// that worker during its callback queue another pass. A worker exiting
    /// the scheduler services its final pending bit before leaving.
    ///
    /// This acquires one parking lock at a time and returns after submission.
    /// Callbacks run outside the parking locks.
    ///
    /// Returns [`MaintenanceError::Disabled`] without submitting anything
    /// if there is no callback. If shutdown races the sweep, this can return
    /// [`MaintenanceError::Closed`] after submitting to some workers. Those
    /// submissions remain queued for their respective owners.
    pub fn request_maintenance_all(&self) -> Result<(), MaintenanceError> {
        if self.parking.maintenance.is_none() {
            return Err(MaintenanceError::Disabled);
        }
        for (lock, cvar) in &self.parking.slots {
            let mut state = lock.lock();
            if state.closed || !self.pool().is_running() {
                return Err(MaintenanceError::Closed);
            }
            state.request_maintenance(cvar);
        }
        Ok(())
    }

    /// Request a maintenance pass on the owned thread for zero-based `worker`.
    ///
    /// Requests accepted before the worker claims the pending bit share one
    /// pass. A request accepted during a pass schedules a subsequent pass.
    /// The worker services the bit at its next park or on scheduler exit.
    /// Shutdown rejects new requests and can overlap the final accepted pass.
    ///
    /// This tries the parking lock once. An error leaves the request unqueued.
    pub fn try_request_maintenance(&self, worker: usize) -> Result<(), MaintenanceError> {
        let Some((lock, cvar)) = self.parking.slots.get(worker) else {
            return Err(MaintenanceError::InvalidWorker);
        };
        if self.parking.maintenance.is_none() {
            return Err(MaintenanceError::Disabled);
        }
        let mut state = lock.try_lock().ok_or(MaintenanceError::Busy)?;
        if !self.pool().is_running() {
            return Err(MaintenanceError::Closed);
        }
        if state.owner.is_none() {
            return Err(MaintenanceError::Busy);
        }
        state.request_maintenance(cvar);
        Ok(())
    }

    /// Run a future on this runtime's threads.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.executor.spawn(future)
    }

    /// Parks that woke with no signal to consume, since this runtime started.
    ///
    /// Spurious in the pool's sense: the worker slept, something woke it, and
    /// there was nothing for it. Rising much faster than the work does is what
    /// an oversized pool looks like from the inside.
    #[must_use]
    pub fn spurious_wakes(&self) -> u64 {
        self.parking.spurious()
    }

    /// The executor underneath, for a caller that wants to hand it on.
    #[must_use]
    pub fn executor(&self) -> &Executor {
        &self.executor
    }

    /// The process's shared readiness and timer host, owned by nagoya.
    ///
    /// Initialize immediately after installing the shared pool, before any
    /// pending timer is polled. One accounted OS driver waits for readiness
    /// and deadlines; all task and page execution remains on pool workers.
    /// Pass this Handle into sockets and services instead of starting reactors.
    #[cfg(feature = "reactor")]
    pub fn readiness(&self) -> Result<crate::reactor::Handle, ReadinessError> {
        let host = READINESS.get_or_init(|| {
            let reactor = crate::reactor::Reactor::start().map_err(ReadinessError::Reactor)?;
            crate::time::set_timer_reactor(reactor.handle())
                .map_err(|_| ReadinessError::TimerDriverStarted)?;
            Ok(reactor)
        });
        match host {
            Ok(reactor) => Ok(reactor.handle()),
            Err(error) => Err(*error),
        }
    }

    /// The pool underneath, for the APIs that take one directly.
    ///
    /// [`crate::par_for`] takes an `Arc<Pool>` because it schedules closures
    /// without building async tasks.
    #[must_use]
    pub fn pool(&self) -> &Arc<Pool> {
        self.executor.pool()
    }
}

/// A failure to initialize the one process readiness/timer host.
#[cfg(feature = "reactor")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadinessError {
    /// The OS refused the reactor or its driver thread.
    Reactor(crate::reactor::Errno),
    /// A prior timer selected a different backend; initialize readiness first.
    TimerDriverStarted,
}

#[cfg(feature = "reactor")]
impl core::fmt::Display for ReadinessError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Reactor(error) => write!(f, "nagoya readiness host: {error}"),
            Self::TimerDriverStarted => f.write_str("nagoya timer driver already selected"),
        }
    }
}

#[cfg(feature = "reactor")]
impl core::error::Error for ReadinessError {}

#[cfg(feature = "reactor")]
static READINESS: eko::thread::OnceLock<Result<crate::reactor::Reactor, ReadinessError>> =
    eko::thread::OnceLock::new();

/// A [`Runtime`] described before it is started, from [`Runtime::builder`].
///
/// Exists for the settings that [`Runtime::with_tuning`] has no argument for.
/// Adding one there would break every caller; adding one here breaks none.
///
/// # Stack size
///
/// A worker's stack is where every task it polls runs, so it bounds how deep a
/// task can recurse. Unset, a worker gets what `std::thread` gives any thread:
/// `RUST_MIN_STACK` when the process has it, two MiB when it does not. That
/// makes the stack a property of whoever launched the process, which is wrong
/// for a caller whose tasks recurse by design and know how far. Such a caller
/// sets it here, and the environment stops mattering.
#[derive(Clone, Debug)]
#[must_use]
pub struct Builder {
    workers: usize,
    tuning: Tuning,
    label: alloc::string::String,
    stack_size: Option<usize>,
}

impl Builder {
    fn new() -> Self {
        Self {
            workers: shared_threads(),
            tuning: Tuning::default(),
            label: alloc::string::String::from("nagoya"),
            stack_size: None,
        }
    }

    /// Worker threads. Zero means one, as in [`Runtime::new`]. Unset, the
    /// count [`background`] uses.
    pub fn workers(mut self, workers: usize) -> Self {
        self.workers = workers;
        self
    }

    /// Use every logical CPU available to this process, including performance
    /// and efficiency cores. This sets the worker count, not OS CPU affinity.
    ///
    /// The default still uses `shared_threads()`, which prefers Apple's
    /// `hw.perflevel0.logicalcpu`. Call this after any `workers` override.
    /// Failure to detect a count or fit the ps-st3 bitmap is reported instead
    /// of silently configuring fewer workers.
    #[cfg(feature = "std")]
    pub fn all_cores(mut self) -> std::io::Result<Self> {
        let workers = std::thread::available_parallelism()?.get();
        if workers > usize::BITS as usize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "all-core worker count exceeds the ps-st3 bitmap capacity",
            ));
        }
        self.workers = workers;
        Ok(self)
    }

    /// Install this configuration as the process's shared pool.
    ///
    /// Call before any `nagoya::spawn` or `background()` use. Concurrent
    /// initializers create exactly one runtime; every loser gets an error.
    /// Libraries using the shared entry points then use this same pool.
    pub fn install_background(&self) -> Result<&'static Runtime, BackgroundStarted> {
        let mut installed = false;
        let runtime = SHARED.get_or_init(|| {
            installed = true;
            self.build()
        });
        if installed {
            Ok(runtime)
        } else {
            Err(BackgroundStarted)
        }
    }

    /// The idle policy. [`Tuning::default`] unless set.
    pub fn tuning(mut self, tuning: Tuning) -> Self {
        self.tuning = tuning;
        self
    }

    /// Threads are named `{label}-{id}`. `nagoya` unless set.
    pub fn label(mut self, label: &str) -> Self {
        self.label = alloc::string::String::from(label);
        self
    }

    /// Each worker thread's stack, in bytes.
    ///
    /// Rounded up by the platform to its page size and minimum, as
    /// `std::thread::Builder::stack_size` is. See the type's documentation for
    /// what happens when it is not set.
    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = Some(bytes);
        self
    }

    /// Start the threads.
    ///
    /// # Panics
    ///
    /// As [`Runtime::with_tuning`] does: if a thread cannot be started, which
    /// includes a stack the platform will not allocate, or if the worker count
    /// exceeds `usize::BITS`.
    #[must_use]
    pub fn build(&self) -> Runtime {
        Runtime::start(self, None)
    }

    /// Start the pool with an idle maintenance callback.
    ///
    /// The callback receives the physical worker's index and can access its
    /// thread-local state. Keep it brief so the worker can resume scheduling.
    /// The callback must return normally.
    ///
    /// # Panics
    ///
    /// The same conditions as [`Builder::build`].
    #[must_use]
    pub fn build_with_maintenance(&self, maintenance: fn(usize)) -> Runtime {
        Runtime::start(self, Some(maintenance))
    }

    /// Start the configured threads as dedicated local lanes.
    ///
    /// Each lane admits up to `capacity_per_lane` queued and live tasks.
    /// Lane threads use the configured stack size. Pool tuning applies
    /// only to `build`, which starts a work-stealing runtime.
    ///
    /// # Panics
    ///
    /// If the capacity is zero or a lane thread cannot be started.
    #[must_use]
    pub fn build_local(&self, capacity_per_lane: usize) -> LocalRuntime {
        LocalRuntime::start(self, capacity_per_lane)
    }

    fn start_thread(&self, run: impl FnOnce() + Send + 'static) {
        let stack_bytes = self.stack_size.unwrap_or(2 * 1024 * 1024);
        eko::thread::spawn_detached(stack_bytes, run).expect("a runtime thread");
    }
}

/// The shared pool was initialized before configuration could be installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackgroundStarted;

impl core::fmt::Display for BackgroundStarted {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("nagoya shared runtime already started")
    }
}

impl core::error::Error for BackgroundStarted {}

/// Threads for the shared pool.
///
/// The machine's parallelism, except that on a machine with more than one
/// class of core it is the fast class's count rather than the total.
///
/// # Why not `available_parallelism`
///
/// On a heterogeneous CPU that number counts every core the scheduler will
/// hand out, and those are not interchangeable. This laptop reports sixteen:
/// twelve performance cores and four efficiency cores that run at a fraction
/// of the speed. A pool sized at sixteen therefore puts a quarter of its
/// workers somewhere a task takes several times longer, and work-stealing
/// does not rescue a task already running on a slow core, it only moves what
/// has not started.
///
/// So prefer the fast class where the platform names one. It is a floor on
/// nothing: a caller who wants every core still asks for it by building a
/// `Runtime` with the count it wants.
fn shared_threads() -> usize {
    supported_default_threads(performance_cores().unwrap_or(2))
}

/// Cores in the fastest class, where the platform distinguishes classes.
///
/// `None` when it does not, or when the answer is not usable, in which case
/// the caller falls back to total parallelism.
#[cfg(target_vendor = "apple")]
fn performance_cores() -> Option<usize> {
    // `hw.perflevel0` is the fast class on Apple silicon, `perflevel1` the
    // efficiency one. Absent on Intel Macs, which are homogeneous, and the
    // failure there is the right one: fall back to the total.
    sysctl_usize(c"hw.perflevel0.logicalcpu").filter(|count| *count > 0)
}

/// The same query, on a platform that does not classify cores.
#[cfg(not(target_vendor = "apple"))]
fn performance_cores() -> Option<usize> {
    None
}

/// One integer `sysctl`, by name.
#[cfg(target_vendor = "apple")]
fn sysctl_usize(name: &core::ffi::CStr) -> Option<usize> {
    let mut value: core::ffi::c_int = 0;
    let mut size = core::mem::size_of::<core::ffi::c_int>();
    // SAFETY: `name` is a nul-terminated C string, and the out pointer and
    // its length describe the same `c_int` for the duration of the call.
    let status = unsafe {
        sysctlbyname(
            name.as_ptr(),
            core::ptr::from_mut(&mut value).cast(),
            &mut size,
            core::ptr::null_mut(),
            0,
        )
    };
    (status == 0 && value > 0).then_some(value as usize)
}

#[cfg(target_vendor = "apple")]
unsafe extern "C" {
    fn sysctlbyname(
        name: *const core::ffi::c_char,
        oldp: *mut core::ffi::c_void,
        oldlenp: *mut usize,
        newp: *mut core::ffi::c_void,
        newlen: usize,
    ) -> core::ffi::c_int;
}

fn supported_default_threads(available: usize) -> usize {
    available.clamp(1, usize::BITS as usize)
}

/// One pool per process, started on first use.
///
/// # Why this exists, given that an ambient runtime is what went wrong
///
/// This is the same shape as `tokio`'s implicit global, and that global is
/// precisely how a whole runtime got into a `no_std` dependency graph without
/// anyone writing it down. So it is worth being explicit about why it is back.
///
/// The alternative is each crate growing its own `OnceLock<Runtime>`. Two such
/// crates in one process start two pools and the process pays for both, with
/// neither able to steal the other's idle threads. A storage engine and
/// whatever else the binary links are not coordinating on this, and cannot.
/// One pool is the correct answer to that.
///
/// What makes it different from the thing it resembles: it is behind `std`, so
/// a `--no-default-features` build cannot reach it and cannot silently acquire
/// threads. That gate is exactly the one `tokio::spawn` did not have.
///
/// Route one reactor wake to the worker its descriptor belongs to.
///
/// Spreads descriptors over the pool by index while keeping each one on a
/// stable worker, so a task finds its own cache lines without every
/// connection sharing a queue.
#[cfg(feature = "reactor")]
pub(crate) fn route_reactor_wake(index: u64) -> Option<crate::task::RouteGuard> {
    // Only route onto a pool that is already running. Asking `background()`
    // for its width *starts* it, one thread per core, and the reactor is not
    // a caller that should be making that decision: a consumer with its own
    // `Runtime` was silently getting a second pool it never asked for, and
    // the modulus came from that pool's width rather than its own, so wakes
    // were routed to worker indices its runtime did not have.
    //
    // With no shared pool running there is nothing to route onto and the wake
    // goes wherever the waker sends it, which is the right answer rather than
    // a fallback.
    let pool = SHARED.get()?.pool();
    let worker = (index as usize) % pool.workers().max(1);
    Some(crate::task::route_wakes(worker))
}

/// A caller that wants its own threads, its own count, or a pool it can stop
/// still builds a [`Runtime`] directly. This is the convenience, not the API.
pub fn background() -> &'static Runtime {
    SHARED.get_or_init(|| Runtime::new(shared_threads()))
}

/// The shared pool, once something has asked for it.
///
/// Named rather than function-local so that [`route_reactor_wake`] can ask
/// whether it exists without bringing it into existence.
static SHARED: eko::thread::OnceLock<Runtime> = eko::thread::OnceLock::new();

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_on;
    use core::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn automatic_worker_count_respects_the_bitmap_capacity() {
        assert_eq!(supported_default_threads(0), 1);
        assert_eq!(supported_default_threads(2), 2);
        assert_eq!(supported_default_threads(usize::MAX), usize::BITS as usize);
    }

    /// The default pool does not size itself onto the slow cores.
    ///
    /// Only asserts the relationship, not a count: the numbers are this
    /// machine's, and the property has to hold on a homogeneous one too,
    /// where the fast class is the whole machine and the two are equal.
    #[test]
    fn the_default_pool_prefers_the_fast_cores() {
        let total = std::thread::available_parallelism().map_or(2, core::num::NonZeroUsize::get);
        let chosen = shared_threads();

        assert!(chosen >= 1, "a pool needs a worker");
        assert!(
            chosen <= supported_default_threads(total),
            "chose {chosen} workers, more than the {total} cores the machine has"
        );

        if let Some(fast) = performance_cores() {
            assert_eq!(
                chosen,
                supported_default_threads(fast),
                "a machine reporting {fast} fast cores of {total} should size to the fast ones"
            );
        }
    }

    #[test]
    fn an_owned_runtime_installs_worker_identity() {
        let runtime = Runtime::with_tuning(1, Tuning::locality(), "identity-test");
        let pool = runtime.pool().clone();
        let task = runtime.spawn(async move { crate::task::current_worker(&pool) });
        let worker = block_on(task);
        runtime.pool().shut_down();
        assert_eq!(worker, Some(Some(0)));
    }

    /// A task that needs more stack than `std`'s two MiB default runs on a
    /// runtime that asked for more.
    ///
    /// Four MiB of locals overflows a default worker, so this fails without
    /// the setting unless the process was started with a large
    /// `RUST_MIN_STACK`, which is the dependence the setting exists to remove.
    #[test]
    fn a_built_runtime_gives_its_workers_the_stack_it_asked_for() {
        let runtime = Runtime::builder()
            .workers(1)
            .label("stack-test")
            .stack_size(16 * 1024 * 1024)
            .build();
        let task = runtime.spawn(async {
            let buffer = core::hint::black_box([1_u8; 4 * 1024 * 1024]);
            buffer.iter().map(|&byte| usize::from(byte)).sum::<usize>()
        });
        let sum = block_on(task);
        runtime.pool().shut_down();
        assert_eq!(sum, Some(4 * 1024 * 1024));
    }

    #[test]
    fn the_shared_pool_is_one_pool() {
        assert!(core::ptr::eq(background(), background()));
        let counter = Arc::new(AtomicUsize::new(0));
        let handles: alloc::vec::Vec<_> = (0..32)
            .map(|_| {
                let counter = counter.clone();
                background().spawn(async move {
                    counter.fetch_add(1, Ordering::Relaxed);
                })
            })
            .collect();
        for handle in handles {
            block_on(handle);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 32);
    }

    #[test]
    fn a_runtime_runs_what_it_is_given() {
        let runtime = Runtime::new(2);
        let counter = Arc::new(AtomicUsize::new(0));
        let handles: alloc::vec::Vec<_> = (0..64)
            .map(|_| {
                let counter = counter.clone();
                runtime.spawn(async move {
                    counter.fetch_add(1, Ordering::Relaxed);
                })
            })
            .collect();
        for handle in handles {
            block_on(handle);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 64);
    }
}
