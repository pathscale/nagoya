# Pinned local worker tasks

Chuzz currently submits `run_worker` through `Runtime::spawn`. Its
`WorkerSignal::wait` then parks a work-stealing worker for the life of an
idle realm. Converting the body to async requires keeping the Ekojit
document on its creation thread across every suspension.

ps-st3's `submit_local` can promote, spill or redirect a job. Nagoya's
`Owner::dispatch_to` reserves a movable `Send` value for a synchronous
turn and gives its first enqueue a locality preference. `Pool::run`
owns the entire work-stealing loop, and `Host::park` is reached only
when that loop runs out of work. A local driver installed in that hook
could starve. The reactor's `TaskSet` is owner-local but retains one
slot for every push over its lifetime.

`build_local` selects an owner-only driver for each of the runtime's
configured threads. Readiness, timers and mailboxes wake the selected
lane through the task's waker. Each lane reserves one slot per admitted
factory or live future and queues at most one ready entry per slot.
At shutdown the owner drains cancelled factories and futures. Cancellation
takes effect at poll boundaries.

## Chuzz cutover

1. Replace the dedicated `chuzz-worker` pool with
   `Runtime::builder().workers(WORKER_THREADS).stack_size(WORKER_STACK_BYTES).build_local(8)`.
   Keep the existing shared reactor and timers. Distribute starts across
   lanes and try each lane at most once on `Full`, using the returned
   factory. Reject a full runtime before inserting the worker into the
   page's registry. Store the accepted `LocalTask` beside its signal.
2. Make `run_worker` async and submit `move || run_worker(start)`. Keep
   the document, scope, guest handles and timer future in that task.
   Replace `WorkerSignal::wait` with a poll that under one mailbox lock
   registers the task waker and checks termination or takes one message.
   Bind `PageWake` to the same task waker. Poll the document for its
   microtask checkpoint, rearm `nagoya::sleep` for the next document
   deadline, and self-wake if more runnable work remains. Termination
   and page teardown cancel the retained handle. Use an owner-local drop
   guard to close the signal and release registrations on all exits.
3. Cap both message directions and account serialized bytes as well as
   message count. Keep pending messages in the bounded mailboxes through
   delivery instead of draining them into an extra queue. Surface
   overflow at the posting boundary and reserve a way to report worker
   exit independently of queued messages.
4. Await `NetProvider::fetch_async` under the existing timeout for the
   entry script. Replace blocking cache miss coalescing with an async
   wait and bounded cache admission. Module dependencies and synchronous
   `importScripts` also reach the blocking fetch path today. Resolve
   module sources asynchronously before evaluation. A cache-miss
   `importScripts` needs an engine continuation that suspends the guest
   and resumes the same intrinsic on its owner after readiness. Keep
   that path off the local runtime until it can suspend while preserving
   synchronous JavaScript behavior.
