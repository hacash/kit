# Runtime capabilities

A host constructs a [Runtime](src/lib.rs) from one implementation of
`Executor`, `Timer` and `Network`. Clones share that instance. Pass the handle
to the application or transport at startup. The mainnet [Tokio adapter](../../fullnode/runtime-tokio/src/lib.rs)
accepts a running handle or owns the supplied runtime. The [independent example](../adapters/runtime-async/src/lib.rs)
runs a single worker with async-executor, async-net and async-io.

Use `block_on` on the host thread to drive startup and shutdown. The driver
must keep its I/O and timer facilities active until all services have joined.
For an externally owned current-thread Tokio runtime, its owner must drive
the reactor with `tokio::runtime::Runtime::block_on`.

`spawn` and `spawn_blocking` return [join handles](src/task.rs). Awaiting
a handle reports the task's result, cancellation or panic. Dropping the
handle detaches the task. To stop an async task, call `abort` and await the
handle. A blocking operation that has started must finish cooperatively.

[Socket types](src/net.rs) expose futures I/O and address information.
[Semaphore permits](src/semaphore.rs) return their capacity on drop.

## Synchronization and cancellation

Channels and permits coordinate futures. They need no executor handle. The caller's driver schedules a task when its waker is notified.

- Use `async-channel` for queues and `futures::channel::oneshot` for a single reply. In the [transport](../transport/src/transport/flow_control.rs), reserve both frame and byte capacity before queuing payloads. Keep the credits with the payload until the consumer releases them. Control events have a separate connection limit.
- `Semaphore::acquire(n)` waits for the full request. Dropping a permit returns the capacity. `try_acquire(n)` never waits. Account for blocking work until it actually finishes, even if its async caller has timed out.
- `futures::select!` polls alternatives on the current task. Keep a pending timer or operation outside a repeated selection if it must survive other branches. Use `select_biased!` for explicit priorities such as shutdown before socket traffic.
- Dropping a pending operation and dropping a spawned task handle have different effects. A dropped join handle detaches the job. Abort and join outstanding child tasks during service shutdown. Use `Runtime::yield_now` in long loops of immediately ready operations.
