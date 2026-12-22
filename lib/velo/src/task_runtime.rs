// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Where velo runs its own tasks: on the application's tokio runtime, or on a
//! runtime that velo builds and shuts down. See [`TaskRuntime`].

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::{Handle, Runtime};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};

use crate::transports::VeloBackend;

/// Where velo runs its own tasks: the transports, the inbound loop, the
/// messenger mux and the mux's batch lanes, the streams' heartbeats,
/// watchdogs and deadline sweeps, the messages of remote events, and velo's
/// own handlers (stream attach and control, rendezvous, events, first
/// contact). The application's handlers always run on the application's
/// runtime, the one that calls [`VeloBuilder::build`].
///
/// Set it with [`VeloBuilder::task_runtime`]. The default is
/// [`TaskRuntime::Dedicated`] with one thread. [`TaskRuntime::Application`]
/// is the opt-out.
///
/// # Why a dedicated runtime
///
/// On the application's runtime, an application task that wakes a velo task
/// and then holds its worker thread (a blocking call, a long encode) stalls
/// that velo task until the hold ends. tokio puts the woken task in the
/// worker's LIFO slot, and no other worker steals from it. A stream `send`, a
/// unary call, a handler's response and a consumer's read are all exposed.
/// On a dedicated runtime each of those wakes crosses to a thread the
/// application cannot hold, so none of them can stall. The book's "Known
/// limitations" appendix describes the stall and the other workaround
/// (`block_in_place` or `spawn_blocking`).
///
/// The heartbeats and the watchdog matter most: on a held runtime, a
/// producer whose every worker is held for a few heartbeat intervals sends
/// no heartbeat, and the consumer's watchdog ends the stream as if the
/// producer had died.
///
/// # What stays on the application's runtime
///
/// Work that serves one of the application's own calls: a first send to a
/// peer that velo must look up or ask for its handlers, a handler's reply
/// that has to look its caller up, a stream send or finalize that finds its
/// channel full, the RDMA transfer of a `get`, a merge of events, and the
/// messenger work queue, and the release of a lease after a `get_pinned` that
/// failed. A held worker can delay these.
///
/// velo goes on reading while the application's workers are held. Each message
/// it reads for one of the application's handlers becomes a task that waits for
/// a worker and keeps the message's payload, and nothing bounds how many wait.
/// On the application's runtime a hold of every worker stops the reads too, so
/// the transport's flow control stops the peer. ZMQ and UCX are the exception:
/// they read on threads of their own, whichever runtime velo is on.
///
/// So does work that must go on after
/// [`Velo::shutdown`](crate::Velo::shutdown) has stopped velo's runtime: the
/// rendezvous store's time-to-live sweep and the RDMA lease reaper.
///
/// # Application code on velo's runtime
///
/// Some application code can run on velo's runtime, so it must not block:
///
/// - a [`PeerDiscovery`](crate::discovery::PeerDiscovery) whose lookup one of
///   velo's own handlers needs;
/// - a transport from another crate;
/// - the error handler and the admission hooks of a send that the application
///   makes on a transport itself
///   ([`TransportErrorHandler`](velo_ext::TransportErrorHandler),
///   [`SendAdmission::on_resolved`](velo_ext::SendAdmission::on_resolved));
/// - the drop of a payload's owner (`Bytes::from_owner`). It must not call
///   velo either, because it can run under one of velo's locks.
///
/// # NATS
///
/// A transport built on a client the application connected keeps that
/// client's I/O where the application connected it: the NATS transport takes
/// an `async_nats::Client`, so its reads and writes still need the runtime
/// that called `connect`. velo does not connect the client itself, because
/// the same client usually serves NATS discovery and queues too. To keep
/// NATS clear of the application, connect the client on a small runtime of
/// its own and keep that runtime for as long as the client.
///
/// # Tests that pause the clock
///
/// A paused tokio clock (`start_paused`, `tokio::time::pause`) stops only the
/// runtime it is on. A test that pauses time while velo runs a timer needs
/// velo's tasks on the test's own runtime, [`TaskRuntime::Application`].
///
/// # What it costs
///
/// Each wake between the application and velo becomes a wake across threads. A
/// unary call crosses four times: to the caller's writer, to the handler, to the
/// handler's writer, and back to the caller.
///
/// Measured in November 2026 on one exclusive 72-core aarch64 node (tokio
/// 1.54), over loopback TCP with the mux, one dedicated thread against the
/// application's runtime, before the heartbeats, the sweeps and velo's own
/// handlers moved to it:
///
/// - A single caller making one unary call at a time took about 3.5 times as
///   long per call and about 4 times the CPU, because the call no longer runs
///   on one worker without a thread park.
/// - A paced serving shape (2 hosts, 8 engines, records about every 2 ms) used
///   about 29% more CPU per token for the same work.
/// - Under concurrency it did better: 40% more records per second at 64
///   closed-loop streams, 1.2 to 1.6 times the calls at 64 unary callers, and
///   a flat p99 when the application's runtime was saturated.
/// - In dynamo's frontend load test on the same node (dynamo's frontend and
///   mock engines, its response plane over velo, aiperf at concurrency 1 to
///   256), the frontend used 6% to 25% less CPU per output token.
///
/// An application whose latency rests on single unary calls made one at a
/// time should measure both and may opt out with
/// [`TaskRuntime::Application`].
///
/// # Threads
///
/// [`TaskRuntime::Dedicated`] takes 1 or 2 threads. [`VeloBuilder::build`]
/// refuses any other count. More threads helped only while there were more
/// busy peer lanes than threads: with one busy peer, 1 thread beat 2 and 4 in
/// throughput and p99. With four busy peers, 2 threads did best and 4 were no
/// better on streams. CPU per record rose with each thread added.
///
/// All of an instance's connections share these threads, for their reads and
/// writes and for QUIC's encryption. On the application's runtime they can use
/// all its workers. An instance with several busy connections at once should
/// measure both.
///
/// If the operating system refuses to start a thread, `build` panics, because
/// tokio does.
///
/// # Lifetime
///
/// Each [`Velo`](crate::Velo) built with `Dedicated` owns one runtime.
/// [`Velo::shutdown`](crate::Velo::shutdown) stops it after the transports
/// have closed, and returns once its threads have exited. If the instance is
/// dropped without `shutdown`, the last drop tears the transports down and
/// stops the runtime on a background thread, without blocking the caller, so
/// a drop inside an async task is safe. A [`Messenger`](crate::Messenger)
/// taken from the instance stops working when the runtime stops: the last
/// drop waits for the `Messenger` to drop for at most a second, then tears
/// the transports down anyway.
///
/// If a build with `Dedicated` is dropped before it ends, the transports that
/// had started get 5 seconds to close before the runtime stops.
///
/// [`VeloBuilder::build`]: crate::VeloBuilder::build
/// [`VeloBuilder::task_runtime`]: crate::VeloBuilder::task_runtime
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TaskRuntime {
    /// Run velo's tasks on the runtime that calls
    /// [`VeloBuilder::build`](crate::VeloBuilder::build). The opt-out: it
    /// keeps a unary call on one worker, so a single caller's calls are faster
    /// and cheaper.
    ///
    /// Application code must not hold a worker thread right after it calls
    /// velo. See the type's documentation.
    ///
    /// Call [`Velo::shutdown`](crate::Velo::shutdown) before this runtime
    /// stops. If the runtime stops first, two kinds of wait end with an error:
    /// for a remote event, and of a transport's send for room in its queue
    /// ([`SendAdmission`](velo_ext::SendAdmission)). Any other call, in progress
    /// or made later, may wait for ever, and so may the drain of a later
    /// `shutdown` with `ShutdownPolicy::WaitForever`.
    Application,
    /// Run velo's tasks on a multi-thread runtime that velo builds and shuts
    /// down, with `threads` worker threads named `velo-rt`. `threads` must be
    /// 1 or 2. [`TaskRuntime::dedicated`] gives 1, and so does the default.
    Dedicated {
        /// Worker threads: 1 or 2.
        threads: usize,
    },
}

impl TaskRuntime {
    /// The most threads [`TaskRuntime::Dedicated`] takes.
    pub const MAX_DEDICATED_THREADS: usize = 2;

    /// A dedicated runtime with one thread.
    pub const fn dedicated() -> Self {
        Self::Dedicated { threads: 1 }
    }

    /// Refuses a thread count `Dedicated` does not take.
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        if let Self::Dedicated { threads } = *self {
            anyhow::ensure!(
                (1..=Self::MAX_DEDICATED_THREADS).contains(&threads),
                "TaskRuntime::Dedicated takes 1 to {} threads, not {threads}: \
                 threads past the number of busy peer lanes did not help",
                Self::MAX_DEDICATED_THREADS
            );
        }
        Ok(())
    }
}

/// [`TaskRuntime::Dedicated`] with one thread.
impl Default for TaskRuntime {
    fn default() -> Self {
        Self::dedicated()
    }
}

/// The name of each thread of a dedicated runtime.
pub(crate) const THREAD_NAME: &str = "velo-rt";

/// How long a stop waits for the runtime's threads. A task that blocks a
/// runtime thread past this keeps that thread, and the stop does not wait for it.
const STOP_GRACE: Duration = Duration::from_secs(2);

/// How long the stop after a failed build waits for the runtime to have no
/// task left. Nothing else bounds a task that a transport left behind.
const IDLE_WAIT: Duration = Duration::from_secs(5);

/// A runtime velo built for its own tasks. Owned by `VeloInner`, so by every
/// clone of one `Velo`.
pub(crate) struct VeloRuntime {
    state: parking_lot::Mutex<State>,
    handle: Handle,
}

enum State {
    Running(RuntimeSlot),
    /// A stop has taken the runtime. Every later [`VeloRuntime::stop`] waits
    /// on this, so none returns before the threads have exited, even when
    /// the caller that started the stop was cancelled.
    Stopping(Shared<BoxFuture<'static, ()>>),
    /// Stopped from a drop. No caller waits.
    Stopped,
}

/// Owns the runtime until a stop takes it. Dropped with the runtime still in
/// it, it shuts the runtime down without waiting: `Runtime`'s own drop
/// panics inside an async context.
struct RuntimeSlot(Option<Runtime>);

impl Drop for RuntimeSlot {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl VeloRuntime {
    /// Builds the runtime and returns it with its handle.
    pub(crate) fn build(threads: usize) -> std::io::Result<(Self, Handle)> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name(THREAD_NAME)
            .enable_all()
            .build()?;
        let handle = runtime.handle().clone();
        Ok((
            Self {
                state: parking_lot::Mutex::new(State::Running(RuntimeSlot(Some(runtime)))),
                handle: handle.clone(),
            },
            handle,
        ))
    }

    /// Stops the runtime and waits until its threads have exited, or for
    /// [`STOP_GRACE`]. Call it only after every velo task that must finish has
    /// finished: the runtime drops the tasks it still has.
    pub(crate) async fn stop(&self) {
        let stopping = {
            let mut state = self.state.lock();
            match std::mem::replace(&mut *state, State::Stopped) {
                State::Running(runtime) => {
                    let (done, stopped) = tokio::sync::oneshot::channel();
                    stop_on_thread(runtime, None, Some(done));
                    // An error means the stop thread could not start; the
                    // slot then shut the runtime down without waiting.
                    let stopping = async move {
                        let _ = stopped.await;
                    }
                    .boxed()
                    .shared();
                    *state = State::Stopping(stopping.clone());
                    stopping
                }
                State::Stopping(stopping) => {
                    *state = State::Stopping(stopping.clone());
                    stopping
                }
                State::Stopped => return,
            }
        };
        stopping.await;
    }

    /// Stops the runtime from a drop: on a background thread, runs `teardown`
    /// on the runtime, then stops it. Never blocks the caller.
    ///
    /// The teardown runs the transports' shutdown hooks with the runtime's
    /// handle entered, and their close may need its tasks, so the runtime must
    /// outlive it. A runtime shut down first would leave a hook with dead
    /// timer and I/O drivers.
    ///
    /// The stop waits for `teardown` for as long as it takes, as
    /// [`Velo::shutdown`](crate::Velo::shutdown) waits for the same close. Each
    /// transport bounds its own ([`Transport::closed`](velo_ext::Transport::closed)),
    /// and an application can set that bound.
    pub(crate) fn stop_detached(&mut self, teardown: BoxFuture<'static, ()>) {
        if let State::Running(runtime) = std::mem::replace(self.state.get_mut(), State::Stopped) {
            stop_on_thread(runtime, Some(teardown), None);
        }
    }
}

/// The runtime of a [`VeloBuilder::build`](crate::VeloBuilder::build) in
/// progress. A build that fails after the transports started drops this, and
/// it stops the runtime as the last drop of a `Velo` does: after the
/// transports' teardown and close. Dropping the runtime alone would drop the
/// tasks that hold the `Messenger` first, and the `Messenger`'s own drop would
/// then run the shutdown hooks against a stopped runtime.
pub(crate) struct BuildingRuntime {
    runtime: Option<VeloRuntime>,
    /// Set once the transports have started.
    backend: Option<Arc<VeloBackend>>,
}

impl BuildingRuntime {
    pub(crate) fn new(runtime: Option<VeloRuntime>) -> Self {
        Self {
            runtime,
            backend: None,
        }
    }

    /// The transports on `backend` have started on this runtime.
    pub(crate) fn started(&mut self, backend: &Arc<VeloBackend>) {
        self.backend = Some(Arc::clone(backend));
    }

    /// The build succeeded: the instance owns the runtime from here.
    pub(crate) fn finish(mut self) -> Option<VeloRuntime> {
        self.backend = None;
        self.runtime.take()
    }
}

impl Drop for BuildingRuntime {
    fn drop(&mut self) {
        let Some(runtime) = self.runtime.as_mut() else {
            return;
        };
        let teardown: BoxFuture<'static, ()> = match self.backend.take() {
            Some(backend) => Box::pin(async move { backend.teardown_and_close().await }),
            // The start failed or was abandoned. The transports that started
            // have run their shutdown hooks, and may still be closing on tasks
            // of their own (an abandoned start spawns its close there). Stop
            // once the runtime is idle.
            None => {
                let idle = idle(runtime.handle.clone());
                // Built inside the future: its timer needs the context.
                Box::pin(async move {
                    let _ = tokio::time::timeout(IDLE_WAIT, idle).await;
                })
            }
        };
        runtime.stop_detached(teardown);
    }
}

/// Resolves once `handle`'s runtime has no task alive. Polled by the thread
/// that stops it, from `block_on`, which is not a task.
async fn idle(handle: Handle) {
    while handle.metrics().num_alive_tasks() > 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn stop_on_thread(
    mut slot: RuntimeSlot,
    teardown: Option<BoxFuture<'static, ()>>,
    done: Option<tokio::sync::oneshot::Sender<()>>,
) {
    let stop = move || {
        if let Some(runtime) = slot.0.take() {
            if let Some(teardown) = teardown {
                // A thread outside any runtime may block on this one.
                runtime.block_on(teardown);
            }
            runtime.shutdown_timeout(STOP_GRACE);
        }
        if let Some(done) = done {
            let _ = done.send(());
        }
    };
    // On a spawn error the closure drops here, and the slot it owns shuts the
    // runtime down without waiting.
    if let Err(error) = std::thread::Builder::new()
        .name(format!("{THREAD_NAME}-stop"))
        .spawn(stop)
    {
        tracing::error!(%error, "could not start a thread to stop velo's runtime");
    }
}

/// Polls `future` with `handle` entered, so what it creates belongs to that
/// runtime: tasks it spawns with `tokio::spawn`, sockets (tokio binds a socket
/// to the I/O driver of the context it is created in), and timers.
///
/// A transport's `start` runs inside this. Its listener and the clients it
/// connects (NATS, QUIC's endpoint) then live on velo's runtime, even when a
/// library spawns or registers through the current context instead of the
/// handle `start` is given.
pub(crate) async fn entered<F: Future>(handle: &Handle, future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        let _entered = handle.enter();
        future.as_mut().poll(cx)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedicated_takes_one_or_two_threads() {
        assert!(TaskRuntime::Application.validate().is_ok());
        assert!(TaskRuntime::dedicated().validate().is_ok());
        assert!(TaskRuntime::Dedicated { threads: 2 }.validate().is_ok());
        for threads in [0, 3, 64] {
            let error = TaskRuntime::Dedicated { threads }
                .validate()
                .expect_err("refused");
            assert!(error.to_string().contains("1 to 2 threads"), "{error}");
        }
    }

    #[test]
    fn the_default_is_one_dedicated_thread() {
        assert_eq!(
            TaskRuntime::default(),
            TaskRuntime::Dedicated { threads: 1 }
        );
    }

    /// The thread each of velo's own handler kinds runs on: one spawned per
    /// message, and one on ordered lanes. Registered the two ways velo
    /// registers its own handlers.
    async fn system_handler_threads(runtime: TaskRuntime) -> Vec<Option<String>> {
        use crate::Handler;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let transport = crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap();
        let velo = crate::Velo::builder()
            .add_transport(std::sync::Arc::new(transport))
            .task_runtime(runtime)
            .build()
            .await
            .unwrap();
        let (tx, rx) = flume::unbounded();
        let probe = |name: &'static str, ordered: bool| {
            let tx = tx.clone();
            let builder = Handler::am_handler(name, move |_ctx| {
                let _ = tx.send(std::thread::current().name().map(str::to_owned));
                Ok(())
            });
            if ordered {
                builder.ordered().build()
            } else {
                builder.build()
            }
        };
        let messenger = velo.messenger();
        messenger
            .register_drain_exempt_handler(probe("_probe_spawned", false))
            .unwrap();
        messenger
            .register_system_handler(probe("_probe_ordered", true))
            .unwrap();
        velo.register_peer(velo.peer_info()).unwrap();
        let mut threads = Vec::new();
        for name in ["_probe_spawned", "_probe_ordered"] {
            // The unchecked form velo's own senders use for `_` names.
            messenger
                .am_send_streaming(name)
                .unwrap()
                .instance(velo.instance_id())
                .send()
                .await
                .unwrap();
            threads.push(
                tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
                    .await
                    .expect("the handler never ran")
                    .unwrap(),
            );
        }
        velo.shutdown(crate::ShutdownPolicy::WaitForever).await;
        threads
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn velos_own_handlers_run_on_the_task_runtime() {
        for thread in system_handler_threads(TaskRuntime::default()).await {
            assert_eq!(thread.as_deref(), Some(THREAD_NAME));
        }
    }

    /// The opt-out keeps them where they ran before: on the runtime that
    /// built the instance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn under_application_velos_own_handlers_stay_on_its_runtime() {
        let worker = tokio::spawn(async { std::thread::current().name().map(str::to_owned) })
            .await
            .unwrap();
        for thread in system_handler_threads(TaskRuntime::Application).await {
            assert_eq!(thread, worker, "not on the test's runtime");
        }
    }

    /// A slot dropped inside an async task must not panic: `Runtime`'s own
    /// drop does there.
    #[tokio::test]
    async fn a_runtime_slot_dropped_in_an_async_task_does_not_panic() {
        let (runtime, _handle) = VeloRuntime::build(1).expect("runtime");
        drop(runtime);
    }

    #[tokio::test]
    async fn entered_spawns_on_the_entered_runtime() {
        let (runtime, handle) = VeloRuntime::build(1).expect("runtime");
        let name = entered(&handle, async {
            tokio::spawn(async { std::thread::current().name().map(str::to_owned) })
                .await
                .expect("join")
        })
        .await;
        assert_eq!(name.as_deref(), Some(THREAD_NAME));
        runtime.stop().await;
    }

    /// A `shutdown` cancelled after it has taken the runtime must not let the
    /// next `shutdown` return before the runtime's threads have exited: the
    /// stop in flight is shared, not lost with the cancelled caller.
    #[tokio::test]
    async fn a_cancelled_shutdown_still_makes_the_next_caller_wait() {
        struct HoldDrop {
            entered: Option<tokio::sync::oneshot::Sender<()>>,
            release: flume::Receiver<()>,
        }

        impl Drop for HoldDrop {
            fn drop(&mut self) {
                let _ = self.entered.take().unwrap().send(());
                let _ = self.release.recv_timeout(Duration::from_secs(5));
            }
        }

        let velo = crate::Velo::builder()
            .task_runtime(TaskRuntime::dedicated())
            .build()
            .await
            .unwrap();
        let handle = velo.inner.task_runtime.as_ref().unwrap().handle.clone();
        let (entered, dropping) = tokio::sync::oneshot::channel();
        let (release, held) = flume::bounded(1);
        let (ready, running) = tokio::sync::oneshot::channel();
        let task = handle.spawn(async move {
            let _guard = HoldDrop {
                entered: Some(entered),
                release: held,
            };
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        running.await.unwrap();
        let first = tokio::spawn({
            let velo = velo.clone();
            async move { velo.shutdown(crate::ShutdownPolicy::WaitForever).await }
        });
        tokio::time::timeout(Duration::from_secs(5), dropping)
            .await
            .expect("runtime shutdown never dropped its task")
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());

        // The worker cannot exit until this test releases its destructor.
        let mut second = Box::pin(velo.shutdown(crate::ShutdownPolicy::WaitForever));
        let returned_early = futures::poll!(tokio::task::unconstrained(second.as_mut())).is_ready();
        release.send(()).unwrap();
        if !returned_early {
            second.await;
        }
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            !returned_early,
            "the second stop returned while the first stop still held a runtime worker"
        );
    }

    /// A transport bounds its own close, and an application can set that bound
    /// above [`IDLE_WAIT`]. A stop from a drop must not cut such a close short.
    #[test]
    fn a_stop_from_a_drop_waits_for_a_long_close() {
        let (mut runtime, handle) = VeloRuntime::build(1).unwrap();
        let (closed_tx, closed) = std::sync::mpsc::channel();
        runtime.stop_detached(Box::pin(async move {
            // On the runtime, as a transport's close is.
            let close = handle.spawn(async move {
                tokio::time::sleep(IDLE_WAIT + Duration::from_millis(500)).await;
                let _ = closed_tx.send(());
            });
            let _ = close.await;
        }));
        closed
            .recv_timeout(IDLE_WAIT * 4)
            .expect("the stop cut the close short");
    }

    /// Nothing bounds a task that a transport left behind on the runtime, so
    /// the wait for an idle runtime has a bound of its own.
    #[test]
    fn a_failed_build_does_not_wait_for_ever_for_an_idle_runtime() {
        let (runtime, handle) = VeloRuntime::build(1).unwrap();
        let (held, task_dropped) = std::sync::mpsc::channel::<()>();
        handle.spawn(async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
        drop(BuildingRuntime::new(Some(runtime)));
        assert_eq!(
            task_dropped.recv_timeout(IDLE_WAIT * 4),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            "the runtime never stopped"
        );
    }
}
