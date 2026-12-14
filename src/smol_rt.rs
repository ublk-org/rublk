//! smol-based implementation of libublk's executor contract.
//!
//! The drive loop is the tuning surface this file exists for: drain every
//! runnable task, poll the root future only when its waker fired, then
//! park in the ublk reactor. Plain parking batches completions hard
//! (measured ~0.92 io_uring_enter per IO vs Tokio's ~1.15): best CPU/IO,
//! ~10us extra latency in configs with CPU headroom. Adjust here, not in
//! targets.
//!
//! `run_io_tasks` is the trait's provided implementation on purpose. It
//! owns the failure handling a queue thread needs -- a `UblkQueue::new`
//! error or an io task dying before its buffer is registered must fail
//! the device's buffer-registration handshake, or `run_target()` and the
//! daemonizing `rublk add` hang forever -- through libublk hooks that are
//! crate-private, so a custom override cannot reproduce it. The one cost
//! an override used to avoid, polling the root future on every park wake,
//! is gone anyway: `block_on` gives the root a real waker and polls it
//! only when something woke it.
//!
//! Limitation (inherited design constraint): when the root future is
//! pending, no task is runnable and NO ring op is in flight, the loop
//! busy-spins (wait_and_reap_events returns immediately with no ring to
//! wait on). Every rublk target keeps ring ops in flight while idle, so
//! this does not occur in practice.

use libublk::{TaskHandle, UblkError, UblkExecutor, UblkSpawner, UblkTask};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

pub(crate) struct SmolRuntime {
    exe: smol::LocalExecutor<'static>,
}

/// Waker of the root future driven by [`SmolRuntime::block_on`]: it only
/// records the wake, and the drive loop polls the root when the flag is
/// set. A task that completes (or anything else the root awaits) wakes
/// it; a park wake that only made io tasks runnable does not, so the root
/// is not re-polled for every CQE batch.
struct RootWaker(AtomicBool);

impl Wake for RootWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// smol's Task cancels on drop; the contract wants detach-on-drop and
/// explicit cancel, so wrap it.
struct SmolTask(Option<smol::Task<()>>);

impl Future for SmolTask {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match self.0.as_mut() {
            Some(t) => {
                let r = Pin::new(t).poll(cx);
                if r.is_ready() {
                    self.0 = None;
                }
                r
            }
            None => Poll::Ready(()),
        }
    }
}

impl UblkTask for SmolTask {
    fn cancel(mut self: Box<Self>) {
        // Dropping a smol Task cancels it.
        drop(self.0.take());
    }
}

impl Drop for SmolTask {
    fn drop(&mut self) {
        if let Some(t) = self.0.take() {
            t.detach();
        }
    }
}

impl UblkSpawner for SmolRuntime {
    fn spawn_boxed(&self, fut: Pin<Box<dyn Future<Output = ()>>>) -> TaskHandle {
        TaskHandle::new(Box::new(SmolTask(Some(self.exe.spawn(fut)))))
    }
}

impl UblkExecutor for SmolRuntime {
    fn new() -> Result<Self, UblkError> {
        Ok(SmolRuntime {
            exe: smol::LocalExecutor::new(),
        })
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        libublk::with_ambient_spawner(self, || {
            let mut fut = std::pin::pin!(future);
            // Starts set so the root is polled once before anything can
            // wake it.
            let root = Arc::new(RootWaker(AtomicBool::new(true)));
            let waker = Waker::from(root.clone());
            let mut cx = Context::from_waker(&waker);
            loop {
                while self.exe.try_tick() {}
                if root.0.swap(false, Ordering::AcqRel) {
                    if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
                        return v;
                    }
                    // The poll may have spawned or woken tasks.
                    continue;
                }
                // Idle: park in io_uring_enter until a CQE (or the
                // reactor's safety timeout) wakes something. A loop that
                // simply re-enters is naturally live per the reactor docs.
                let outcome = libublk::reactor::wait_and_reap_events();
                // No op on a dead ring completes any more, so nothing
                // would wake the root: poll it, so that it can see
                // `reactor::ring_error()` and end.
                if matches!(outcome, libublk::reactor::ParkOutcome::RingFailed) {
                    root.0.store(true, Ordering::Release);
                }
            }
        })
    }
}

// Inherent delegate to the trait item above, so call sites that use
// `crate::Rt::run_io_tasks(...)` without importing `UblkExecutor` resolve
// the same way whether `Rt` is `SmolRuntime` or `libublk::UblkRuntime`
// (which exposes it as an inherent method).
impl SmolRuntime {
    pub(crate) fn run_io_tasks<F, Fut>(
        dev: &std::sync::Arc<libublk::io::UblkDev>,
        qid: u16,
        io_task: F,
    ) -> Result<(), UblkError>
    where
        F: Fn(std::rc::Rc<libublk::io::UblkQueue>, u16) -> Fut + 'static,
        Fut: std::future::Future<Output = Result<(), UblkError>> + 'static,
    {
        <Self as UblkExecutor>::run_io_tasks(dev, qid, io_task)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libublk::spawn_local;
    use std::cell::Cell;
    use std::rc::Rc;

    struct YieldNow(bool);
    impl Future for YieldNow {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    #[test]
    fn block_on_returns_value() {
        let rt = SmolRuntime::new().unwrap();
        assert_eq!(rt.block_on(async { 7 }), 7);
    }

    #[test]
    fn spawn_await_cancel_detach() {
        let rt = SmolRuntime::new().unwrap();
        let ran = Rc::new(Cell::new(0u32));
        let (r1, r2) = (ran.clone(), ran.clone());
        rt.block_on(async move {
            let h = spawn_local(async move {
                r1.set(r1.get() + 1);
            });
            h.await;
            drop(spawn_local(async move {
                r2.set(r2.get() + 1);
            }));
            let h = spawn_local(async {
                std::future::pending::<()>().await;
            });
            h.cancel();
            YieldNow(false).await;
            YieldNow(false).await;
        });
        assert_eq!(ran.get(), 2);
    }

    /// The root is polled only when its waker fired: a root that yields
    /// once is polled exactly twice, however many task ticks the spawned
    /// work takes in between.
    #[test]
    fn root_polled_only_when_woken() {
        let rt = SmolRuntime::new().unwrap();
        let polls = Rc::new(Cell::new(0u32));
        let p = polls.clone();
        rt.block_on(async move {
            let mut yielded = false;
            std::future::poll_fn(move |cx| {
                p.set(p.get() + 1);
                if yielded {
                    return Poll::Ready(());
                }
                yielded = true;
                // Several task ticks happen before this wake lands.
                let waker = cx.waker().clone();
                // Dropping the handle detaches the task.
                drop(spawn_local(async move {
                    YieldNow(false).await;
                    YieldNow(false).await;
                    YieldNow(false).await;
                    waker.wake();
                }));
                Poll::Pending
            })
            .await;
        });
        assert_eq!(polls.get(), 2);
    }
}
