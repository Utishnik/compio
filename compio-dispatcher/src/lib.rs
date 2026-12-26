//! Multithreading dispatcher.

#![allow(unused_features)]
#![warn(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![doc(
    html_logo_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]
#![doc(
    html_favicon_url = "https://github.com/compio-rs/compio-logo/raw/refs/heads/master/generated/colored-bold.svg"
)]

mod error;
mod task;

use std::{
    collections::HashSet,
    io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    thread::{self, available_parallelism},
};

use compio_driver::{AsyncifyPool, Callback, Dispatchable, Oneshot, ProactorBuilder};
pub use compio_driver::{JoinError, SpawnHandle};
use compio_runtime::{ResumeUnwind, Runtime, SpawnMeta};
use crossfire::oneshot;
use kanal::unbounded;

pub use crate::error::DispatchError;
use crate::task::Spawning;

/// The error stored in [`DispatchError`] when a task could not be sent to the
/// dispatcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmptySendError;

/// Generates two versions of a function from a single definition: the named
/// one, annotated with `#[track_caller]`, and a sibling with the same
/// signature and body but without the attribute.
///
/// Attributes, including doc comments, are applied to both versions. The
/// signature and the body are written once, so the pair cannot drift apart.
///
/// ```ignore
/// track_caller_pair! {
///     /// Does something.
///     pub fn foo => foo_untracked
///     <T>(x: T) -> io::Result<()> {
///         // ...
///     }
/// }
/// ```
macro_rules! track_caller_pair {
    (
        $(#[$attr:meta])*
        $vis:vis fn $name:ident => $untracked:ident $($body:tt)*
    ) => {
        $(#[$attr])*
        #[track_caller]
        $vis fn $name $($body)*

        $(#[$attr])*
        #[doc = concat!(
            "Untracked counterpart of `",
            stringify!($name),
            "`: identical, but without `#[track_caller]`."
        )]
        // May be unused inside the crate; it exists so callers can opt out of
        // `#[track_caller]`.
        #[allow(dead_code)]
        $vis fn $untracked $($body)*
    };
}

/// A blocking closure sent to the writer-side blocking pool.
///
/// Results are delivered through the crossfire oneshot channel, keeping the
/// dispatcher's public handles consistent with the kanal-based task queue.
struct BlockingTask<F, R> {
    callback: oneshot::TxOneshot<R>,
    func: F,
}

impl<F, R> BlockingTask<F, R> {
    fn new(func: F) -> (Self, oneshot::RxOneshot<R>) {
        let (callback, rx) = oneshot::oneshot();
        (Self { callback, func }, rx)
    }
}

impl<F, R> Dispatchable for BlockingTask<F, R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    type Output = ();

    fn run(self) {
        let Self { callback, func } = self;
        let res = func();
        callback.send(res);
    }
}

/// The dispatcher. It manages the threads and dispatches the tasks.
#[derive(Debug)]
pub struct Dispatcher {
    sender: kanal::Sender<Spawning>,
    workers: Vec<SpawnHandle<()>>,
    pool: AsyncifyPool,
}

impl Dispatcher {
    track_caller_pair! {
        pub(crate) fn new_impl => new_impl_untracked
        (builder: DispatcherBuilder) -> io::Result<Self> {
            let DispatcherBuilder {
                nthreads,
                concurrent,
                stack_size,
                mut thread_affinity,
                mut names,
                mut proactor_builder,
            } = builder;
            proactor_builder.force_reuse_thread_pool();
            let pool = proactor_builder.create_or_get_thread_pool();
            let (sender, receiver) = unbounded::<Spawning>();
            // Captured out here, since `#[track_caller]` does not reach into the
            // closures the threads run, and every worker belongs to this call.
            let meta = SpawnMeta::capture().named("dispatcher::worker");

            let mut workers = Vec::with_capacity(nthreads);
            for index in 0..nthreads {
                let proactor_builder = proactor_builder.clone();
                let receiver = receiver.clone();

                let thread_builder = thread::Builder::new();
                let thread_builder = if let Some(s) = stack_size {
                    thread_builder.stack_size(s)
                } else {
                    thread_builder
                };
                let thread_builder = if let Some(f) = &mut names {
                    thread_builder.name(f(index))
                } else {
                    thread_builder
                };

                let cpus = if let Some(f) = &mut thread_affinity {
                    f(index)
                } else {
                    HashSet::new()
                };
                let (handle, callback) = Oneshot.prepare::<()>();
                let worker = move || {
                    Runtime::builder()
                        .with_proactor(proactor_builder)
                        .thread_affinity(cpus)
                        .build()
                        .expect("cannot create compio runtime")
                        .block_on_at(
                            async move {
                                while let Ok(spawning) = receiver.as_async().recv().await {
                                    let task = spawning.spawn();
                                    if concurrent {
                                        task.detach()
                                    } else {
                                        task.await.ok();
                                    }
                                }
                            },
                            meta,
                        );
                };
                thread_builder.spawn(move || {
                    let result = catch_unwind(AssertUnwindSafe(worker));
                    ignore_panic(|| callback(result));
                })?;
                workers.push(handle);
            }

            Ok(Self {
                sender,
                workers,
                pool,
            })
        }
    }

    track_caller_pair! {
        /// Create the dispatcher with default config.
        pub fn new => new_untracked
        () -> io::Result<Self> {
            Self::builder().build()
        }
    }

    track_caller_pair! {
        /// Dispatch a task to the threads and expose the raw send error.
        ///
        /// Equivalent to [`Dispatcher::dispatch`], but keeps the underlying
        /// [`kanal::SendError`] instead of discarding the task.
        #[allow(private_interfaces)]
        pub fn dispatch_res_task => dispatch_untracked_res_task
        <F, R>(&self, f: F) -> Result<oneshot::RxOneshot<R>, DispatchError<kanal::SendError<Spawning>>>
        where
            F: AsyncFnOnce() -> R + Send + 'static,
            R: Send + 'static,
        {
            let meta = SpawnMeta::capture().named("dispatch");
            Spawning::send_raw(&self.sender, f, meta).map_err(DispatchError)
        }
    }

    track_caller_pair! {
        /// Dispatch a task to the threads
        ///
        /// The provided `f` should be [`Send`] because it will be send to another
        /// thread before calling. The returned [`Future`] need not to be [`Send`]
        /// because it will be executed on only one thread.
        ///
        /// # Error
        ///
        /// If all threads have panicked, this method will return an error with the
        /// sent closure.
        pub fn dispatch => dispatch_untracked
        <F, R>(&self, f: F) -> Result<oneshot::RxOneshot<R>, DispatchError<EmptySendError>>
        where
            F: AsyncFnOnce() -> R + Send + 'static,
            R: Send + 'static,
        {
            let meta = SpawnMeta::capture().named("dispatch");
            Spawning::send(&self.sender, f, meta).map_err(|_| DispatchError(EmptySendError))
        }
    }

    /// Create a builder to build a dispatcher.
    pub fn builder() -> DispatcherBuilder {
        DispatcherBuilder::default()
    }

    /// Dispatch a blocking task to the threads.
    ///
    /// Blocking pool of the dispatcher will be obtained from the proactor
    /// builder. So any configuration of the proactor's blocking pool will be
    /// applied to the dispatcher.
    ///
    /// The returned result is kept for API compatibility: the blocking pool
    /// queues tasks without waiting, so sending never fails.
    pub fn dispatch_blocking<Fn, R>(
        &self,
        f: Fn,
    ) -> Result<oneshot::RxOneshot<R>, DispatchError<Fn>>
    where
        Fn: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, rx) = BlockingTask::new(f);
        let _ = self.pool.dispatch(task);
        Ok(rx)
    }

    /// Stop the dispatcher and wait for all worker runtimes to shut down.
    ///
    /// This does not wait for thread-local destructors, which may themselves
    /// need the calling runtime to make progress.
    ///
    /// # Panics
    ///
    /// If a worker runtime panicked, resume its panic after all runtimes have
    /// stopped. Task panics are reported through their handles.
    pub async fn join(self) -> io::Result<()> {
        drop(self.sender);
        let mut result = Ok(());
        for worker in self.workers {
            let Err(error) = worker.await else {
                continue;
            };
            if result.is_ok() {
                result = Err(error);
            } else {
                ignore_panic(|| drop(error));
            }
        }
        result
            .resume_unwind()
            .ok_or_else(|| io::Error::other("dispatcher stopped without a result"))
    }
}

/// A builder for [`Dispatcher`].
pub struct DispatcherBuilder {
    nthreads: usize,
    concurrent: bool,
    stack_size: Option<usize>,
    thread_affinity: Option<Box<dyn FnMut(usize) -> HashSet<usize>>>,
    names: Option<Box<dyn FnMut(usize) -> String>>,
    proactor_builder: ProactorBuilder,
}

impl DispatcherBuilder {
    track_caller_pair! {
        /// Build the [`Dispatcher`].
        pub fn build => build_untracked
        (self) -> io::Result<Dispatcher> {
            Dispatcher::new_impl(self)
        }
    }

    /// Create a builder with default settings.
    pub fn new() -> Self {
        Self {
            nthreads: available_parallelism().map(|n| n.get()).unwrap_or(1),
            concurrent: true,
            stack_size: None,
            thread_affinity: None,
            names: None,
            proactor_builder: ProactorBuilder::new(),
        }
    }

    /// If execute tasks concurrently. Default to be `true`.
    ///
    /// When set to `false`, tasks are executed sequentially without any
    /// concurrency within the thread.
    pub fn concurrent(mut self, concurrent: bool) -> Self {
        self.concurrent = concurrent;
        self
    }

    /// Set the number of worker threads of the dispatcher. The default value is
    /// the CPU number. If the CPU number could not be retrieved, the
    /// default value is 1.
    pub fn worker_threads(mut self, nthreads: NonZeroUsize) -> Self {
        self.nthreads = nthreads.get();
        self
    }

    /// Set the size of stack of the worker threads.
    pub fn stack_size(mut self, s: usize) -> Self {
        self.stack_size = Some(s);
        self
    }

    /// Set the thread affinity for the dispatcher.
    pub fn thread_affinity(mut self, f: impl FnMut(usize) -> HashSet<usize> + 'static) -> Self {
        self.thread_affinity = Some(Box::new(f));
        self
    }

    /// Provide a function to assign names to the worker threads.
    pub fn thread_names(mut self, f: impl (FnMut(usize) -> String) + 'static) -> Self {
        self.names = Some(Box::new(f) as _);
        self
    }

    /// Set the proactor builder for the inner runtimes.
    pub fn proactor_builder(mut self, builder: ProactorBuilder) -> Self {
        self.proactor_builder = builder;
        self
    }
}

impl Default for DispatcherBuilder {
    fn default() -> Self {
        Self::new()
    }
}

fn ignore_panic(f: impl FnOnce()) {
    if let Err(panic) = catch_unwind(AssertUnwindSafe(f)) {
        // Dropping a discarded result or panic payload can itself panic.
        std::mem::forget(panic);
    }
}
