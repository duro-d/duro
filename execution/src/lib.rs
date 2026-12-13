//! Duro execution node. Storage is authoritative even on a cache hit.
mod cache;
mod execute;
mod load;
mod metrics;
mod registry;
mod service;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use duro_runtime::{HANDLER_TIMEOUT, MIB, Runtime};
use duro_scheduler::{Limits, Scheduler, Stats};
use duro_state_client::{Client, Error, Result, pb::*};
use tokio::sync::{Semaphore, watch};
use tonic::transport::Channel;

use cache::{Programs, States};
use load::Load;
use metrics::Metrics;
use registry::Registry;

#[derive(Clone, Debug)]
pub struct Config {
    pub queue: Limits,
    pub handler_timeout: Duration,
    pub rpc_timeout: Duration,
    pub code_bytes: usize,
    pub state_bytes: usize,
    pub assignment_bytes: usize,
    pub commit_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            queue: Limits::default(),
            handler_timeout: HANDLER_TIMEOUT,
            rpc_timeout: Duration::from_secs(5),
            code_bytes: 64 * MIB,
            state_bytes: 256 * MIB,
            assignment_bytes: 128 * MIB,
            commit_bytes: 64 * MIB,
        }
    }
}

struct Inner {
    id: String,
    config: Config,
    ready: watch::Sender<bool>,
    client: Client,
    runtime: Runtime,
    scheduler: Scheduler,
    registry: Mutex<Registry>,
    programs: Mutex<Programs>,
    states: Mutex<States>,
    load: Load,
    metrics: Metrics,
}

#[derive(Clone)]
pub struct Worker(Arc<Inner>);

impl Worker {
    /// Each construction is a new process incarnation. Never recover the old
    /// identity (or cached assignments) from a configuration file.
    pub fn new(state: Channel, config: Config) -> Result<Self> {
        if config.rpc_timeout.is_zero()
            || config.rpc_timeout > Duration::from_secs(60)
            || config.queue.total > 1000
            || config.queue.per_object > 100
            || config.queue.slots > 256
            || [config.assignment_bytes, config.commit_bytes]
                .into_iter()
                .any(|n| n == 0 || n > Semaphore::MAX_PERMITS)
        {
            return Err(Error::InvalidArgument);
        }
        Ok(Self(Arc::new(Inner {
            id: uuid::Uuid::new_v4().to_string(),
            ready: watch::channel(true).0,
            client: Client::new(state),
            runtime: Runtime::new(config.queue.slots, config.handler_timeout).map_err(js_error)?,
            scheduler: Scheduler::new(config.queue).map_err(queue_error)?,
            registry: Mutex::new(Registry::new(config.assignment_bytes, config.commit_bytes)),
            programs: Mutex::new(Programs::new(config.code_bytes)),
            states: Mutex::new(States::new(config.state_bytes)),
            load: Load::new(config.queue),
            metrics: Metrics::new(),
            config,
        })))
    }

    pub fn id(&self) -> &str {
        &self.0.id
    }

    pub fn stats(&self) -> Stats {
        self.0.scheduler.stats()
    }

    pub fn ready(&self) -> bool {
        *self.0.ready.borrow()
    }

    pub fn set_ready(&self, ready: bool) {
        self.0.ready.send_if_modified(|previous| {
            let changed = *previous != ready;
            *previous = ready;
            changed
        });
    }

    fn available(&self) -> Result<()> {
        self.ready().then_some(()).ok_or(Error::Unavailable)
    }

    fn worker_id(&self, id: &str) -> Result<()> {
        if id.is_empty() {
            Err(Error::InvalidArgument)
        } else if id != self.id() {
            Err(Error::StaleOwner)
        } else {
            Ok(())
        }
    }

    fn check_owner(&self, owner: &Owner) -> Result<()> {
        if owner.object_id.is_empty() || owner.epoch == 0 {
            return Err(Error::InvalidArgument);
        }
        if owner.object_id.len() > duro_state_client::MAX_JSON {
            return Err(Error::LimitExceeded);
        }
        self.worker_id(&owner.worker_id)
    }

    /// The registry and scheduler are never held across I/O or V8. The only
    /// nested lock order is registry -> scheduler, also used by drain.
    async fn scheduled<T, F>(
        &self,
        owner: Owner,
        activation: bool,
        end: Instant,
        job: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        self.check_owner(&owner)?;
        self.available()?;
        let ticket = {
            let registry = self.0.registry.lock().unwrap();
            registry.check(&owner, activation)?;
            self.0
                .scheduler
                .admit(&owner.object_id, end)
                .map_err(queue_error)?
        };
        let node = self.clone();
        let admitted = ticket.admitted();
        ticket
            .run(async move {
                node.0.metrics.queued(admitted);
                node.available()?;
                node.0.registry.lock().unwrap().start(&owner, activation)?;
                node.0.load.start(&owner, !activation, node.stats().waiting);
                let _running = Running { node, owner };
                job.await
            })
            .await
            .map_err(queue_error)?
    }

    // Only idle ambiguous attempts may be resolved in the background. Never
    // race a healthy in-flight commit just because a client disconnected.
    async fn maintain(&self) {
        self.0.load.sample(self.stats().waiting);
        let work = self.0.registry.lock().unwrap().maintain(Instant::now());
        let end = Instant::now() + Duration::from_secs(1);
        let mut resolvers = tokio::task::JoinSet::new();
        for pending in work {
            let node = self.clone();
            resolvers.spawn(async move { node.resolve(pending, end).await });
        }
        while let Some(task) = resolvers.join_next().await {
            if let Err(error) = task {
                tracing::error!(operation = "resolve", %error);
            }
        }
    }
}

struct Running {
    node: Worker,
    owner: Owner,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.node.0.load.finish(&self.owner);
        self.node.0.registry.lock().unwrap().finish(&self.owner);
    }
}

fn js_error(error: duro_runtime::Error) -> Error {
    use duro_runtime::Error as JS;
    match error {
        JS::InvalidPackage | JS::InvalidArgument => Error::InvalidArgument,
        JS::NotFound => Error::NotFound,
        JS::LimitExceeded => Error::LimitExceeded,
        JS::Overloaded => Error::Overloaded,
        JS::Deadline => Error::Unavailable,
        JS::Timeout => Error::ExecutionTimeout,
        JS::Internal => Error::InternalError,
    }
}

fn queue_error(error: duro_scheduler::Error) -> Error {
    use duro_scheduler::Error as Q;
    match error {
        Q::InvalidLimits => Error::InvalidArgument,
        Q::Deadline => Error::Unavailable,
        Q::Overloaded => Error::Overloaded,
        Q::Draining => Error::StaleOwner,
        Q::TaskFailed => Error::InternalError,
    }
}
