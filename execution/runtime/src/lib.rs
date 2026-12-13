//! A single isolated JS invocation prepares data. Only the caller can commit it.
mod buffers;
mod engine;
mod storage;
mod watchdog;

use watchdog::Watchdog;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

pub use storage::{Changes, Snapshot};

pub const MIB: usize = 1 << 20;
pub const MAX_KEY: usize = 256;
pub const MAX_JSON: usize = 64 << 10;
pub const HANDLER_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidPackage,
    InvalidArgument,
    NotFound,
    LimitExceeded,
    Overloaded,
    Deadline,
    Timeout,
    Internal,
}

type Result<T> = std::result::Result<T, Error>;

pub struct Package {
    pub kind: String,
    pub version: String,
    pub digest: Vec<u8>,
    pub runtime: String,
    pub format: String,
    pub methods: Vec<String>,
    pub bundle: Vec<u8>,
}

/// Can only be constructed by loading and checking the actual ESM exports.
pub struct Program {
    source: String,
    methods: Vec<String>,
}

impl Program {
    pub fn resident_bytes(&self) -> usize {
        self.source.capacity()
            + self.methods.capacity() * size_of::<String>()
            + self.methods.iter().map(String::capacity).sum::<usize>()
    }
}

impl Package {
    fn check(self, end: Instant) -> Result<Program> {
        if self.bundle.len() > MIB {
            return Err(Error::LimitExceeded);
        }
        let hash = Sha256::digest(&self.bundle);
        if self.bundle.is_empty()
            || self.kind.is_empty()
            || self.version.is_empty()
            || self.runtime != "javascript-v8"
            || self.format != "esm"
            || hash.as_slice() != self.digest
        {
            return Err(Error::InvalidPackage);
        }
        // The gateway counts the hex representation of the digest (64 ASCII bytes).
        let manifest = serde_json::json!({
            "type": self.kind, "version": self.version, "runtime": self.runtime,
            "format": self.format, "sha256": "0".repeat(64), "methods": self.methods,
        });
        if manifest.to_string().len() + self.bundle.len() > MIB {
            return Err(Error::LimitExceeded);
        }
        let mut unique = HashSet::new();
        if self
            .methods
            .iter()
            .any(|m| m.is_empty() || !unique.insert(m))
        {
            return Err(Error::InvalidPackage);
        }
        let source = String::from_utf8(self.bundle).map_err(|_| Error::InvalidPackage)?;
        // A no-op module loader also blocks resolution at runtime. Reject even
        // unreachable dynamic imports at registration, without scanning strings.
        check_imports(source.as_bytes(), end)?;
        Ok(Program {
            source,
            methods: self.methods,
        })
    }
}

// Keep parser and tree traversal off the native recursion stack. V8 remains
// the authority on syntax. The syntax tree distinguishes import expressions
// from strings, comments and methods named "import".
fn check_imports(source: &[u8], end: Instant) -> Result<()> {
    use std::ops::ControlFlow;
    let mut parser = tree_sitter::Parser::new();
    parser
        .set_language(&tree_sitter_javascript::LANGUAGE.into())
        .map_err(|_| Error::Internal)?;
    let mut progress = |_: &tree_sitter::ParseState| {
        if Instant::now() >= end {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    };
    let tree = parser
        .parse_with_options(
            &mut |offset, _| source.get(offset..).unwrap_or_default(),
            None,
            Some(tree_sitter::ParseOptions::new().progress_callback(&mut progress)),
        )
        .ok_or(Error::Timeout)?;
    let mut cursor = tree.walk();
    loop {
        let node = cursor.node();
        if matches!(node.kind(), "import_statement" | "import")
            || (node.kind() == "export_statement" && node.child_by_field_name("source").is_some())
        {
            return Err(Error::InvalidPackage);
        }
        if cursor.goto_first_child() {
            continue;
        }
        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                return Ok(());
            }
        }
    }
}

/// None selects init. Its call site must first verify a create reservation.
pub struct Call {
    pub object_id: String,
    pub method: Option<String>,
    pub argument: String,
    pub state: Arc<Snapshot>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Prepared {
    Success { json: String, changes: Changes },
    Rejected(String),
}

/// Limits concurrent isolates even when clients disconnect during execution.
#[derive(Clone)]
pub struct Runtime {
    capacity: Arc<Semaphore>,
    watchdog: Arc<Watchdog>,
    budget: Duration,
}

impl Runtime {
    /// Initialize V8 on the common parent thread before accepting work.
    pub fn new(slots: usize, budget: Duration) -> Result<Self> {
        if slots == 0
            || slots > Semaphore::MAX_PERMITS
            || budget.is_zero()
            || budget > HANDLER_TIMEOUT
        {
            return Err(Error::InvalidArgument);
        }
        deno_core::JsRuntime::init_platform(None);
        Ok(Self {
            capacity: Arc::new(Semaphore::new(slots)),
            watchdog: Arc::new(Watchdog::new()?),
            budget,
        })
    }

    pub fn version() -> &'static str {
        deno_core::v8::V8::get_version()
    }

    pub async fn validate(&self, package: Package, deadline: Instant) -> Result<Arc<Program>> {
        self.isolate(deadline, move |end, watchdog| {
            let code = package.check(end)?;
            engine::run(&code, None, end, watchdog)?;
            Ok(Arc::new(code))
        })
        .await
    }

    pub async fn execute(
        &self,
        code: Arc<Program>,
        call: Call,
        deadline: Instant,
    ) -> Result<Prepared> {
        if call.object_id.is_empty() || call.method.as_ref().is_some_and(String::is_empty) {
            return Err(Error::InvalidArgument);
        }
        if call.argument.len() > MAX_JSON {
            return Err(Error::LimitExceeded);
        }
        if call
            .method
            .as_ref()
            .is_some_and(|m| !code.methods.contains(m))
        {
            return Err(Error::NotFound);
        }
        self.isolate(deadline, move |end, watchdog| {
            serde_json::from_str::<&RawValue>(&call.argument)
                .map_err(|_| Error::InvalidArgument)?;
            engine::run(&code, Some(call), end, watchdog)?.ok_or(Error::Internal)
        })
        .await
    }

    async fn isolate<T: Send + 'static>(
        &self,
        deadline: Instant,
        work: impl FnOnce(Instant, &Watchdog) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = self
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Overloaded)?;
        let budget = self.budget;
        let watchdog = self.watchdog.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = permit;
            let start = Instant::now();
            if start >= deadline {
                return Err(Error::Deadline);
            }
            let end = deadline.min(start + budget);
            let result = work(end, &watchdog);
            // The watchdog could run late. A result returned after the time
            // boundary must never be handed to the storage client.
            if Instant::now() >= end || matches!(result, Err(Error::Timeout)) {
                return Err(if end == deadline {
                    Error::Deadline
                } else {
                    Error::Timeout
                });
            }
            result
        })
        .await
        .map_err(|_| Error::Internal)?
    }
}
