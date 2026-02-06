//! Worker pool for parallel execution.
//!
//! Manages a pool of web workers and distributes tasks across them.
//! Supports both async (main thread) and sync (SyncExecutor) result handling.

#[cfg(feature = "sync-api")]
use crate::coordinator::register_task;
use crate::messages::{self, MainToWorker, WorkerToMain};
use crate::registry::{FnEntry, RegisteredFn, init_registry};
use crate::worker::{create_worker_url, resolve_url};
use futures::channel::oneshot;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use web_sys::Worker;

pub(crate) type ReadySender = Rc<RefCell<Option<oneshot::Sender<Result<(), String>>>>>;

thread_local! {
    static POOL: RefCell<Option<WorkerPool>> = const { RefCell::new(None) };
}

/// Get the number of logical CPUs via `navigator.hardwareConcurrency`.
fn get_hardware_concurrency() -> usize {
    let global = js_sys::global();

    // Try with Window (main thread)
    if let Ok(window) = global.clone().dyn_into::<web_sys::Window>() {
        return window.navigator().hardware_concurrency() as usize;
    }

    // Try with DedicatedWorkerGlobalScope (SyncExecutor)
    #[cfg(feature = "sync-api")]
    if let Ok(worker) = global.dyn_into::<web_sys::DedicatedWorkerGlobalScope>() {
        return worker.navigator().hardware_concurrency() as usize;
    }

    // Fallback
    4
}

/// Error type for pool operations
#[derive(Debug, Clone)]
// TODO: keep this?
pub struct PoolError(pub String);

impl std::fmt::Display for PoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for PoolError {}

/// Execution mode for the worker pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolMode {
    /// Async mode: workers are spawned directly from the main thread.
    /// Results are delivered via async/await.
    Async,
    /// Sync mode: spawns a SyncExecutor worker which manages compute workers.
    /// Enables blocking `collect_vec_sync()` calls.
    /// Requires a coordinator (service worker) to be registered.
    #[cfg(feature = "sync-api")]
    Sync,
}

/// How results are delivered to the caller
pub(crate) struct AsyncResultHandler {
    /// Results are delivered via oneshot channels
    waiters: HashMap<u64, oneshot::Sender<Result<Vec<u8>, String>>>,
}

impl AsyncResultHandler {
    fn new() -> Self {
        Self {
            waiters: HashMap::new(),
        }
    }

    /// Handle an incoming result from a worker
    fn handle_result(&mut self, chunk_id: u64, result: Result<Vec<u8>, String>) {
        if let Some(tx) = self.waiters.remove(&chunk_id) {
            let _ = tx.send(result);
        }
    }

    /// Register an async waiter for a chunk (only valid in Async mode)
    fn register_waiter(&mut self, chunk_id: u64, tx: oneshot::Sender<Result<Vec<u8>, String>>) {
        self.waiters.insert(chunk_id, tx);
    }
}

struct WorkerPool {
    workers: Vec<Worker>,
    result_handler: Option<AsyncResultHandler>,
    #[cfg(feature = "sync-api")]
    next_task_id: u64,
    next_chunk_id: u64,
    next_worker: usize,
}

impl WorkerPool {
    fn new(result_handler: Option<AsyncResultHandler>) -> Self {
        Self {
            workers: Vec::new(),
            result_handler,
            #[cfg(feature = "sync-api")]
            next_task_id: 0,
            next_chunk_id: 0,
            next_worker: 0,
        }
    }

    fn num_workers(&self) -> usize {
        self.workers.len()
    }

    #[cfg(feature = "sync-api")]
    fn next_task_id(&mut self) -> u64 {
        let id = self.next_task_id;
        self.next_task_id += 1;
        id
    }

    fn next_chunk_id(&mut self) -> u64 {
        let id = self.next_chunk_id;
        // TODO: handle overflows?
        self.next_chunk_id += 1;
        id
    }

    fn next_worker_idx(&mut self) -> usize {
        let num = self.num_workers();
        if num == 0 {
            return 0;
        }
        let idx = self.next_worker;
        self.next_worker = (idx + 1) % num;
        idx
    }
}

/// Initialize the parallel execution pool.
///
/// The compute workers are automatically embedded (no need to serve worker.js).
/// For sync mode, `coordinator.js` and `sync_executor.js` must be served alongside
/// the wasm-bindgen output (they are derived from `bindgen_url`'s directory).
///
/// # Arguments
/// * `mode` - `Async` for async/await results, `Sync` for blocking `collect_vec_sync()`.
/// * `num_workers` - Number of workers. If `None`, auto-detects via `hardwareConcurrency`.
/// * `wasm_url` - URL to the WASM module
/// * `bindgen_url` - URL to the wasm-bindgen JS glue
///
/// # Example
/// ```ignore
/// use wasm_par_mq::PoolMode;
///
/// // Async mode - no additional JS files needed
/// init_pool(PoolMode::Async, None, "/pkg/app_bg.wasm", "/pkg/app.js").await?;
///
/// // Sync mode - requires coordinator.js and sync_executor.js in /pkg/
/// init_pool(PoolMode::Sync, Some(4), "/pkg/app_bg.wasm", "/pkg/app.js").await?;
/// ```
// TODO: embed sync_executor
pub async fn init_pool(
    mode: PoolMode,
    num_workers: Option<usize>,
    wasm_url: &str,
    bindgen_url: &str,
) -> Result<(), PoolError> {
    // Resolve relative URLs to absolute - required because blob URL workers
    // cannot resolve relative imports
    let wasm_url = resolve_url(wasm_url);
    let bindgen_url = resolve_url(bindgen_url);
    match mode {
        PoolMode::Async => {
            // Create blob URL with embedded absolute URLs
            let worker_url = create_worker_url(&wasm_url, &bindgen_url);
            init_pool_with_handler(num_workers, &worker_url, Some(AsyncResultHandler::new())).await
        }
        #[cfg(feature = "sync-api")]
        PoolMode::Sync => init_pool_sync(num_workers, &wasm_url, &bindgen_url).await,
    }
}

/// Initialize the pool with a custom result handler.
///
/// Used internally by `init_pool` (async) and `SyncExecutor` (sync).
pub(crate) async fn init_pool_with_handler(
    num_workers: Option<usize>,
    worker_url: &str,
    result_handler: Option<AsyncResultHandler>,
) -> Result<(), PoolError> {
    init_registry();

    let num_workers = num_workers.unwrap_or_else(get_hardware_concurrency);

    POOL.with(|pool| {
        if pool.borrow().is_some() {
            return Err(PoolError("pool already initialized".to_string()));
        }
        *pool.borrow_mut() = Some(WorkerPool::new(result_handler));
        Ok(())
    })?;

    let workers_ready = Rc::new(RefCell::new(0usize));
    let (ready_tx, ready_rx) = oneshot::channel::<Result<(), String>>();
    let ready_tx = Rc::new(RefCell::new(Some(ready_tx)));

    for i in 0..num_workers {
        // worker_url is a blob URL with wasm/bindgen URLs already embedded
        let worker = Worker::new(worker_url)
            .map_err(|e| PoolError(format!("failed to create worker: {e:?}")))?;

        // Set up message handler
        let workers_ready = workers_ready.clone();
        let ready_tx_clone = ready_tx.clone();
        let onmessage = Closure::wrap(Box::new(move |event: web_sys::MessageEvent| {
            handle_worker_message(event, &workers_ready, &ready_tx_clone, num_workers);
        }) as Box<dyn FnMut(_)>);

        worker.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));
        onmessage.forget();

        // Set up error handler
        let onerror = Closure::wrap(Box::new(move |e: web_sys::ErrorEvent| {
            web_sys::console::error_1(
                &format!(
                    "Worker {} error: {} at {}:{}",
                    i,
                    e.message(),
                    e.filename(),
                    e.lineno()
                )
                .into(),
            );
        }) as Box<dyn FnMut(web_sys::ErrorEvent)>);

        worker.set_onerror(Some(onerror.as_ref().unchecked_ref()));
        onerror.forget();

        POOL.with(|pool| {
            if let Some(ref mut p) = *pool.borrow_mut() {
                p.workers.push(worker);
            }
        });
    }

    // Wait for all workers to be ready
    ready_rx
        .await
        .map_err(|_| PoolError("worker channel closed".to_string()))?
        .map_err(|e| PoolError(format!("worker init failed: {e}")))?;

    web_sys::console::log_1(&format!("Pool initialized with {} workers", num_workers).into());

    Ok(())
}

/// Initialize pool in sync mode.
///
/// Registers the coordinator service worker and spawns the SyncExecutor.
/// The compute workers pool will be created by the SyncExecutor.
#[cfg(feature = "sync-api")]
async fn init_pool_sync(
    num_workers: Option<usize>,
    wasm_url: &str,
    bindgen_url: &str,
) -> Result<(), PoolError> {
    use crate::{coordinator::register_coordinator, sync_executor::register_sync_executor};

    // Derive base paths from bindgen_url
    // e.g., "http://localhost:8080/pkg/app.js" -> origin "http://localhost:8080", pkg_path "http://localhost:8080/pkg"
    let url =
        web_sys::Url::new(bindgen_url).map_err(|_| PoolError("invalid bindgen_url".into()))?;
    let origin = url.origin();
    let pkg_path = bindgen_url
        .rsplit_once('/')
        .map(|(base, _)| base)
        .unwrap_or(&origin);

    // coordinator.js must be at origin root for Service Worker scope "/"
    let coordinator_url = format!("{}/coordinator.js", origin);
    // sync_executor.js is alongside the wasm-bindgen output
    let sync_executor_url = format!("{}/sync_executor.js", pkg_path);

    // Register the coordinator service worker
    register_coordinator(&coordinator_url, "/").await?;

    // Spawn the SyncExecutor worker (it creates its own blob URL for compute workers)
    register_sync_executor(num_workers, &sync_executor_url, wasm_url, bindgen_url).await?;

    web_sys::console::log_1(&"Pool initialized in sync mode".into());
    Ok(())
}

#[cfg(feature = "sync-api")]
pub async fn init_pool_sync_executor_only(
    num_workers: Option<usize>,
    wasm_url: &str,
    bindgen_url: &str,
) -> Result<(), PoolError> {
    use crate::sync_executor::register_sync_executor;

    // Derive base paths from bindgen_url
    // e.g., "http://localhost:8080/pkg/app.js" -> origin "http://localhost:8080", pkg_path "http://localhost:8080/pkg"
    let url =
        web_sys::Url::new(bindgen_url).map_err(|_| PoolError("invalid bindgen_url".into()))?;
    let origin = url.origin();
    let pkg_path = bindgen_url
        .rsplit_once('/')
        .map(|(base, _)| base)
        .unwrap_or(&origin);

    // sync_executor.js is alongside the wasm-bindgen output
    let sync_executor_url = format!("{}/sync_executor.js", pkg_path);

    // Spawn the SyncExecutor worker (it creates its own blob URL for compute workers)
    register_sync_executor(num_workers, &sync_executor_url, wasm_url, bindgen_url).await?;

    web_sys::console::log_1(&"Pool initialized in sync mode".into());
    Ok(())
}

fn handle_worker_message(
    event: web_sys::MessageEvent,
    workers_ready: &Rc<RefCell<usize>>,
    ready_tx: &ReadySender,
    num_workers: usize,
) {
    let msg: WorkerToMain = match messages::from_js(event.data()) {
        Ok(m) => m,
        Err(e) => {
            web_sys::console::error_1(&format!("Failed to parse worker message: {e}").into());
            return;
        }
    };

    match msg {
        WorkerToMain::Ready => {
            let mut ready_count = workers_ready.borrow_mut();
            *ready_count += 1;
            if *ready_count == num_workers
                && let Some(tx) = ready_tx.borrow_mut().take()
            {
                let _ = tx.send(Ok(()));
            }
        }
        WorkerToMain::Done(chunk_outcome) => {
            POOL.with(|pool| {
                // TODO: handle errors here?
                if let Some(ref mut p) = *pool.borrow_mut()
                    && let Some(handler) = p.result_handler.as_mut()
                {
                    if let Some(msg) = chunk_outcome.error {
                        handler.handle_result(chunk_outcome.chunk_id, Err(msg))
                    } else {
                        handler.handle_result(chunk_outcome.chunk_id, Ok(chunk_outcome.data))
                    }
                }
            });
        }
    }
}

fn send_to_worker(worker: &Worker, msg: &MainToWorker) -> Result<(), String> {
    let js_msg = messages::to_js(msg)?;
    worker.post_message(&js_msg).map_err(|e| format!("{e:?}"))
}

/// Check if the pool has been initialized
pub fn is_pool_initialized() -> bool {
    POOL.with(|pool| pool.borrow().is_some())
}

/// Get the number of workers in the pool
pub fn num_workers() -> usize {
    POOL.with(|pool| pool.borrow().as_ref().map(|p| p.num_workers()).unwrap_or(0))
}

/// Submit a task to a worker and return a receiver for the result
fn submit_chunk<F: RegisteredFn>(
    f: FnEntry<F>,
    data: Vec<u8>,
) -> Result<oneshot::Receiver<Result<Vec<u8>, String>>, String> {
    POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        let pool = pool.as_mut().ok_or("pool not initialized")?;

        let chunk_id = pool.next_chunk_id();
        let (tx, rx) = oneshot::channel();
        let handler = pool
            .result_handler
            .as_mut()
            // TODO: is it possible to accept async jobs in sync mode?
            .ok_or("pool initialized in sync mode, but called async iterator")?;
        handler.register_waiter(chunk_id, tx);

        let worker_idx = pool.next_worker_idx();
        if let Some(worker) = pool.workers.get(worker_idx) {
            send_to_worker(
                worker,
                &MainToWorker::Chunk {
                    chunk_id,
                    fn_id: f.id().clone(),
                    data,
                    #[cfg(feature = "sync-api")]
                    task_id: None,
                },
            )?;
        }

        Ok(rx)
    })
}

/// Submit a task without waiting for the result (sync mode).
/// Returns the chunk_id for later retrieval.
#[cfg(feature = "sync-api")]
pub(crate) fn submit_chunk_sync<F: RegisteredFn>(
    f: FnEntry<F>,
    data: Vec<u8>,
    task_id: u64,
) -> Result<(), String> {
    POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        let pool = pool.as_mut().ok_or("pool not initialized")?;

        let chunk_id = pool.next_chunk_id();

        let worker_idx = pool.next_worker_idx();
        if let Some(worker) = pool.workers.get(worker_idx) {
            send_to_worker(
                worker,
                &MainToWorker::Chunk {
                    chunk_id,
                    fn_id: f.id().clone(),
                    data,
                    task_id: Some(task_id),
                },
            )?;
        }

        Ok(())
    })
}

/// Execute a parallel map operation across workers
pub(crate) async fn execute_par_map<F, I, O>(f: FnEntry<F>, data: &[I]) -> Result<Vec<O>, String>
where
    I: serde::Serialize + Clone,
    O: serde::de::DeserializeOwned,
    F: RegisteredFn<Input = I, Output = O>,
{
    let num_workers = num_workers();

    if data.is_empty() {
        return Ok(Vec::new());
    }

    if num_workers == 0 {
        return Err("No workers initialized".to_string());
    }

    let chunk_size = data.len().div_ceil(num_workers);
    let chunks: Vec<Vec<I>> = data.chunks(chunk_size).map(|c| c.to_vec()).collect();

    let mut receivers = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let chunk_bytes =
            postcard::to_allocvec(&chunk).map_err(|e| format!("serialize chunk error: {e}"))?;
        let rx = submit_chunk::<F>(f.clone(), chunk_bytes)?;
        receivers.push(rx);
    }

    let mut results = Vec::new();
    for rx in receivers {
        let result_bytes = rx.await.map_err(|_| "task channel closed".to_string())??;
        let chunk_results: Vec<O> =
            postcard::from_bytes(&result_bytes).map_err(|e| format!("deserialize result: {e}"))?;
        results.extend(chunk_results);
    }

    Ok(results)
}

#[cfg(feature = "sync-api")]
pub(crate) fn execute_par_map_sync<F, I, O>(f: FnEntry<F>, data: &[I]) -> Result<Vec<O>, String>
where
    I: serde::Serialize + Clone,
    O: serde::de::DeserializeOwned,
    F: RegisteredFn<Input = I, Output = O>,
{
    use crate::coordinator::wait_task;

    let num_workers = num_workers();

    if data.is_empty() {
        return Ok(Vec::new());
    }

    if num_workers == 0 {
        return Err("No workers initialized".to_string());
    }

    let task_id = next_task_id()?;

    let chunk_size = data.len().div_ceil(num_workers);
    let chunks: Vec<Vec<I>> = data.chunks(chunk_size).map(|c| c.to_vec()).collect();
    // Register the task in the coordinator
    register_task(task_id, chunks.len())?;

    // Send all chunks to workers
    for chunk in chunks {
        // TODO: unregister the task if something bad happens here?
        let chunk_bytes =
            postcard::to_allocvec(&chunk).map_err(|e| format!("serialize chunk error: {e}"))?;
        submit_chunk_sync::<F>(f.clone(), chunk_bytes, task_id)?;
    }

    // Block on the coordinator until the task completes
    let res_chunks = wait_task(task_id)?;

    let mut results = Vec::new();
    for result_bytes in res_chunks {
        let chunk_results: Vec<O> =
            postcard::from_bytes(&result_bytes).map_err(|e| format!("deserialize result: {e}"))?;
        results.extend(chunk_results);
    }

    Ok(results)
}

#[cfg(feature = "sync-api")]
pub(crate) fn next_task_id() -> Result<u64, String> {
    POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        let pool = pool.as_mut().ok_or("pool not initialized")?;
        Ok(pool.next_task_id())
    })
}
