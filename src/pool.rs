//! Worker pool that runs on the main thread.
//!
//! Manages a pool of web workers and distributes tasks across them.

use crate::messages::{self, MainToWorker, WorkerToMain};
use crate::registry::{FnEntry, RegisteredFn, init_registry};
use futures::channel::oneshot;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use web_sys::Worker;

type ReadySender = Rc<RefCell<Option<oneshot::Sender<Result<(), String>>>>>;

thread_local! {
    static POOL: RefCell<Option<WorkerPool>> = const { RefCell::new(None) };
}

/// Error type for pool operations
#[derive(Debug, Clone)]
pub struct PoolError(pub String);

impl std::fmt::Display for PoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for PoolError {}

struct WorkerPool {
    workers: Vec<Worker>,
    pending_tasks: HashMap<u64, oneshot::Sender<Result<Vec<u8>, String>>>,
    next_task_id: u64,
    next_worker: usize,
}

impl WorkerPool {
    fn new() -> Self {
        Self {
            workers: Vec::new(),
            pending_tasks: HashMap::new(),
            next_task_id: 0,
            next_worker: 0,
        }
    }

    fn num_workers(&self) -> usize {
        self.workers.len()
    }

    fn next_task_id(&mut self) -> u64 {
        let id = self.next_task_id;
        self.next_task_id += 1;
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
/// This spawns web workers that execute tasks in parallel.
///
/// # Arguments
/// * `num_workers` - Number of workers for parallel execution
/// * `wasm_url` - URL to the WASM module
/// * `bindgen_url` - URL to the wasm-bindgen JS glue
/// * `worker_url` - URL to worker.js
///
/// # Example
/// ```ignore
/// init_pool(
///     4,
///     "/pkg/app_bg.wasm",
///     "/pkg/app.js",
///     "/pkg/worker.js"
/// ).await?;
/// ```
pub async fn init_pool(
    num_workers: usize,
    wasm_url: &str,
    bindgen_url: &str,
    worker_url: &str,
) -> Result<(), PoolError> {
    init_registry();

    POOL.with(|pool| {
        if pool.borrow().is_some() {
            return Err(PoolError("pool already initialized".to_string()));
        }
        *pool.borrow_mut() = Some(WorkerPool::new());
        Ok(())
    })?;

    let workers_ready = Rc::new(RefCell::new(0usize));
    let (ready_tx, ready_rx) = oneshot::channel::<Result<(), String>>();
    let ready_tx = Rc::new(RefCell::new(Some(ready_tx)));

    for i in 0..num_workers {
        let worker_full_url = format!(
            "{}?wasm={}&bindgen={}",
            worker_url,
            js_sys::encode_uri_component(wasm_url),
            js_sys::encode_uri_component(bindgen_url),
        );

        let worker = Worker::new(&worker_full_url)
            .map_err(|e| PoolError(format!("failed to create worker: {e:?}")))?;

        // Set up message handler
        let workers_ready_clone = workers_ready.clone();
        let ready_tx_clone = ready_tx.clone();
        let onmessage = Closure::wrap(Box::new(move |event: web_sys::MessageEvent| {
            handle_worker_message(event, &workers_ready_clone, &ready_tx_clone, num_workers);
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
        WorkerToMain::Result { task_id, data } => {
            POOL.with(|pool| {
                if let Some(ref mut p) = *pool.borrow_mut()
                    && let Some(tx) = p.pending_tasks.remove(&task_id)
                {
                    let _ = tx.send(Ok(data));
                }
            });
        }
        WorkerToMain::Error { task_id, msg } => {
            POOL.with(|pool| {
                if let Some(ref mut p) = *pool.borrow_mut()
                    && let Some(tx) = p.pending_tasks.remove(&task_id)
                {
                    let _ = tx.send(Err(msg));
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
fn submit_task<F: RegisteredFn>(
    f: FnEntry<F>,
    data: Vec<u8>,
) -> Result<oneshot::Receiver<Result<Vec<u8>, String>>, String> {
    POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        let pool = pool.as_mut().ok_or("pool not initialized")?;

        let task_id = pool.next_task_id();
        let (tx, rx) = oneshot::channel();
        pool.pending_tasks.insert(task_id, tx);

        let worker_idx = pool.next_worker_idx();
        if let Some(worker) = pool.workers.get(worker_idx) {
            send_to_worker(
                worker,
                &MainToWorker::Task {
                    task_id,
                    fn_id: f.id().clone(),
                    data,
                },
            )?;
        }

        Ok(rx)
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
        let rx = submit_task::<F>(f.clone(), chunk_bytes)?;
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
