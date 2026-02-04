use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;
use wasm_par_mq::{
    ParallelIterator, ParallelSlice, PoolMode, execute_async, par_fn, register_fn, sync_fn,
};

// Set up panic hook for better error messages
#[wasm_bindgen(start)]
pub fn init() {
    console_error_panic_hook::set_once();
}

/// Double a number
fn double(x: i32) -> i32 {
    x * 2
}
register_fn!(double, i32, i32);

/// Square a number
fn square(x: i32) -> i32 {
    x * x
}
register_fn!(square, i32, i32);

/// CPU-intensive: check if a number is prime (intentionally slow)
fn is_prime(n: u64) -> bool {
    if n < 2 {
        return false;
    }
    if n == 2 {
        return true;
    }
    if n.is_multiple_of(2) {
        return false;
    }
    let mut i = 3u64;
    while i * i <= n {
        if n.is_multiple_of(i) {
            return false;
        }
        i += 2;
    }
    true
}

/// CPU-intensive: count primes up to n (very expensive for large n)
fn count_primes_up_to(n: u64) -> u64 {
    (2..=n).filter(|&x| is_prime(x)).count() as u64
}
register_fn!(count_primes_up_to, u64, u64);

/// A 2D point - demonstrates parallel operations on user-defined types
#[derive(Clone, Serialize, Deserialize)]
pub struct Point {
    x: f64,
    y: f64,
}

/// Compute the distance from origin for a point
fn compute_distance(p: Point) -> f64 {
    (p.x * p.x + p.y * p.y).sqrt()
}
register_fn!(compute_distance, Point, f64);

/// Double all numbers in parallel
#[wasm_bindgen]
pub async fn double_all(data: Vec<i32>) -> Vec<i32> {
    data.par_iter().map(par_fn!(double)).collect_vec().await
}

/// Square all numbers in parallel
#[wasm_bindgen]
pub async fn square_all(data: Vec<i32>) -> Vec<i32> {
    data.par_iter().map(par_fn!(square)).collect_vec().await
}

/// Chain multiple parallel operations: double then square
#[wasm_bindgen]
pub async fn double_then_square(data: Vec<i32>) -> Vec<i32> {
    // First, double everything
    let doubled: Vec<i32> = data.par_iter().map(par_fn!(double)).collect_vec().await;

    // Then square the results
    doubled.par_iter().map(par_fn!(square)).collect_vec().await
}

/// Count primes for each number in the list (CPU-intensive)
#[wasm_bindgen]
pub async fn count_primes_batch(numbers: Vec<u64>) -> Vec<u64> {
    numbers
        .par_iter()
        .map(par_fn!(count_primes_up_to))
        .collect_vec()
        .await
}

/// Compute distances from origin for a list of points (user-defined type)
async fn compute_distances(points: Vec<Point>) -> Vec<f64> {
    points
        .par_iter()
        .map(par_fn!(compute_distance))
        .collect_vec()
        .await
}

/// JS-callable wrapper for compute_distances
/// Input: array of {x, y} objects
#[wasm_bindgen]
pub async fn compute_distances_js(points: JsValue) -> Result<Vec<f64>, JsValue> {
    let points: Vec<Point> =
        serde_wasm_bindgen::from_value(points).map_err(|e| JsValue::from_str(&e.to_string()))?;
    Ok(compute_distances(points).await)
}

/// Initialize the parallel execution pool
#[wasm_bindgen]
pub async fn init_parallel(
    num_workers: usize,
    wasm_url: &str,
    bindgen_url: &str,
    worker_url: &str,
) -> Result<(), JsValue> {
    wasm_par_mq::init_pool(
        PoolMode::Async,
        Some(num_workers),
        wasm_url,
        bindgen_url,
        worker_url,
    )
    .await
    .map_err(|e| JsValue::from_str(&e.to_string()))
}

/// Run double_all sequentially in the main thread (for comparison)
#[wasm_bindgen]
pub fn double_all_sequential(data: Vec<i32>) -> Vec<i32> {
    data.into_iter().map(double).collect()
}

/// Run count_primes sequentially in the main thread (for comparison)
#[wasm_bindgen]
pub fn count_primes_sequential(data: Vec<u64>) -> Vec<u64> {
    data.into_iter().map(count_primes_up_to).collect()
}

// === Sync Executor Mode Functions ===
// These functions run inside the SyncExecutor worker and use collect_vec_sync()
// for blocking parallel execution.

/// Double all numbers in parallel (runs in SyncExecutor)
fn double_all_impl(data: Vec<i32>) -> Vec<i32> {
    data.par_iter().map(par_fn!(double)).collect_vec_sync()
}
register_fn!(double_all_impl, Vec<i32>, Vec<i32>);

/// Count primes in parallel (runs in SyncExecutor)
fn count_primes_batch_impl(numbers: Vec<u64>) -> Vec<u64> {
    numbers
        .par_iter()
        .map(par_fn!(count_primes_up_to))
        .collect_vec_sync()
}
register_fn!(count_primes_batch_impl, Vec<u64>, Vec<u64>);

/// Double all numbers using the sync executor (dispatched from main thread)
#[wasm_bindgen]
pub async fn double_all_sync(data: Vec<i32>) -> Result<Vec<i32>, JsValue> {
    execute_async(sync_fn!(double_all_impl), &data)
        .await
        .map_err(|e| JsValue::from_str(&e))
}

/// Count primes using the sync executor (dispatched from main thread)
#[wasm_bindgen]
pub async fn count_primes_batch_sync(numbers: Vec<u64>) -> Result<Vec<u64>, JsValue> {
    execute_async(sync_fn!(count_primes_batch_impl), &numbers)
        .await
        .map_err(|e| JsValue::from_str(&e))
}

/// Initialize the parallel execution pool in sync mode
///
/// The coordinator.js and sync_executor.js URLs are derived from the worker_url path.
#[wasm_bindgen]
pub async fn init_parallel_sync(
    num_workers: usize,
    wasm_url: &str,
    bindgen_url: &str,
    worker_url: &str,
) -> Result<(), JsValue> {
    wasm_par_mq::init_pool(
        PoolMode::Sync,
        Some(num_workers),
        wasm_url,
        bindgen_url,
        worker_url,
    )
    .await
    .map_err(|e| JsValue::from_str(&e.to_string()))
}
