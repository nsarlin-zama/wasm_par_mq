use rayon_wasm_mq::{ParallelIterator, ParallelSlice, register_fn};
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;

// Set up panic hook for better error messages
#[wasm_bindgen(start)]
pub fn init() {
    console_error_panic_hook::set_once();
}

/// Double a number
fn double(x: i32) -> i32 {
    x * 2
}

/// Square a number
fn square(x: i32) -> i32 {
    x * x
}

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

// ============================================================================
// Parallel operations exposed to JavaScript
// These are ASYNC functions that use par_iter() to distribute work to workers
// ============================================================================

/// Double all numbers in parallel
#[wasm_bindgen]
pub async fn double_all(data: Vec<i32>) -> Vec<i32> {
    data.par_iter().map::<i32>("double").collect_vec().await
}

/// Square all numbers in parallel
#[wasm_bindgen]
pub async fn square_all(data: Vec<i32>) -> Vec<i32> {
    data.par_iter().map::<i32>("square").collect_vec().await
}

/// Chain multiple parallel operations: double then square
#[wasm_bindgen]
pub async fn double_then_square(data: Vec<i32>) -> Vec<i32> {
    // First, double everything
    let doubled = data.par_iter().map::<i32>("double").collect_vec().await;

    // Then square the results
    doubled.par_iter().map::<i32>("square").collect_vec().await
}

/// Count primes for each number in the list (CPU-intensive)
#[wasm_bindgen]
pub async fn count_primes_batch(numbers: Vec<u64>) -> Vec<u64> {
    numbers
        .par_iter()
        .map::<u64>("count_primes_up_to")
        .collect_vec()
        .await
}

/// Compute distances from origin for a list of points (user-defined type)
async fn compute_distances(points: Vec<Point>) -> Vec<f64> {
    points
        .par_iter()
        .map::<f64>("compute_distance")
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

/// Register all worker functions.
#[wasm_bindgen]
pub fn register_functions() {
    register_fn!(double);
    register_fn!(square);
    register_fn!(count_primes_up_to);
    register_fn!(compute_distance);
}

/// Initialize the parallel execution pool
#[wasm_bindgen]
pub async fn init_parallel(
    num_workers: usize,
    wasm_url: &str,
    bindgen_url: &str,
    worker_url: &str,
) -> Result<(), JsValue> {
    rayon_wasm_mq::init_pool(num_workers, wasm_url, bindgen_url, worker_url)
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
