# wasm_par_mq

Rayon-like parallel iterators for WebAssembly using web workers and message passing.

## Overview

`wasm_par_mq` brings parallel processing to the browser by implementing Rayon-style parallel iterators that distribute work across web workers. It provides a familiar API for Rust developers while handling the complexities of WASM-to-worker communication.

## Features

- **Parallel Iterators** - Familiar Rayon-like API with `par_iter()`, `into_par_iter()`, `map()`, and `collect_vec()`
- **Compile-time Function Registration** - Type-safe function registration using macros with zero runtime overhead
- **Web Worker Pool** - Automatic worker management with round-robin task distribution
- **Async Execution** - Non-blocking parallel operations using async/await

## Usage

### 1. Register your functions

Functions must be registered at compile-time to be used in parallel operations:

```rust
use wasm_par_mq::{register_fn, par_fn};
use serde::{Serialize, Deserialize};

fn double(x: u32) -> u32 {
    x * 2
}

register_fn!(double, u32, u32);
```

### 2. Run parallel operations

```rust
use wasm_par_mq::ParallelSlice;

let data: Vec<u32> = (0..1000).collect();

let results = data
    .par_iter()
    .map(par_fn!(double))
    .collect_vec()
    .await;
```

### 3. Initialize workers (JavaScript side)

```javascript
import init, { init_parallel } from './pkg/your_crate.js';

await init();
await init_parallel('./pkg/your_crate.js', './pkg/your_crate_bg.wasm');
```

## API

### Macros

- `register_fn!(fn_name, InputType, OutputType)` - Register a function for parallel execution
- `par_fn!(fn_name)` - Get a registered function for use with parallel iterators

### Traits

- `ParallelIterator` - Core trait for parallel iteration
- `IntoParallelIterator` - Convert collections into parallel iterators
- `ParallelSlice` - Extension trait adding `par_iter()` to slices

### Functions

- `init_parallel(js_url, wasm_url)` - Initialize the worker pool
- `start_worker()` - Entry point for compute workers

## Examples

See the `examples/` directory:

- **simple/** - Basic parallel operations (double, square, prime counting)
- **msm/** - Multi-scalar multiplication for cryptographic applications
