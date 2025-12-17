pub mod iterator;
pub mod messages;
pub mod pool;
pub mod registry;
pub mod worker;

// Re-export main types and functions for convenience
pub use iterator::{IntoParallelIterator, Iter, ParMap, ParallelIterator, ParallelSlice};
pub use pool::{PoolError, init_pool, is_pool_initialized, num_workers};
pub use registry::{execute, is_registered, register};
