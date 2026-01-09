pub mod iterator;
pub mod messages;
pub mod pool;
pub mod registry;
pub mod worker;

pub use iterator::{IntoParallelIterator, Iter, ParMap, ParallelIterator, ParallelSlice};
pub use pool::{PoolError, init_pool, is_pool_initialized, num_workers};

// Re-export macros so that users don't have to add them as dependencies
pub use inventory::submit as submit_fn_entry;
pub use paste::paste;
