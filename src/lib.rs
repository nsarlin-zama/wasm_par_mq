pub(crate) mod iterator;
pub(crate) mod messages;
pub(crate) mod pool;
pub(crate) mod registry;
pub(crate) mod worker;

pub use iterator::{IntoParallelIterator, IntoIter, Iter, ParMap, ParallelIterator, ParallelSlice};
pub use pool::{PoolError, init_pool, is_pool_initialized, num_workers};
pub use worker::start_worker;

/// Internal module for macro implementation details. Do not use directly.
#[doc(hidden)]
pub mod __private {
    // Re-export macros so that users don't have to add them as dependencies
    pub use inventory::submit as submit_fn_entry;
    pub use paste::paste;

    // Re-export registry internals for macros
    pub use crate::registry::{
        deserialize_input_chunk, serialize_output_chunk, FnEntry, NewFnEntry, RegisteredFn,
    };
}
