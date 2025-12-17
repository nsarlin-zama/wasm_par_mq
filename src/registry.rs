use once_cell::sync::Lazy;
use serde::{Serialize, de::DeserializeOwned};
use std::collections::HashMap;
use std::sync::RwLock;

/// Type-erased function that operates on a serialized chunk and returns serialized results.
/// The function processes each item in the chunk and returns a Vec of results.
type ErasedChunkFn = Box<dyn Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync>;

/// Global registry for chunk-processing functions (used by workers)
static REGISTRY: Lazy<RwLock<HashMap<&'static str, ErasedChunkFn>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Register a function that will be applied to each element of a chunk.
///
/// The function takes a single item and returns a single result.
/// When executed, it will be applied to each element in the input chunk.
pub fn register<I, O, F>(name: &'static str, f: F)
where
    I: DeserializeOwned,
    O: Serialize,
    F: Fn(I) -> O + Send + Sync + 'static,
{
    let wrapped: ErasedChunkFn = Box::new(move |data: &[u8]| {
        // Deserialize as a Vec of items
        let inputs: Vec<I> =
            postcard::from_bytes(data).map_err(|e| format!("deserialize chunk error: {e}"))?;

        // Apply function to each item
        let outputs: Vec<O> = inputs.into_iter().map(&f).collect();

        // Serialize the results
        postcard::to_allocvec(&outputs).map_err(|e| format!("serialize results error: {e}"))
    });

    REGISTRY
        .write()
        .expect("registry poisoned")
        .insert(name, wrapped);
}

/// Execute a registered chunk function by name with serialized input data.
/// The input should be a serialized Vec of items, and the output is a serialized Vec of results.
pub fn execute(name: &str, data: &[u8]) -> Result<Vec<u8>, String> {
    let registry = REGISTRY.read().expect("registry poisoned");
    let f = registry
        .get(name)
        .ok_or_else(|| format!("function '{name}' not found in registry"))?;
    f(data)
}

/// Check if a sync function is registered
pub fn is_registered(name: &str) -> bool {
    REGISTRY
        .read()
        .expect("registry poisoned")
        .contains_key(name)
}

/// Macro to register a function that processes individual items.
/// The function will be applied to each element in a chunk.
///
/// # Example
/// ```ignore
/// fn double(x: i32) -> i32 { x * 2 }
/// register_fn!(double);
/// ```
#[macro_export]
macro_rules! register_fn {
    ($fn:ident) => {
        $crate::registry::register(stringify!($fn), $fn)
    };
}
