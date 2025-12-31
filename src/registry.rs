use once_cell::sync::Lazy;
use serde::Deserialize;
use serde::{Serialize, de::DeserializeOwned};
use std::any::type_name;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::RwLock;

/// A unique id for a function, used as a key in the registry
///
/// Even if this type is Serialize, it should not be shared between different compiled binaries
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
// Using the name as register key allows to print meaningful errors
pub(crate) struct FunctionId(String);

impl FunctionId {
    pub(crate) fn of<F: 'static>() -> Self {
        // Ok to use the type_name here, even if serialized and sent accross workers, since
        // the type_name will be stable in the same compiled binary
        let name = type_name::<F>();
        Self(name.to_string())
    }
}

/// Type-erased function that operates on a serialized chunk and returns serialized results.
/// The function processes each item in the chunk and returns a Vec of results.
type ErasedChunkFn = Box<dyn Fn(&[u8]) -> Result<Vec<u8>, String> + Send + Sync>;

/// Global registry for chunk-processing functions (used by workers)
static REGISTRY: Lazy<RwLock<HashMap<FunctionId, ErasedChunkFn>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

/// Register a function that will be applied to each element of a chunk.
///
/// The function takes a single item and returns a single result.
/// When executed, it will be applied to each element in the input chunk.
pub fn register<I, O, F>(f: F)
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
        .insert(FunctionId::of::<F>(), wrapped);
}

/// Execute a registered chunk function by name with serialized input data.
/// The input should be a serialized Vec of items, and the output is a serialized Vec of results.
pub(crate) fn execute(fn_id: FunctionId, data: &[u8]) -> Result<Vec<u8>, String> {
    let registry = REGISTRY.read().expect("registry poisoned");
    let f = registry
        .get(&fn_id)
        .ok_or_else(|| format!("function {} not found in registry", fn_id.0))?;
    f(data)
}

/// Check if a sync function is registered
pub fn is_registered<F: 'static>(_f: F) -> bool {
    REGISTRY
        .read()
        .expect("registry poisoned")
        .contains_key(&FunctionId::of::<F>())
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
        $crate::registry::register($fn)
    };
}
