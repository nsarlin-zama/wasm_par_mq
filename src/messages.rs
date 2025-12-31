use serde::{Deserialize, Serialize};

use crate::registry::FunctionId;

/// Messages from main thread to worker
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum MainToWorker {
    Task {
        task_id: u64,
        fn_id: FunctionId,
        data: Vec<u8>,
    },
}

/// Messages from worker to main thread
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum WorkerToMain {
    Ready,
    Result { task_id: u64, data: Vec<u8> },
    Error { task_id: u64, msg: String },
}

/// Deserialize a JsValue into a message type
pub(crate) fn from_js<T: for<'de> Deserialize<'de>>(
    value: wasm_bindgen::JsValue,
) -> Result<T, String> {
    serde_wasm_bindgen::from_value(value).map_err(|e| e.to_string())
}

/// Serialize a message to JsValue
pub(crate) fn to_js<T: Serialize>(value: &T) -> Result<wasm_bindgen::JsValue, String> {
    let ser = serde_wasm_bindgen::Serializer::new().serialize_large_number_types_as_bigints(true);
    value.serialize(&ser).map_err(|e| e.to_string())
}
