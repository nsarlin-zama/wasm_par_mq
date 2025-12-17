use serde::{Deserialize, Serialize};

/// Messages from main thread to worker
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MainToWorker {
    Task {
        task_id: u64,
        fn_name: String,
        data: Vec<u8>,
    },
}

/// Messages from worker to main thread
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerToMain {
    Ready,
    Result { task_id: u64, data: Vec<u8> },
    Error { task_id: u64, msg: String },
}

/// Deserialize a JsValue into a message type
pub fn from_js<T: for<'de> Deserialize<'de>>(value: wasm_bindgen::JsValue) -> Result<T, String> {
    serde_wasm_bindgen::from_value(value).map_err(|e| e.to_string())
}

/// Serialize a message to JsValue
pub fn to_js<T: Serialize>(value: &T) -> Result<wasm_bindgen::JsValue, String> {
    serde_wasm_bindgen::to_value(value).map_err(|e| e.to_string())
}
