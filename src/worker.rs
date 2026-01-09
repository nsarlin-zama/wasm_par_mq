use crate::messages::{self, MainToWorker, WorkerToMain};
use crate::registry::{self, init_registry};
use wasm_bindgen::prelude::*;
use web_sys::{DedicatedWorkerGlobalScope, MessageEvent};

/// Entry point called from worker.js bootstrap.
/// Sets up message handling for task execution.
#[wasm_bindgen]
pub fn start_worker() {
    init_registry();

    let global: DedicatedWorkerGlobalScope = js_sys::global().unchecked_into();

    let onmessage = Closure::wrap(Box::new(handle_task_message) as Box<dyn FnMut(MessageEvent)>);
    global.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));
    onmessage.forget();

    // Signal ready to main thread
    send_to_main(&WorkerToMain::Ready);
}

fn handle_task_message(event: MessageEvent) {
    let msg: MainToWorker = match messages::from_js(event.data()) {
        Ok(m) => m,
        Err(e) => {
            web_sys::console::error_1(&format!("Failed to parse message: {e}").into());
            return;
        }
    };

    let MainToWorker::Task {
        task_id,
        fn_id,
        data,
    } = msg;

    let response = match registry::execute(fn_id, &data) {
        Ok(result) => WorkerToMain::Result {
            task_id,
            data: result,
        },
        Err(e) => WorkerToMain::Error { task_id, msg: e },
    };

    send_to_main(&response);
}

fn send_to_main(msg: &WorkerToMain) {
    let global: DedicatedWorkerGlobalScope = js_sys::global().unchecked_into();
    match messages::to_js(msg) {
        Ok(js_msg) => {
            let _ = global.post_message(&js_msg);
        }
        Err(e) => {
            web_sys::console::error_1(&format!("Failed to serialize message: {e}").into());
        }
    }
}
