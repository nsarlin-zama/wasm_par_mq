#[cfg(feature = "sync-api")]
use crate::messages::WorkerToCoordinator;
use crate::messages::{ChunkOutcome, MainToWorker, WorkerToMain, from_js, to_js};
use crate::registry::{self, init_registry};

use wasm_bindgen::prelude::*;
use web_sys::{DedicatedWorkerGlobalScope, MessageEvent};
#[cfg(feature = "sync-api")]
use web_sys::{Request, RequestInit};

/// Entry point called from worker.js bootstrap.
/// Sets up message handling for task execution.
#[wasm_bindgen]
pub fn start_worker() {
    init_registry();

    let global: DedicatedWorkerGlobalScope = js_sys::global().unchecked_into();

    let onmessage = Closure::wrap(Box::new(handle_chunk_message) as Box<dyn FnMut(MessageEvent)>);
    global.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));
    onmessage.forget();

    // Signal ready to parent (main thread or SyncExecutor)
    send_to_main(&WorkerToMain::Ready);
}

fn handle_chunk_message(event: MessageEvent) {
    let msg: MainToWorker = match from_js(event.data()) {
        Ok(m) => m,
        Err(e) => {
            web_sys::console::error_1(&format!("Failed to parse message: {e}").into());
            return;
        }
    };

    let MainToWorker::Chunk {
        chunk_id,
        fn_id,
        data,
        #[cfg(feature = "sync-api")]
        task_id,
    } = msg;

    let outcome = match registry::execute(fn_id, &data) {
        Ok(result) => ChunkOutcome {
            chunk_id,
            data: result,
            error: None,
        },
        Err(e) => ChunkOutcome {
            chunk_id,
            data: Vec::new(),
            error: Some(e),
        },
    };

    #[cfg(feature = "sync-api")]
    if let Some(task_id) = task_id {
        signal_done_to_coordinator(task_id, outcome);
    } else {
        send_to_main(&WorkerToMain::Done(outcome));
    }

    #[cfg(not(feature = "sync-api"))]
    send_to_main(&WorkerToMain::Done(outcome));
}

/// Send a message to the main thread.
pub(crate) fn send_to_main(msg: &WorkerToMain) {
    let global: DedicatedWorkerGlobalScope = js_sys::global().unchecked_into();
    match to_js(msg) {
        Ok(js_msg) => {
            let _ = global.post_message(&js_msg);
        }
        Err(e) => {
            web_sys::console::error_1(&format!("Failed to serialize message: {e}").into());
        }
    }
}

/// Signal to the coordinator that work on a chunk is finished
#[cfg(feature = "sync-api")]
fn signal_done_to_coordinator(task_id: u64, outcome: ChunkOutcome) {
    let req = WorkerToCoordinator { task_id, outcome };
    let Ok(body) = serde_json::to_string(&req).inspect_err(|e| {
        web_sys::console::error_1(&format!("Failed to serialize done request: {e}").into());
    }) else {
        return;
    };

    let init = RequestInit::new();
    init.set_method("POST");
    init.set_body(&JsValue::from_str(&body));

    let Ok(request) =
        Request::new_with_str_and_init("/__wasm_par__/done", &init).inspect_err(|e| {
            web_sys::console::error_1(&format!("Failed to create request: {e:?}").into())
        })
    else {
        return;
    };

    if let Err(e) = request.headers().set("Content-Type", "application/json") {
        web_sys::console::error_1(&format!("Failed to set request header: {e:?}").into());
        return;
    }

    wasm_bindgen_futures::spawn_local(async move {
        let global: DedicatedWorkerGlobalScope = js_sys::global().unchecked_into();
        let promise = global.fetch_with_request(&request);
        if let Err(e) = wasm_bindgen_futures::JsFuture::from(promise).await {
            web_sys::console::error_1(&format!("Failed to signal done: {e:?}").into());
        }
    });
}
