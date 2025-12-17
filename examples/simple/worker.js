// Minimal worker bootstrap - all logic is in Rust
const params = new URL(self.location.href).searchParams;
const wasmUrl = params.get('wasm');
const bindgenUrl = params.get('bindgen');

import(bindgenUrl).then(async (module) => {
    await module.default(wasmUrl);
    if (module.register_functions) module.register_functions();
    module.start_worker();
}).catch(e => console.error('Worker init failed:', e));
