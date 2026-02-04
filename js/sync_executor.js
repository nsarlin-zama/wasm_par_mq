  const params = new URL(self.location.href).searchParams;
  const wasmUrl = params.get('wasm');
  const bindgenUrl = params.get('bindgen');

  import(bindgenUrl).then(async (module) => {
      await module.default(wasmUrl);
      module.start_sync_executor();
  }).catch(e => console.error('SyncExecutor init failed:', e));
