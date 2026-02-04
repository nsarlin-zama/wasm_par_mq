// Coordinator Service Worker
//
// Implemented in JavaScript because Service Workers forbid dynamic `import()`,
// which wasm-bindgen requires. The coordinator only tracks task state and manages
// HTTP responses, so JavaScript suffices while keeping compute-heavy work in WASM.

const tasks = new Map(); // task_id -> { expected, completed, resolver, results }

self.addEventListener('install', (_event) => {
    self.skipWaiting();
});

self.addEventListener('activate', (event) => {
    event.waitUntil(self.clients.claim());
});

self.addEventListener('fetch', (event) => {
    const url = new URL(event.request.url);
    const pathname = url.pathname;

    console.log(`SW fetch: ${event.request.method} ${pathname}`);

    if (!pathname.startsWith('/__wasm_par__/')) {
        return;
    }

    const response = handleRequest(event.request, pathname);
    if (response) {
        event.respondWith(response);
    }
});

function handleRequest(request, pathname) {
    const method = request.method;

    // (from sync_executor) ping to check that the coordinator is up
    if (method === 'GET' && pathname === '/__wasm_par__/ping') {
        return Promise.resolve(jsonResponse(200, {}));
    }

    // (from sync_executor) Register a new task
    if (method === 'POST' && pathname === '/__wasm_par__/task') {
        return request.json().then(body => {
            const { task_id, num_chunks } = body;
            tasks.set(task_id, { expected: num_chunks, completed: 0, resolver: null, results: [] });
            console.log(`Task ${task_id} registered with ${num_chunks} chunks`);
            return jsonResponse(200, {});
        }).catch(e => jsonResponse(500, { message: e.toString() }));
    }

    // (from worker) Signal that a task is done
    if (method === 'POST' && pathname === '/__wasm_par__/done') {
        return request.json().then(body => {
            const { task_id, chunk_id, data, error } = body;
            const task = tasks.get(task_id);
            if (!task) {
                return jsonResponse(404, { message: 'Task not found' });
            }
            task.results.push({ chunk_id, data, error })
            task.completed += 1;
            console.log(`Task ${task_id}: ${task.completed}/${task.expected} chunks done`);

            // Return early on error
            if (error && task.resolver) {
                task.resolver(jsonResponse(200, { results: task.results }));
                tasks.delete(task_id);
                return jsonResponse(200, {});
            }

            if (task.completed >= task.expected && task.resolver) {
                task.resolver(jsonResponse(200, { results: task.results }));
                tasks.delete(task_id);
            }
            return jsonResponse(200, {});
        }).catch(e => jsonResponse(500, { message: e.toString() }));
    }

    // (from sync executor) block on a task until completion
    if (method === 'GET' && pathname.startsWith('/__wasm_par__/wait/')) {
        const task_id = parseInt(pathname.split('/').pop(), 10);
        const task = tasks.get(task_id);

        if (!task) {
            return Promise.resolve(jsonResponse(404, { message: 'Task not found' }));
        }

        // Return early if the task already completed
        if (task.completed >= task.expected) {
            tasks.delete(task_id);
            return Promise.resolve(jsonResponse(200, { results: task.results }));
        }

        return new Promise(resolve => {
            task.resolver = resolve;
        });
    }

    return Promise.resolve(jsonResponse(404, { message: 'Not found' }));
}

function jsonResponse(status, body) {
    return new Response(JSON.stringify(body), {
        status: status,
        headers: { 'Content-Type': 'application/json' }
    });
}

console.log('Coordinator started');
