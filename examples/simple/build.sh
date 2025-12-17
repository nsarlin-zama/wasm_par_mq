#!/bin/bash
set -e

echo "Copying JS files from parent crate..."
cp ../../worker.js .

echo "Building WASM..."
# Use web target for ES modules (workers use dynamic import())
wasm-pack build --target web --out-dir pkg

echo ""
echo "Build complete! To run:"
echo "  python3 -m http.server 8080"
echo "  # or: npx serve ."
echo ""
echo "Then open http://localhost:8080 in your browser"
