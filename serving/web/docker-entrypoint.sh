#!/bin/sh
set -eu
target=/usr/share/nginx/html
base=$(printf '%s' "${VITE_API_BASE_URL:-}" | base64 | tr -d '\n')
printf "window.__WORKSPACE_CONFIG__ = { apiBase: new TextDecoder().decode(Uint8Array.from(atob('%s'), char => char.charCodeAt(0))) };\n" \
  "$base" > "$target/config.js"
if ! grep -q 'src="/config.js"' "$target/index.html"; then
  sed -i '/<\/head>/i\    <script src="/config.js"></script>' "$target/index.html"
fi
