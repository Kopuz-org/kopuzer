#!/usr/bin/env bash
# Builds the GPUI web player into crates/kopuzer-web/dist (or $1), ready for WEB_PLAYER_DIR.
# Needs rustup's wasm32-unknown-unknown target and wasm-bindgen-cli matching Cargo.lock; wasm-opt 119+ is optional.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
crate="$root/crates/kopuzer-web"
out="${1:-$crate/dist}"
profile="${PROFILE:-release}"

cd "$crate"
RUSTFLAGS="${RUSTFLAGS:-} --cfg getrandom_backend=\"wasm_js\"" \
  cargo build --locked --target wasm32-unknown-unknown --profile "$profile"

target_dir="$(cargo metadata --format-version 1 --no-deps | sed -n 's/.*"target_directory":"\([^"]*\)".*/\1/p')"
wasm="$target_dir/wasm32-unknown-unknown/$profile/kopuzer_web.wasm"

rm -rf "$out"
mkdir -p "$out/player"
wasm-bindgen --target web --no-typescript --out-dir "$out/player" "$wasm"

# binaryen before 119 corrupts the reference-types table wasm-bindgen emits; skip it rather than ship a broken bundle.
opt_version="$(wasm-opt --version 2>/dev/null | sed -n 's/^wasm-opt version \([0-9]*\).*/\1/p')"
if [ "${opt_version:-0}" -ge 119 ] && [ "$profile" = "release" ]; then
  wasm-opt -Oz --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
    --enable-mutable-globals --enable-reference-types \
    -o "$out/player/kopuzer_web_bg.wasm" "$out/player/kopuzer_web_bg.wasm"
fi

cp web/index.html "$out/index.html"
cp web/boot.js web/boot.css "$out/player/"

# Precompressed copies; the hub serves them to browsers that accept the encoding.
for file in "$out"/player/*.wasm "$out"/player/*.js "$out"/player/*.css "$out"/index.html; do
  gzip -9 -k -f "$file"
  if command -v brotli >/dev/null 2>&1; then
    brotli -q 11 -k -f "$file"
  fi
done

du -sh "$out"/player/kopuzer_web_bg.wasm* | sed "s|$out/||"
