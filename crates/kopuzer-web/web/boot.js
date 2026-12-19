// Fetches the wasm with progress, then hands it to wasm-bindgen; GPUI draws into its own canvas.
import init from "./kopuzer_web.js";

const boot = document.getElementById("boot");
const text = document.getElementById("boot-text");
const progress = document.getElementById("boot-progress");

function fail(message) {
  boot.classList.add("error");
  text.textContent = message;
}

function hasGraphics() {
  if (navigator.gpu) return true;
  try {
    return !!document.createElement("canvas").getContext("webgl2");
  } catch (_) {
    return false;
  }
}

async function fetchWasm(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  const total = Number(response.headers.get("x-uncompressed-length") || response.headers.get("content-length")) || 0;
  if (!response.body || !total) return response.arrayBuffer();
  const reader = response.body.getReader();
  const chunks = [];
  let received = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    received += value.length;
    progress.style.width = `${Math.min(100, (received / total) * 100)}%`;
  }
  const bytes = new Uint8Array(received);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return bytes.buffer;
}

if (typeof WebAssembly !== "object") {
  fail("This browser can't run WebAssembly, which the player needs.");
} else if (!hasGraphics()) {
  fail("This browser has WebGPU and WebGL 2 turned off. Turn on hardware acceleration and reload.");
} else {
  try {
    const bytes = await fetchWasm("/player/kopuzer_web_bg.wasm");
    text.textContent = "Starting";
    await init({ module_or_path: bytes });
    const observer = new MutationObserver(() => {
      if (document.querySelector("canvas")) {
        boot.classList.add("done");
        setTimeout(() => boot.remove(), 300);
        observer.disconnect();
      }
    });
    observer.observe(document.body, { childList: true });
    if (document.querySelector("canvas")) observer.takeRecords(), boot.classList.add("done");
  } catch (error) {
    console.error(error);
    fail("The player failed to start. Reload to try again.");
  }
}
