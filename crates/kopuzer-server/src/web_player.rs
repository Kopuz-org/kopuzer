//! The GPUI web player bundle (`crates/kopuzer-web`), loaded once from `WEB_PLAYER_DIR` and served
//! with whichever precompressed copy the browser accepts.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// wasm needs `wasm-unsafe-eval`; GPUI styles its canvas and IME textarea inline.
pub const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob: http: https:; connect-src 'self' http: https:; worker-src 'self' blob:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

struct Asset {
    content_type: &'static str,
    raw: Bytes,
    gzip: Option<Bytes>,
    brotli: Option<Bytes>,
}

pub struct Bundle {
    assets: HashMap<String, Asset>,
}

impl Bundle {
    /// Reads `index.html` and `player/*`; `None` when the player has not been built.
    pub fn load(dir: &Path) -> Option<Arc<Self>> {
        let index = dir.join("index.html");
        if !index.is_file() {
            return None;
        }
        let mut assets = HashMap::new();
        let mut add = |name: String, path: &Path| {
            let Some(content_type) = content_type(&name) else {
                return;
            };
            let Ok(raw) = std::fs::read(path) else {
                return;
            };
            let sibling = |ext: &str| {
                let mut compressed = path.as_os_str().to_owned();
                compressed.push(ext);
                std::fs::read(compressed).ok().map(Bytes::from)
            };
            assets.insert(
                name,
                Asset {
                    content_type,
                    raw: Bytes::from(raw),
                    gzip: sibling(".gz"),
                    brotli: sibling(".br"),
                },
            );
        };
        add("index.html".into(), &index);
        if let Ok(entries) = std::fs::read_dir(dir.join("player")) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    add(format!("player/{name}"), &path);
                }
            }
        }
        Some(Arc::new(Self { assets }))
    }

    pub fn serve(&self, name: &str, request: &HeaderMap) -> Response {
        let Some(asset) = self.assets.get(name) else {
            return (StatusCode::NOT_FOUND, "not found").into_response();
        };
        let accepts = |encoding: &str| {
            request
                .get_all(header::ACCEPT_ENCODING)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| value.split(','))
                .any(|part| {
                    let mut pieces = part.split(';');
                    let name = pieces.next().unwrap_or_default().trim();
                    let refused =
                        pieces.any(|p| matches!(p.trim(), "q=0" | "q=0.0" | "q=0.00" | "q=0.000"));
                    name.eq_ignore_ascii_case(encoding) && !refused
                })
        };
        let (body, encoding) = match (&asset.brotli, &asset.gzip) {
            (Some(br), _) if accepts("br") => (br.clone(), Some("br")),
            (_, Some(gz)) if accepts("gzip") => (gz.clone(), Some("gzip")),
            _ => (asset.raw.clone(), None),
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(asset.content_type),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        headers.insert(header::VARY, HeaderValue::from_static("accept-encoding"));
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(CONTENT_SECURITY_POLICY),
        );
        if let Some(encoding) = encoding {
            headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
        }
        // Lets the loader show real progress while the browser decompresses.
        if let Ok(length) = HeaderValue::from_str(&asset.raw.len().to_string()) {
            headers.insert("x-uncompressed-length", length);
        }
        (headers, body).into_response()
    }
}

fn content_type(name: &str) -> Option<&'static str> {
    let ext = name.rsplit('.').next()?;
    Some(match ext {
        "html" => "text/html; charset=utf-8",
        "js" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "wasm" => "application/wasm",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        _ => return None,
    })
}

/// Shown at `/` when the hub runs without a built player.
pub const NOT_BUILT_HTML: &str = r#"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Kopuzer</title></head>
<body style="margin:0;min-height:100vh;display:grid;place-items:center;background:#000;color:#ededed;font:15px/1.5 system-ui,sans-serif">
<main style="max-width:30rem;padding:2rem">
<h1 style="font-size:1.25rem;margin:0 0 .5rem">The web player isn't built on this hub</h1>
<p style="color:#999;margin:0 0 1rem">Run <code>scripts/build-web.sh</code> and point <code>WEB_PLAYER_DIR</code> at its output, or use the container image, which ships it.</p>
<p style="margin:0"><a style="color:#d9842f" href="/admin">Open the management console</a></p>
</main></body></html>"#;

pub fn not_built() -> Response {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'",
            ),
        ],
        NOT_BUILT_HTML,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle() -> (tempdir::Dir, Arc<Bundle>) {
        let dir = tempdir::Dir::new();
        std::fs::create_dir_all(dir.path().join("player")).unwrap();
        std::fs::write(dir.path().join("index.html"), "<!doctype html>").unwrap();
        std::fs::write(dir.path().join("player/app_bg.wasm"), b"\0asm-raw").unwrap();
        std::fs::write(dir.path().join("player/app_bg.wasm.br"), b"br").unwrap();
        std::fs::write(dir.path().join("player/app_bg.wasm.gz"), b"gz").unwrap();
        std::fs::write(dir.path().join("player/notes.txt"), b"ignored").unwrap();
        let bundle = Bundle::load(dir.path()).unwrap();
        (dir, bundle)
    }

    fn accept(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_str(value).unwrap(),
        );
        headers
    }

    #[test]
    fn missing_index_means_not_built() {
        let dir = tempdir::Dir::new();
        assert!(Bundle::load(dir.path()).is_none());
    }

    #[test]
    fn negotiates_the_best_encoding() {
        let (_dir, bundle) = bundle();
        let br = bundle.serve("player/app_bg.wasm", &accept("gzip, deflate, br"));
        assert_eq!(br.headers()[header::CONTENT_ENCODING], "br");
        assert_eq!(br.headers()[header::CONTENT_TYPE], "application/wasm");
        assert_eq!(br.headers()["x-uncompressed-length"], "8");

        let gz = bundle.serve("player/app_bg.wasm", &accept("gzip, br;q=0"));
        assert_eq!(gz.headers()[header::CONTENT_ENCODING], "gzip");

        let raw = bundle.serve("player/app_bg.wasm", &HeaderMap::new());
        assert!(raw.headers().get(header::CONTENT_ENCODING).is_none());
    }

    #[test]
    fn serves_only_known_files() {
        let (_dir, bundle) = bundle();
        assert_eq!(
            bundle.serve("index.html", &HeaderMap::new()).status(),
            StatusCode::OK
        );
        assert_eq!(
            bundle.serve("player/notes.txt", &HeaderMap::new()).status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            bundle
                .serve("player/../index.html", &HeaderMap::new())
                .status(),
            StatusCode::NOT_FOUND
        );
    }

    /// A throwaway directory, removed on drop.
    mod tempdir {
        use std::path::{Path, PathBuf};

        pub struct Dir(PathBuf);

        impl Dir {
            pub fn new() -> Self {
                let path =
                    std::env::temp_dir().join(format!("kopuzer-web-{}", uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&path).unwrap();
                Self(path)
            }

            pub fn path(&self) -> &Path {
                &self.0
            }
        }

        impl Drop for Dir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }
}
