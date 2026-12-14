mod parquet_engine;

use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{header, StatusCode};
use axum::response::sse::{Event as SseEvent, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use parquet_engine::{DatasetCatalog, DatasetInfo, RowMeta};

const UI_HTML: &str = include_str!("ui.html");
const MAX_HISTORY: usize = 25;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HistoryEntry {
    path: String,
    label: String,
    n_files: usize,
    total_rows: usize,
    last_opened_unix: u64,
}

struct AppState {
    history_file: PathBuf,
    root_path: RwLock<Option<String>>,
    catalog: RwLock<Option<Arc<DatasetCatalog>>>,
    history: RwLock<Vec<HistoryEntry>>,
    active_clients: AtomicUsize,
    has_connected: AtomicBool,
    zero_since: Mutex<Option<Instant>>,
    shutdown_rx: watch::Receiver<bool>,
}

impl AppState {
    fn on_client_connect(&self) {
        self.active_clients.fetch_add(1, Ordering::SeqCst);
        self.has_connected.store(true, Ordering::SeqCst);
        *self.zero_since.lock().unwrap() = None;
    }

    fn on_client_disconnect(&self) {
        let prev = self.active_clients.fetch_sub(1, Ordering::SeqCst);
        if prev <= 1 {
            *self.zero_since.lock().unwrap() = Some(Instant::now());
        }
    }
    fn load_history(path: &Path) -> Vec<HistoryEntry> {
        fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str::<Vec<HistoryEntry>>(&s).ok())
            .unwrap_or_default()
    }

    fn record_history_path(&self, target: &Path, cat: &DatasetCatalog) {
        let p_str = target.to_string_lossy().to_string();
        let label = target
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| p_str.clone());
        let matching: Vec<_> = cat
            .datasets
            .iter()
            .filter(|d| d.path == target || d.path.starts_with(target))
            .collect();
        let n_files = if matching.is_empty() { cat.datasets.len() } else { matching.len() };
        let total_rows: usize = if matching.is_empty() {
            cat.datasets.iter().map(|d| d.info.num_rows).sum()
        } else {
            matching.iter().map(|d| d.info.num_rows).sum()
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        let mut hist = self.history.write().unwrap();
        hist.retain(|h| !h.path.eq_ignore_ascii_case(&p_str));
        hist.insert(
            0,
            HistoryEntry {
                path: p_str,
                label,
                n_files,
                total_rows,
                last_opened_unix: now,
            },
        );
        hist.truncate(MAX_HISTORY);
        if let Ok(json) = serde_json::to_string_pretty(&*hist) {
            let _ = fs::write(&self.history_file, json);
        }
    }

    fn remove_history(&self, target_path: &str) {
        let mut hist = self.history.write().unwrap();
        hist.retain(|h| !h.path.eq_ignore_ascii_case(target_path));
        if let Ok(json) = serde_json::to_string_pretty(&*hist) {
            let _ = fs::write(&self.history_file, json);
        }
    }
}

#[derive(Serialize)]
struct DatasetsResp {
    root_path: String,
    datasets: Vec<DatasetInfo>,
    history: Vec<HistoryEntry>,
}

#[derive(Deserialize)]
struct RowsQuery {
    ds: String,
    page: Option<usize>,
    page_size: Option<usize>,
    q: Option<String>,
    tissue: Option<String>,
}

#[derive(Serialize)]
struct RowsResp {
    total: usize,
    page: usize,
    page_size: usize,
    items: Vec<RowMeta>,
}

#[derive(Deserialize)]
struct MaskQuery {
    mode: Option<String>,
}

#[derive(Deserialize)]
struct OpenReq {
    path: Option<String>,
    paths: Option<Vec<String>>,
    append: Option<bool>,
}

#[derive(Deserialize)]
struct DropQuery {
    append: Option<bool>,
}

#[derive(Deserialize)]
struct PickQuery {
    kind: Option<String>,
}

#[derive(Serialize)]
struct MaskMetaResp {
    n_nuclei: usize,
    width: u32,
    height: u32,
}

fn clean_path_str(s: &str) -> String {
    s.trim_matches(|c: char| {
        c.is_whitespace() || c == '"' || c == '\'' || c == '\u{feff}' || c == '\u{202a}' || c == '\u{202c}'
    })
    .to_string()
}

async fn index_handler() -> Html<&'static str> {
    Html(UI_HTML)
}

struct ClientEventStream {
    state: Arc<AppState>,
    interval: tokio::time::Interval,
    shutdown_rx: watch::Receiver<bool>,
    sent_hello: bool,
}

impl Drop for ClientEventStream {
    fn drop(&mut self) {
        self.state.on_client_disconnect();
    }
}

impl futures_core::Stream for ClientEventStream {
    type Item = Result<SseEvent, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if *self.shutdown_rx.borrow() {
            return Poll::Ready(None);
        }
        if !self.sent_hello {
            self.sent_hello = true;
            return Poll::Ready(Some(Ok(SseEvent::default().data("connected"))));
        }
        match self.interval.poll_tick(cx) {
            Poll::Ready(_) => {
                if *self.shutdown_rx.borrow() {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Ok(SseEvent::default().comment("ka"))))
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

async fn events_handler(State(st): State<Arc<AppState>>) -> Sse<ClientEventStream> {
    st.on_client_connect();
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let stream = ClientEventStream {
        shutdown_rx: st.shutdown_rx.clone(),
        state: st,
        interval,
        sent_hello: false,
    };
    Sse::new(stream)
}

async fn bye_handler() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn list_datasets(State(st): State<Arc<AppState>>) -> Json<DatasetsResp> {
    let cat_opt = st.catalog.read().unwrap().clone();
    let root = st.root_path.read().unwrap().clone().unwrap_or_default();
    let datasets = cat_opt
        .map(|c| c.datasets.iter().map(|d| d.info.clone()).collect())
        .unwrap_or_default();
    let history = st.history.read().unwrap().clone();
    Json(DatasetsResp {
        root_path: root,
        datasets,
        history,
    })
}

async fn open_path(State(st): State<Arc<AppState>>, Json(req): Json<OpenReq>) -> Response {
    let mut raw_list: Vec<String> = Vec::new();
    if let Some(ps) = req.paths {
        for p in ps {
            let c = clean_path_str(&p);
            if !c.is_empty() {
                raw_list.push(c);
            }
        }
    }
    if let Some(p) = req.path {
        let c = clean_path_str(&p);
        if !c.is_empty() {
            raw_list.push(c);
        }
    }
    if raw_list.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": "Path is empty"}))).into_response();
    }

    let pbs: Vec<PathBuf> = raw_list.iter().map(PathBuf::from).collect();
    let append = req.append.unwrap_or(false);
    let existing = if append { st.catalog.read().unwrap().clone() } else { None };
    let pbs_clone = pbs.clone();

    let res = tokio::task::spawn_blocking(move || {
        if append {
            DatasetCatalog::with_appended(existing.as_deref(), &pbs_clone)
        } else {
            DatasetCatalog::from_paths(&pbs_clone)
        }
    })
    .await;

    match res {
        Ok(Ok(cat)) => {
            let arc = Arc::new(cat);
            for pb in &pbs {
                st.record_history_path(pb, &arc);
            }
            let display_root = if pbs.len() == 1 {
                pbs[0].to_string_lossy().to_string()
            } else {
                format!("{} items ({} ...)", pbs.len(), pbs[0].file_name().unwrap_or_default().to_string_lossy())
            };
            *st.root_path.write().unwrap() = Some(display_root);
            *st.catalog.write().unwrap() = Some(arc);
            (StatusCode::OK, Json(serde_json::json!({"ok": true}))).into_response()
        }
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": e.to_string()}))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e.to_string()}))).into_response(),
    }
}

async fn delete_history_item(State(st): State<Arc<AppState>>, Json(req): Json<OpenReq>) -> Response {
    if let Some(p) = req.path {
        st.remove_history(&p);
    }
    Json(serde_json::json!({"ok": true})).into_response()
}

/// Native Windows file (multi-select!) or folder dialog returning exact local paths.
async fn pick_native_path(Query(q): Query<PickQuery>) -> Response {
    let is_folder = q.kind.as_deref() == Some("folder");
    let res = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<String>> {
        #[cfg(target_os = "windows")]
        {
            let ps_script = if is_folder {
                r#"Add-Type -AssemblyName System.Windows.Forms; $d = New-Object System.Windows.Forms.FolderBrowserDialog; $d.Description = 'Select folder containing Parquet files'; if ($d.ShowDialog() -eq 'OK') { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8; Write-Output $d.SelectedPath }"#
            } else {
                r#"Add-Type -AssemblyName System.Windows.Forms; $d = New-Object System.Windows.Forms.OpenFileDialog; $d.Multiselect = $true; $d.Filter = 'Parquet files (*.parquet)|*.parquet|All files (*.*)|*.*'; $d.Title = 'Select one or more Parquet files'; if ($d.ShowDialog() -eq 'OK') { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8; foreach ($f in $d.FileNames) { Write-Output $f } }"#
            };
            let out = std::process::Command::new("powershell")
                .args(["-NoProfile", "-STA", "-Command", ps_script])
                .output()?;
            let s = String::from_utf8_lossy(&out.stdout);
            let lines: Vec<String> = s
                .lines()
                .map(clean_path_str)
                .filter(|l| !l.is_empty())
                .collect();
            Ok(lines)
        }
        #[cfg(not(target_os = "windows"))]
        {
            let _ = is_folder;
            Ok(Vec::new())
        }
    })
    .await;

    match res {
        Ok(Ok(paths)) if !paths.is_empty() => Json(serde_json::json!({"paths": paths})).into_response(),
        Ok(Ok(_)) => Json(serde_json::json!({"cancelled": true})).into_response(),
        Ok(Err(e)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e.to_string()}))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e.to_string()}))).into_response(),
    }
}

/// Browser drag-and-drop: supports single OR multi-file batch drops (?append=true for files 2..N!).
async fn upload_dropped_parquet(
    State(st): State<Arc<AppState>>,
    Query(dq): Query<DropQuery>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": "Empty file"}))).into_response();
    }
    let raw_name = headers
        .get("x-file-name")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("dropped.parquet");
    let decoded_name = percent_decode(raw_name);
    let safe_name: String = decoded_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' { c } else { '_' })
        .collect();
    // Content fingerprint (len + head 64KB + tail 64KB) so same-named files from different folders
    // (e.g. monusac/train-00000.parquet + monuseg/train-00000.parquet) NEVER overwrite or collide!
    let fp = {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        body.len().hash(&mut h);
        body[..body.len().min(65536)].hash(&mut h);
        if body.len() > 65536 {
            body[body.len() - 65536..].hash(&mut h);
        }
        format!("{:08x}", (h.finish() & 0xffff_ffff) as u32)
    };
    let drop_dir = std::env::temp_dir().join("morphoview_drops").join(fp);
    let _ = fs::create_dir_all(&drop_dir);
    let dest = drop_dir.join(if safe_name.ends_with(".parquet") {
        safe_name
    } else {
        format!("{}.parquet", safe_name)
    });
    if !dest.exists() || fs::metadata(&dest).map(|m| m.len() as usize).unwrap_or(0) != body.len() {
        if let Err(e) = fs::write(&dest, &body) {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e.to_string()}))).into_response();
        }
    }
    let append = dq.append.unwrap_or(false);
    let existing = if append { st.catalog.read().unwrap().clone() } else { None };
    let dest_clone = dest.clone();
    let res = tokio::task::spawn_blocking(move || {
        if append {
            DatasetCatalog::with_appended(existing.as_deref(), &[dest_clone])
        } else {
            DatasetCatalog::from_path(&dest_clone)
        }
    })
    .await;

    match res {
        Ok(Ok(cat)) => {
            let n = cat.datasets.len();
            let arc = Arc::new(cat);
            *st.root_path.write().unwrap() = Some(if n == 1 {
                dest.to_string_lossy().to_string()
            } else {
                format!("{} dropped parquet files", n)
            });
            *st.catalog.write().unwrap() = Some(arc);
            (StatusCode::OK, Json(serde_json::json!({"ok": true, "n_datasets": n}))).into_response()
        }
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": e.to_string()}))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e.to_string()}))).into_response(),
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

async fn list_rows(State(st): State<Arc<AppState>>, Query(q): Query<RowsQuery>) -> Response {
    let Some(cat) = st.catalog.read().unwrap().clone() else {
        return Json(RowsResp { total: 0, page: 1, page_size: 48, items: Vec::new() }).into_response();
    };
    let Some(ds) = cat.by_id.get(&q.ds) else {
        return (StatusCode::NOT_FOUND, "Dataset not found").into_response();
    };
    let page = q.page.unwrap_or(1).max(1);
    let page_size = q.page_size.unwrap_or(48).clamp(1, 200);
    let needle = q.q.unwrap_or_default().trim().to_lowercase();
    let tis_filter: Option<i64> = q.tissue.as_deref().and_then(|s| s.trim().parse::<i64>().ok());

    let filtered: Vec<&RowMeta> = ds
        .rows
        .iter()
        .filter(|r| {
            if let Some(tf) = tis_filter {
                if r.tissue != Some(tf) {
                    return false;
                }
            }
            if !needle.is_empty() {
                let row_s = r.row.to_string();
                let hit = row_s.contains(&needle)
                    || r.id.as_deref().map(|s| s.to_lowercase().contains(&needle)).unwrap_or(false)
                    || r.patient.as_deref().map(|s| s.to_lowercase().contains(&needle)).unwrap_or(false)
                    || r.source_split.as_deref().map(|s| s.to_lowercase().contains(&needle)).unwrap_or(false);
                if !hit {
                    return false;
                }
            }
            true
        })
        .collect();

    let total = filtered.len();
    let start = (page - 1).saturating_mul(page_size);
    let items: Vec<RowMeta> = if start < total {
        filtered[start..(start + page_size).min(total)].iter().map(|&r| r.clone()).collect()
    } else {
        Vec::new()
    };

    Json(RowsResp { total, page, page_size, items }).into_response()
}

async fn get_image(
    State(st): State<Arc<AppState>>,
    AxumPath((ds_id, row)): AxumPath<(String, usize)>,
) -> Response {
    let ds = {
        let cat = st.catalog.read().unwrap();
        cat.as_ref().and_then(|c| c.by_id.get(&ds_id).cloned())
    };
    let Some(ds) = ds else {
        return (StatusCode::NOT_FOUND, "Dataset not found").into_response();
    };
    match tokio::task::spawn_blocking(move || ds.get_image_bytes(row)).await {
        Ok(Ok(bytes)) => {
            let ct = if bytes.starts_with(&[0xFF, 0xD8]) {
                "image/jpeg"
            } else {
                "image/png"
            };
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, ct),
                    (header::CACHE_CONTROL, "public, max-age=3600, immutable"),
                ],
                (*bytes).clone(),
            )
                .into_response()
        }
        Ok(Err(e)) => (StatusCode::NOT_FOUND, e.to_string()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn get_mask(
    State(st): State<Arc<AppState>>,
    AxumPath((ds_id, row)): AxumPath<(String, usize)>,
    Query(mq): Query<MaskQuery>,
) -> Response {
    let ds = {
        let cat = st.catalog.read().unwrap();
        cat.as_ref().and_then(|c| c.by_id.get(&ds_id).cloned())
    };
    let Some(ds) = ds else {
        return (StatusCode::NOT_FOUND, "Dataset not found").into_response();
    };
    let fill = mq.mode.as_deref() == Some("fill");
    match tokio::task::spawn_blocking(move || ds.get_rendered_masks(row)).await {
        Ok(Ok(m)) => {
            let png = if fill { m.fill_png } else { m.contour_png };
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "image/png"),
                    (header::CACHE_CONTROL, "public, max-age=3600, immutable"),
                ],
                (*png).clone(),
            )
                .into_response()
        }
        Ok(Err(e)) => (StatusCode::NOT_FOUND, e.to_string()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn get_mask_meta(
    State(st): State<Arc<AppState>>,
    AxumPath((ds_id, row)): AxumPath<(String, usize)>,
) -> Response {
    let ds = {
        let cat = st.catalog.read().unwrap();
        cat.as_ref().and_then(|c| c.by_id.get(&ds_id).cloned())
    };
    let Some(ds) = ds else {
        return (StatusCode::NOT_FOUND, "Dataset not found").into_response();
    };
    match tokio::task::spawn_blocking(move || ds.get_rendered_masks(row)).await {
        Ok(Ok(m)) => Json(MaskMetaResp {
            n_nuclei: m.n_nuclei,
            width: m.width,
            height: m.height,
        })
        .into_response(),
        Ok(Err(e)) => (StatusCode::NOT_FOUND, e.to_string()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn wait_for_os_signal() {
    #[cfg(windows)]
    {
        let mut c_break = tokio::signal::windows::ctrl_break().ok();
        let mut c_close = tokio::signal::windows::ctrl_close().ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("\n  [Signal] Ctrl+C received. Releasing port and exiting...");
            }
            _ = async {
                if let Some(ref mut s) = c_break {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                println!("\n  [Signal] Ctrl+Break received. Releasing port and exiting...");
            }
            _ = async {
                if let Some(ref mut s) = c_close {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                println!("\n  [Signal] Console window closed. Releasing port and exiting...");
            }
        }
    }
    #[cfg(not(windows))]
    {
        let _ = tokio::signal::ctrl_c().await;
        println!("\n  [Signal] Ctrl+C received. Releasing port and exiting...");
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut preferred_port: u16 = 10866;
    let mut no_open = false;
    let mut keep_alive = false;
    let mut idle_exit_secs: u64 = 10;
    let mut targets: Vec<PathBuf> = Vec::new();

    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--port" | "-p" => {
                if let Some(v) = args.next() {
                    preferred_port = v.parse().unwrap_or(10866);
                }
            }
            "--no-open" => no_open = true,
            "--keep-alive" => keep_alive = true,
            "--idle-exit-secs" => {
                if let Some(v) = args.next() {
                    idle_exit_secs = v.parse().unwrap_or(10).max(1);
                }
            }
            other => {
                let clean = clean_path_str(other);
                if !clean.is_empty() {
                    targets.push(PathBuf::from(clean));
                }
            }
        }
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let history_file = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.join("morphoview_history.json")))
        .unwrap_or_else(|| PathBuf::from("morphoview_history.json"));

    let history = AppState::load_history(&history_file);
    let state = Arc::new(AppState {
        history_file,
        root_path: RwLock::new(None),
        catalog: RwLock::new(None),
        history: RwLock::new(history),
        active_clients: AtomicUsize::new(0),
        has_connected: AtomicBool::new(false),
        zero_since: Mutex::new(None),
        shutdown_rx: shutdown_rx.clone(),
    });

    println!("==============================================================");
    println!("  MorphoView v1.0.1 (Pure Rust | GPL-3.0 | Offline)");
    println!("==============================================================");

    if !targets.is_empty() {
        let t0 = std::time::Instant::now();
        match DatasetCatalog::from_paths(&targets) {
            Ok(cat) => {
                let elapsed_ms = t0.elapsed().as_millis();
                println!("  Indexed {} parquet file(s) in {} ms", cat.datasets.len(), elapsed_ms);
                let arc = Arc::new(cat);
                for pb in &targets {
                    state.record_history_path(pb, &arc);
                }
                let display = if targets.len() == 1 {
                    targets[0].to_string_lossy().to_string()
                } else {
                    format!("{} items", targets.len())
                };
                *state.root_path.write().unwrap() = Some(display);
                *state.catalog.write().unwrap() = Some(arc);
            }
            Err(e) => eprintln!("  [WARN] Could not open inputs: {}", e),
        }
    } else {
        println!("  Ready! Drop one or more .parquet files onto the window/exe or pick from History.");
    }

    // Bind preferred port, or automatically fall back to the next free port (up to +50)
    let mut listener_opt = None;
    let mut bound_port = preferred_port;
    for offset in 0..=50u16 {
        let candidate = preferred_port.saturating_add(offset);
        let addr = SocketAddr::from(([127, 0, 0, 1], candidate));
        match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => {
                if offset > 0 {
                    println!("  [Port] {} is busy, automatically switched to {}", preferred_port, candidate);
                }
                bound_port = candidate;
                listener_opt = Some(l);
                break;
            }
            Err(_) => continue,
        }
    }
    let listener = listener_opt.ok_or_else(|| {
        anyhow::anyhow!(
            "Could not bind any port in range {}..={}",
            preferred_port,
            preferred_port.saturating_add(50)
        )
    })?;

    let app = Router::new()
        .route("/", get(index_handler))
        .route("/api/events", get(events_handler))
        .route("/api/bye", post(bye_handler))
        .route("/api/datasets", get(list_datasets))
        .route("/api/open", post(open_path))
        .route("/api/history", delete(delete_history_item))
        .route("/api/pick", get(pick_native_path))
        .route("/api/upload_drop", post(upload_dropped_parquet))
        .route("/api/rows", get(list_rows))
        .route("/api/image/:ds/:row", get(get_image))
        .route("/api/mask/:ds/:row", get(get_mask))
        .route("/api/mask_meta/:ds/:row", get(get_mask_meta))
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024 * 1024))
        .with_state(state.clone());

    let url = format!("http://127.0.0.1:{}", bound_port);
    if keep_alive {
        println!("  Serving at {}  (Keep-alive mode; press Ctrl+C or close window to stop)", url);
    } else {
        println!("  Serving at {}  (Auto-exits {}s after last browser tab closes, or Ctrl+C / close window)", url, idle_exit_secs);
    }

    if !no_open {
        let _ = std::process::Command::new("cmd").args(["/C", "start", "", &url]).spawn();
    }

    // Watchdog: auto-exit when all browser tabs stay closed for `idle_exit_secs` (default 10s)
    if !keep_alive {
        let wd_state = state.clone();
        let wd_tx = shutdown_tx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(250));
            let grace = Duration::from_secs(idle_exit_secs);
            loop {
                ticker.tick().await;
                if *wd_tx.borrow() {
                    break;
                }
                if wd_state.has_connected.load(Ordering::SeqCst)
                    && wd_state.active_clients.load(Ordering::SeqCst) == 0
                {
                    let expired = wd_state
                        .zero_since
                        .lock()
                        .unwrap()
                        .map(|t| t.elapsed() >= grace)
                        .unwrap_or(false);
                    if expired {
                        println!(
                            "  All browser tabs closed for {}s. Shutting down and releasing port {}...",
                            idle_exit_secs, bound_port
                        );
                        let _ = wd_tx.send(true);
                        break;
                    }
                }
            }
        });
    }

    // OS signal listener (Ctrl+C, Ctrl+Break, Windows console close)
    let sig_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        wait_for_os_signal().await;
        let _ = sig_tx.send(true);
    });

    let mut srv_rx = shutdown_rx.clone();
    let serve_fut = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = srv_rx.wait_for(|&v| v).await;
    });

    let mut force_rx = shutdown_rx.clone();
    tokio::select! {
        res = serve_fut => {
            res?;
        }
        _ = async {
            let _ = force_rx.wait_for(|&v| v).await;
            // Allow graceful close of open SSE connections, then guarantee fast port release
            tokio::time::sleep(Duration::from_millis(800)).await;
        } => {}
    }

    println!("  Stopped cleanly. Port {} released.", bound_port);
    Ok(())
}
