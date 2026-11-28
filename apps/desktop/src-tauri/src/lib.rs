use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tauri::Manager;

/// The sidecar log, shared by the spawn, the stderr copier and the watchdog.
static SIDECAR_LOG: OnceLock<Arc<Mutex<Option<std::fs::File>>>> = OnceLock::new();

fn sidecar_log() -> Arc<Mutex<Option<std::fs::File>>> {
    SIDECAR_LOG
        .get_or_init(|| Arc::new(Mutex::new(open_sidecar_log())))
        .clone()
}

#[cfg(target_os = "windows")]
use std::os::windows::process::CommandExt;

// Persistent in-process DuckDB engine (Phase 1): a loopback HTTP bridge the Node sidecar POSTs to.
mod duckdb_server;

struct SidecarState {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    reader: Option<BufReader<ChildStdout>>,
    /// How to start the sidecar again. Until 2026-11-28 a sidecar that died (out of memory on a large file) stayed
    /// dead: the app kept running, every read of the user's files timed out on the platform ("is the desktop agent
    /// running?"), and only quitting and reopening the app brought it back.
    launcher: Option<SidecarLauncher>,
    /// When it was restarted, for the backoff.
    restarts: Vec<Instant>,
    next_restart_at: Option<Instant>,
}

#[derive(Clone)]
struct SidecarLauncher {
    path: PathBuf,
    duckdb_port: Option<u16>,
}

/// Restarts within this window count toward the backoff.
const RESTART_WINDOW: Duration = Duration::from_secs(10 * 60);
/// The longest wait between restarts.
const RESTART_MAX_DELAY: Duration = Duration::from_secs(5 * 60);
/// The sidecar log is started afresh (the old one kept as .1) once it passes this size.
const SIDECAR_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// The sidecar's output, kept in ~/.universal-bi/sidecar.log: before 2026-11-28 it went only to the app's stderr,
/// which a desktop app has nowhere to write, so a crash left no trace.
fn sidecar_log_path() -> Option<PathBuf> {
    let home = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))?;
    let dir = PathBuf::from(home).join(".universal-bi");
    let _ = std::fs::create_dir_all(&dir);
    Some(dir.join("sidecar.log"))
}

fn open_sidecar_log() -> Option<std::fs::File> {
    let path = sidecar_log_path()?;
    if let Ok(meta) = std::fs::metadata(&path) {
        if meta.len() > SIDECAR_LOG_MAX_BYTES {
            let _ = std::fs::rename(&path, path.with_extension("log.1"));
        }
    }
    std::fs::OpenOptions::new().create(true).append(true).open(path).ok()
}

fn log_line(file: &Arc<Mutex<Option<std::fs::File>>>, line: &str) {
    eprintln!("{}", line);
    if let Ok(mut guard) = file.lock() {
        if let Some(f) = guard.as_mut() {
            let secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let _ = writeln!(f, "[{}] {}", secs, line);
        }
    }
}

/// Start the sidecar: stdio pipes for JSON-RPC, its stderr copied to the sidecar log.
fn spawn_sidecar(
    l: &SidecarLauncher,
    log: &Arc<Mutex<Option<std::fs::File>>>,
) -> Result<(Child, ChildStdin, BufReader<ChildStdout>), String> {
    // Phase 0 (2026-06-07): raise V8 heap from the default ~1.5GB to 2GB
    // so large file reads (50MB cap x parsing overhead = 200-400MB resident
    // peak for Excel / nested-JSON) don't OOM-kill the sidecar mid-upload.
    // SCOPE.md Phase 0 rationale: a 50MB Excel parses to ~800MB of in-memory
    // workbook objects; the historical default heap silently OOM'd around
    // 30-40MB Excel files. 2048MB gives ~5x headroom under the 50MB cap
    // and is well under any reasonable user's available system RAM.
    // (2026-11-28) The agent now loads a file whole only under the smaller of maxFileSize and heap/40
    // (load-limit.ts), so a raised maxFileSize can no longer push a file past this heap.
    let mut cmd = Command::new(&l.path);
    cmd.env("NODE_ENV", "production")
        .env("NODE_OPTIONS", "--max-old-space-size=2048")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    // Hand the in-process DuckDB engine's loopback port to the sidecar (Phase 1 bridge).
    if let Some(p) = l.duckdb_port {
        cmd.env("AGENT_DUCKDB_RPC_PORT", p.to_string());
    }

    // Enable the self-verify legs (Leg 1 JS-oracle / Leg 2 dirty-cast / Leg 3 realigner)
    // in the sidecar's query path (query-server.ts `selfVerifyOn`). WITHOUT this the
    // sidecar never runs the legs: the platform's self-verify shadow records every shape
    // verified=false, no shape ever proves, the big-file self-verify SERVE (incl. the
    // canonical "cost by vendor" projection) never engages, only the raw path. The legs are
    // still platform-gated: the sidecar runs them ONLY when the platform sends fullProfiles
    // (i.e. AGENT_DUCKDB_V2_SELFVERIFY_SHADOW/_ENABLED is on platform-side), so defaulting
    // this on here is safe. An explicit OS-env value overrides (set =false to disable).
    cmd.env(
        "AGENT_DUCKDB_V2_SELFVERIFY",
        std::env::var("AGENT_DUCKDB_V2_SELFVERIFY").unwrap_or_else(|_| "true".to_string()),
    );

    // Enable the in-process DuckDB engine fast-path for ANY file size (query-server.ts
    // `fastPathFlag`). REQUIRED for the self-verify legs to run on SUB-cap files: the legs
    // (selfVerifyStream) live INSIDE the engine fast-path block, which for a <maxFileSize
    // file is entered only when this flag is true (otherwise sizeOK=isLargeFile=false,
    // block skipped, Node load path, legs never run, verdict undefined). Verified live
    // 2026-06-16: with only SELFVERIFY set, sub-cap shadow verdicts stayed undefined; adding
    // this flag flipped clean cubes to verified=true (e.g. energy_readings) and correctly
    // declined dirty ones (employee_expenses dirtyCast=2). Also routes sub-cap aggregations
    // through the warm StoreRegistry engine (a large perf win: cost totals dropped
    // ~6-28s to ~2.4s in the same test). Serving stays platform-gated (proven-state +
    // SELFVERIFY_ENABLED); runViaRustEngine falls back to CLI/Node on any miss. OS-overridable.
    cmd.env(
        "AGENT_DUCKDB_ENGINE_FASTPATH",
        std::env::var("AGENT_DUCKDB_ENGINE_FASTPATH").unwrap_or_else(|_| "true".to_string()),
    );

    // On Windows, prevent the sidecar from opening a visible console window.
    // CREATE_NO_WINDOW = 0x08000000
    #[cfg(target_os = "windows")]
    cmd.creation_flags(0x08000000);

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("Failed to start sidecar at {:?}: {}", l.path, e))?;
    log_line(log, &format!("[Tauri] Sidecar started (pid: {})", child.id()));

    // Copy the sidecar's stderr to the app's stderr and the sidecar log.
    if let Some(stderr) = child.stderr.take() {
        let log = log.clone();
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines() {
                match line {
                    Ok(l) => log_line(&log, &format!("[Sidecar] {}", l)),
                    Err(_) => break,
                }
            }
        });
    }
    let stdin = child.stdin.take().ok_or("Sidecar has no stdin")?;
    let stdout = child.stdout.take().ok_or("Sidecar has no stdout")?;
    Ok((child, stdin, BufReader::new(stdout)))
}

/// The wait before the next restart: 5 s, doubling with each restart in the last 10 minutes, at most 5 minutes.
fn restart_delay(recent_restarts: usize) -> Duration {
    let doublings = (recent_restarts.max(1) - 1).min(6) as u32;
    Duration::from_secs(5)
        .saturating_mul(1u32 << doublings)
        .min(RESTART_MAX_DELAY)
}

/// If the sidecar has exited, start it again, no sooner than the backoff allows. Returns true when a sidecar is
/// running afterwards.
fn ensure_sidecar_running(sc: &mut SidecarState, log: &Arc<Mutex<Option<std::fs::File>>>) -> bool {
    if let Some(child) = sc.child.as_mut() {
        match child.try_wait() {
            Ok(None) => return true,
            Ok(Some(status)) => {
                log_line(log, &format!("[Tauri] Sidecar exited with status: {}", status));
            }
            Err(e) => {
                log_line(log, &format!("[Tauri] Failed to check sidecar status: {}", e));
                return true;
            }
        }
    }
    sc.child = None;
    sc.stdin = None;
    sc.reader = None;
    let launcher = match sc.launcher.clone() {
        Some(l) => l,
        None => return false,
    };
    let now = Instant::now();
    if let Some(at) = sc.next_restart_at {
        if now < at {
            return false;
        }
    }
    sc.restarts.retain(|t| now.duration_since(*t) < RESTART_WINDOW);
    match spawn_sidecar(&launcher, log) {
        Ok((child, stdin, reader)) => {
            sc.child = Some(child);
            sc.stdin = Some(stdin);
            sc.reader = Some(reader);
            sc.restarts.push(now);
            let n = sc.restarts.len();
            sc.next_restart_at = Some(now + restart_delay(n));
            log_line(
                log,
                &format!("[Tauri] Sidecar restarted ({} restart(s) in the last 10 minutes)", n),
            );
            true
        }
        Err(e) => {
            log_line(log, &format!("[Tauri] {}", e));
            sc.next_restart_at = Some(now + Duration::from_secs(30));
            false
        }
    }
}

#[tauri::command]
fn greet(name: &str) -> String {
    format!("Hello, {}! Universal BI Agent is running.", name)
}

/// Send a JSON-RPC request to the sidecar and return the response.
/// Uses async + spawn_blocking so it never freezes the WebView.
#[tauri::command]
async fn sidecar_rpc(
    method: String,
    params: serde_json::Value,
    id: u64,
    state: tauri::State<'_, Arc<Mutex<SidecarState>>>,
) -> Result<serde_json::Value, String> {
    let state = state.inner().clone();

    // Run blocking I/O on a separate thread so the WebView stays responsive
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = (|| -> Result<serde_json::Value, String> {
            let mut guard = state.lock().map_err(|e| e.to_string())?;
            let sc = &mut *guard;

            // A sidecar that has exited is started again (with backoff) before the request goes to it.
            if !ensure_sidecar_running(sc, &sidecar_log()) {
                return Err("Sidecar not running (it will be restarted shortly)".to_string());
            }

            let stdin = sc.stdin.as_mut().ok_or("No stdin")?;
            let reader = sc.reader.as_mut().ok_or("No stdout reader")?;

            // Build JSON-RPC request
            let request = serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            });

            let mut line = serde_json::to_string(&request).map_err(|e| e.to_string())?;
            line.push('\n');

            stdin.write_all(line.as_bytes()).map_err(|e| e.to_string())?;
            stdin.flush().map_err(|e| e.to_string())?;

            // Read response lines, skipping any notifications (messages without "id").
            //
            // Phase 3b (2026-06-08): chunked-response handling. When the sidecar
            // serializes a response result whose JSON > IPC_CHUNK_THRESHOLD_BYTES
            // (default 1MB), it sends a HEADER with `result._chunked: true,
            // chunkId, totalChunks, totalBytes` followed by N `chunk.frame`
            // notifications (no id). We reassemble inline here so the caller
            // gets a single resolved result.
            //
            // The sidecar emits header + frames CONTIGUOUSLY (no other
            // RPC's frames interleave) so we can switch into "collecting
            // chunks" mode as soon as we see the header and stay there
            // until done.
            loop {
                let mut response_line = String::new();
                match reader.read_line(&mut response_line) {
                    Ok(0) => {
                        return Err("Sidecar closed connection (EOF)".to_string());
                    }
                    Ok(_) => {}
                    Err(e) => {
                        return Err(format!("Read error: {}", e));
                    }
                }

                let trimmed = response_line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                let response: serde_json::Value =
                    serde_json::from_str(trimmed).map_err(|e| {
                        format!("Invalid JSON from sidecar: {} (raw: {:?})", e, trimmed)
                    })?;

                // Skip notifications (no "id" field) — these are events like event.ready
                if response.get("id").is_none() {
                    eprintln!("[Tauri] Skipping sidecar notification: {}", trimmed);
                    continue;
                }

                if let Some(error) = response.get("error") {
                    return Err(error.to_string());
                }

                let result = response.get("result").cloned().unwrap_or(serde_json::Value::Null);

                // Phase 3b: chunked-response handling. If the header signals
                // _chunked, read N chunk.frame notifications + reassemble.
                if let Some(chunked_flag) = result.get("_chunked") {
                    if chunked_flag.as_bool() == Some(true) {
                        let chunk_id = result
                            .get("chunkId")
                            .and_then(|v| v.as_str())
                            .ok_or("Chunked response missing chunkId")?
                            .to_string();
                        let total_chunks = result
                            .get("totalChunks")
                            .and_then(|v| v.as_u64())
                            .ok_or("Chunked response missing totalChunks")? as usize;
                        let total_bytes = result
                            .get("totalBytes")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0) as usize;

                        // Pre-allocate buffer to expected size. Frames append
                        // their data slices in order; final reassembled string
                        // is parsed once at the end.
                        let mut buf = String::with_capacity(total_bytes);
                        let mut received_frames = 0usize;

                        while received_frames < total_chunks {
                            let mut frame_line = String::new();
                            match reader.read_line(&mut frame_line) {
                                Ok(0) => {
                                    return Err(format!(
                                        "Sidecar closed connection during chunked transfer (chunkId={}, {}/{} frames)",
                                        chunk_id, received_frames, total_chunks
                                    ));
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    return Err(format!("Read error during chunked transfer: {}", e));
                                }
                            }
                            let frame_trimmed = frame_line.trim();
                            if frame_trimmed.is_empty() {
                                continue;
                            }
                            let frame: serde_json::Value =
                                serde_json::from_str(frame_trimmed).map_err(|e| {
                                    format!(
                                        "Invalid JSON in chunk frame: {} (raw: {:?})",
                                        e, frame_trimmed
                                    )
                                })?;
                            // Only accept chunk.frame notifications matching our
                            // chunkId. Anything else (event.fileChanged etc.)
                            // mid-transfer is skipped — sidecar contract says
                            // chunks ship contiguously, but log unexpected
                            // interleaves for debugging.
                            let method = frame.get("method").and_then(|v| v.as_str()).unwrap_or("");
                            if method != "chunk.frame" {
                                eprintln!(
                                    "[Tauri] Unexpected non-chunk message mid-chunked-transfer (chunkId={}): {}",
                                    chunk_id, frame_trimmed
                                );
                                continue;
                            }
                            let params = frame.get("params").ok_or("chunk.frame missing params")?;
                            let frame_chunk_id = params
                                .get("chunkId")
                                .and_then(|v| v.as_str())
                                .unwrap_or("");
                            if frame_chunk_id != chunk_id {
                                eprintln!(
                                    "[Tauri] chunk.frame for wrong chunkId (expected {}, got {})",
                                    chunk_id, frame_chunk_id
                                );
                                continue;
                            }
                            let data = params
                                .get("data")
                                .and_then(|v| v.as_str())
                                .ok_or("chunk.frame missing data")?;
                            buf.push_str(data);
                            received_frames += 1;
                        }

                        // Reassemble — parse the concatenated payload as the
                        // ORIGINAL result JSON. Caller sees a normal result,
                        // no awareness of the chunking transport.
                        let reassembled: serde_json::Value =
                            serde_json::from_str(&buf).map_err(|e| {
                                format!(
                                    "Failed to parse reassembled chunked response (chunkId={}, bytes={}): {}",
                                    chunk_id,
                                    buf.len(),
                                    e
                                )
                            })?;
                        return Ok(reassembled);
                    }
                }

                return Ok(result);
            }
        })();
        let _ = tx.send(result);
    });

    // Wait for the thread to complete (non-blocking to the WebView)
    rx.recv().map_err(|_| "Sidecar RPC thread died".to_string())?
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_shell::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_deep_link::init())
        .setup(|app| {
            let window = app.get_webview_window("main").unwrap();
            window.set_title("Universal BI Agent").unwrap();

            // Register deep link scheme for dev mode
            #[cfg(any(target_os = "linux", all(debug_assertions, windows)))]
            {
                use tauri_plugin_deep_link::DeepLinkExt;
                let _ = app.deep_link().register_all();
            }

            // Resolve sidecar binary path
            let resource_dir = app.path().resource_dir()
                .expect("Failed to get resource dir");

            let ext = if cfg!(target_os = "windows") { ".exe" } else { "" };
            let target_triple = if cfg!(target_os = "windows") {
                "x86_64-pc-windows-msvc"
            } else if cfg!(target_os = "macos") && cfg!(target_arch = "aarch64") {
                "aarch64-apple-darwin"
            } else if cfg!(target_os = "macos") {
                "x86_64-apple-darwin"
            } else {
                "x86_64-unknown-linux-gnu"
            };

            // Try multiple paths in order:
            // 1. Production (Tauri strips target triple): {resource}/binaries/sidecar[.exe]
            // 2. Root resource dir: {resource}/sidecar[.exe]
            // 3. Dev mode (with target triple): {resource}/binaries/sidecar-{triple}[.exe]
            let candidates = vec![
                resource_dir.join("binaries").join(format!("universal-bi-sidecar{}", ext)),
                resource_dir.join(format!("universal-bi-sidecar{}", ext)),
                resource_dir.join("binaries").join(format!("universal-bi-sidecar-{}{}", target_triple, ext)),
            ];

            eprintln!("[Tauri] Resource dir: {:?}", resource_dir);
            for (i, p) in candidates.iter().enumerate() {
                eprintln!("[Tauri] Candidate {}: {:?} (exists: {})", i, p, p.exists());
            }

            let sidecar_path = candidates.iter()
                .find(|p| p.exists())
                .cloned()
                .unwrap_or_else(|| candidates[0].clone());

            eprintln!("[Tauri] Starting sidecar: {:?}", sidecar_path);

            // Start the in-process DuckDB loopback engine (persistent-DuckDB Phase 1) BEFORE the
            // sidecar so we can hand it the port. On any failure the sidecar simply won't receive
            // AGENT_DUCKDB_RPC_PORT and transparently falls back to the DuckDB CLI / raw path.
            let duckdb_port: Option<u16> = match duckdb_server::start() {
                Ok(p) => {
                    eprintln!("[Tauri] DuckDB engine on 127.0.0.1:{}", p);
                    Some(p)
                }
                Err(e) => {
                    eprintln!("[Tauri] DuckDB engine failed to start (sidecar will use CLI/raw): {}", e);
                    None
                }
            };

            // Spawn the sidecar (spawn_sidecar), and a watchdog that starts it again if it exits: the read server and
            // the platform relay live in it, so a dead sidecar means no reads of the user's files, UI open or not.
            let launcher = SidecarLauncher { path: sidecar_path.clone(), duckdb_port };
            let log = sidecar_log();
            let mut state = SidecarState {
                child: None,
                stdin: None,
                reader: None,
                launcher: Some(launcher.clone()),
                restarts: Vec::new(),
                next_restart_at: None,
            };
            match spawn_sidecar(&launcher, &log) {
                Ok((child, stdin, reader)) => {
                    state.child = Some(child);
                    state.stdin = Some(stdin);
                    state.reader = Some(reader);
                }
                Err(e) => {
                    // Start without sidecar: the UI still works, and the watchdog keeps trying.
                    log_line(&log, &format!("[Tauri] {}", e));
                    log_line(&log, &format!("[Tauri] Path tried: {:?}", sidecar_path));
                    state.next_restart_at = Some(Instant::now() + Duration::from_secs(30));
                }
            }
            let shared = Arc::new(Mutex::new(state));
            app.manage(shared.clone());
            std::thread::spawn(move || loop {
                std::thread::sleep(Duration::from_secs(5));
                if let Ok(mut guard) = shared.lock() {
                    let _ = ensure_sidecar_running(&mut guard, &sidecar_log());
                }
            });

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![greet, sidecar_rpc])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
