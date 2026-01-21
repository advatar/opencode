use std::convert::Infallible;
use std::ffi::OsStr;
use std::fs;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_stream::stream;
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::sse::{Event, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Json;
use axum::Router;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use clap::Parser;
use directories::BaseDirs;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::process::Command;
use tokio::sync::Mutex;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const OPENAPI_JSON: &str = include_str!("../../sdk/openapi.json");

const DOC_HTML: &str = r#"<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <title>OpenCode OpenAPI</title>
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <style>
      body { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace; padding: 24px; }
      h1 { font-size: 20px; margin: 0 0 12px; }
      pre { white-space: pre-wrap; word-break: break-word; background: #f4f4f4; padding: 16px; border-radius: 8px; }
      .meta { color: #555; margin-bottom: 16px; }
    </style>
  </head>
  <body>
    <h1>OpenCode OpenAPI 3.1</h1>
    <div class="meta">GET /openapi.json</div>
    <pre id="spec">Loading...</pre>
    <script>
      fetch("/openapi.json")
        .then((res) => res.text())
        .then((text) => {
          document.getElementById("spec").textContent = text;
        })
        .catch((err) => {
          document.getElementById("spec").textContent = String(err);
        });
    </script>
  </body>
</html>
"#;

#[derive(Parser, Debug)]
#[command(name = "opencode-server-rs")]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    hostname: String,
    #[arg(long, default_value_t = 4096)]
    port: u16,
    #[arg(long)]
    cors: Vec<String>,
}

#[derive(Clone, Debug)]
struct AuthConfig {
    username: String,
    password: String,
}

#[derive(Clone, Debug)]
struct AppState {
    auth: Option<AuthConfig>,
    paths: AppPaths,
    default_directory: PathBuf,
    storage: Storage,
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
struct AppPaths {
    home: PathBuf,
    data: PathBuf,
    cache: PathBuf,
    config: PathBuf,
    state: PathBuf,
    bin: PathBuf,
    log: PathBuf,
}

#[derive(Clone, Debug)]
struct Storage {
    root: PathBuf,
    lock: Arc<Mutex<()>>,
}

#[derive(Debug)]
#[allow(dead_code)]
enum StorageError {
    Io(std::io::Error),
    Json(serde_json::Error),
}

impl From<std::io::Error> for StorageError {
    fn from(err: std::io::Error) -> Self {
        StorageError::Io(err)
    }
}

impl From<serde_json::Error> for StorageError {
    fn from(err: serde_json::Error) -> Self {
        StorageError::Json(err)
    }
}

impl Storage {
    fn new(root: PathBuf) -> Self {
        Storage {
            root,
            lock: Arc::new(Mutex::new(())),
        }
    }

    async fn read_json<T>(&self, key: &[&str]) -> Result<Option<T>, StorageError>
    where
        T: for<'de> Deserialize<'de>,
    {
        let path = self.key_path(key);
        let text = match tokio::fs::read_to_string(&path).await {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(StorageError::Io(err)),
        };
        let value = serde_json::from_str(&text)?;
        Ok(Some(value))
    }

    async fn write_json<T>(&self, key: &[&str], value: &T) -> Result<(), StorageError>
    where
        T: Serialize,
    {
        let path = self.key_path(key);
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let _guard = self.lock.lock().await;
        let data = serde_json::to_string_pretty(value)?;
        tokio::fs::write(&path, data).await?;
        Ok(())
    }

    async fn list_keys(&self, prefix: &[&str]) -> Result<Vec<Vec<String>>, StorageError> {
        let mut dir = self.root.clone();
        for part in prefix {
            dir.push(part);
        }
        let metadata = tokio::fs::metadata(&dir).await;
        if let Err(err) = metadata {
            if err.kind() == std::io::ErrorKind::NotFound {
                return Ok(Vec::new());
            }
            return Err(StorageError::Io(err));
        }
        let mut stack = vec![dir];
        let mut keys = Vec::new();
        while let Some(current) = stack.pop() {
            let mut entries = tokio::fs::read_dir(&current).await?;
            while let Some(entry) = entries.next_entry().await? {
                let file_type = entry.file_type().await?;
                let path = entry.path();
                if file_type.is_dir() {
                    stack.push(path);
                    continue;
                }
                if file_type.is_file() && path.extension() == Some(OsStr::new("json")) {
                    if let Ok(rel) = path.strip_prefix(&self.root) {
                        let mut parts: Vec<String> = rel
                            .components()
                            .map(|part| part.as_os_str().to_string_lossy().into_owned())
                            .collect();
                        if let Some(last) = parts.last_mut() {
                            if let Some(stripped) = last.strip_suffix(".json") {
                                *last = stripped.to_string();
                            }
                        }
                        keys.push(parts);
                    }
                }
            }
        }
        keys.sort();
        Ok(keys)
    }

    fn key_path(&self, key: &[&str]) -> PathBuf {
        let mut path = self.root.clone();
        for part in key {
            path.push(part);
        }
        path.set_extension("json");
        path
    }
}

#[derive(Serialize)]
struct Health {
    healthy: bool,
    version: String,
}

#[derive(Deserialize, Default)]
struct DirectoryQuery {
    directory: Option<String>,
}

#[derive(Serialize)]
struct PathInfo {
    home: String,
    state: String,
    config: String,
    worktree: String,
    directory: String,
}

#[derive(Serialize)]
struct VcsInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    branch: Option<String>,
}

#[derive(Deserialize)]
struct SessionListQuery {
    directory: Option<String>,
    roots: Option<bool>,
    start: Option<i64>,
    search: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct SessionCreateRequest {
    #[serde(rename = "parentID")]
    parent_id: Option<String>,
    title: Option<String>,
    permission: Option<Value>,
}

#[derive(Deserialize)]
struct SessionUpdateTime {
    archived: Option<i64>,
}

#[derive(Deserialize)]
struct SessionUpdateRequest {
    title: Option<String>,
    time: Option<SessionUpdateTime>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct SessionTime {
    created: i64,
    updated: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    compacting: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archived: Option<i64>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct SessionSummary {
    additions: i64,
    deletions: i64,
    files: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    diffs: Option<Vec<Value>>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct SessionShare {
    url: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct SessionInfo {
    id: String,
    slug: String,
    #[serde(rename = "projectID")]
    project_id: String,
    directory: String,
    #[serde(rename = "parentID", skip_serializing_if = "Option::is_none")]
    parent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<SessionSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    share: Option<SessionShare>,
    title: String,
    version: String,
    time: SessionTime,
    #[serde(skip_serializing_if = "Option::is_none")]
    permission: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revert: Option<Value>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct ProjectTime {
    created: i64,
    updated: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    initialized: Option<i64>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct ProjectIcon {
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", rename = "override")]
    override_field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    color: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct ProjectInfo {
    id: String,
    worktree: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    vcs: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    icon: Option<ProjectIcon>,
    time: ProjectTime,
    sandboxes: Vec<String>,
}

#[derive(Clone, Debug)]
struct RequestContext {
    directory: PathBuf,
    worktree: PathBuf,
}

#[derive(Serialize)]
struct NotImplemented {
    error: &'static str,
    path: String,
}

#[derive(Copy, Clone)]
enum SseKind {
    Server,
    Global,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let args = Args::parse();
    let auth = auth_from_env();
    let paths = build_paths();
    let default_directory = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let storage = Storage::new(paths.data.join("storage"));
    let state = AppState {
        auth,
        paths,
        default_directory,
        storage,
    };
    let cors_layer = build_cors(&args.cors);

    let app = Router::new()
        .route("/global/health", get(global_health))
        .route("/global/event", get(global_event))
        .route("/event", get(server_event))
        .route("/doc", get(openapi_doc))
        .route("/openapi.json", get(openapi_json))
        .route("/config", get(config_get).patch(config_update))
        .route("/config/providers", get(config_providers))
        .route("/project", get(project_list))
        .route("/project/current", get(project_current))
        .route("/instance/dispose", post(instance_dispose))
        .route("/path", get(path_info))
        .route("/vcs", get(vcs_info))
        .route("/provider", get(provider_list))
        .route("/provider/auth", get(provider_auth))
        .route("/provider/:provider_id/oauth/authorize", post(provider_oauth_authorize))
        .route("/provider/:provider_id/oauth/callback", post(provider_oauth_callback))
        .route("/session", get(session_list).post(session_create))
        .route("/session/status", get(session_status))
        .route(
            "/session/:session_id",
            get(session_get).patch(session_update).delete(session_delete),
        )
        .route("/session/:session_id/children", get(session_children))
        .route("/session/:session_id/message", get(session_messages))
        .layer(TraceLayer::new_for_http())
        .layer(cors_layer)
        .layer(axum::middleware::from_fn_with_state(state.clone(), basic_auth))
        .with_state(state)
        .fallback(not_implemented);

    let addr: SocketAddr = format!("{}:{}", args.hostname, args.port).parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;

    if let Ok(port_file) = std::env::var("OPENCODE_RUST_PORT_FILE") {
        if let Err(err) = fs::write(&port_file, local_addr.port().to_string()) {
            warn!(error = %err, "failed to write rust server port file");
        }
    }

    info!(%local_addr, "opencode rust server listening");

    axum::serve(listener, app).await?;
    Ok(())
}

fn auth_from_env() -> Option<AuthConfig> {
    let password = std::env::var("OPENCODE_SERVER_PASSWORD").ok()?;
    let username = std::env::var("OPENCODE_SERVER_USERNAME").unwrap_or_else(|_| "opencode".to_string());
    Some(AuthConfig { username, password })
}

fn build_paths() -> AppPaths {
    let base_dirs = BaseDirs::new();
    let home = std::env::var("OPENCODE_TEST_HOME")
        .ok()
        .map(PathBuf::from)
        .or_else(|| base_dirs.as_ref().map(|dirs| dirs.home_dir().to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."));

    let data = base_dirs
        .as_ref()
        .map(|dirs| dirs.data_dir().to_path_buf())
        .unwrap_or_else(|| home.join(".local/share"))
        .join("opencode");
    let cache = base_dirs
        .as_ref()
        .map(|dirs| dirs.cache_dir().to_path_buf())
        .unwrap_or_else(|| home.join(".cache"))
        .join("opencode");
    let config = base_dirs
        .as_ref()
        .map(|dirs| dirs.config_dir().to_path_buf())
        .unwrap_or_else(|| home.join(".config"))
        .join("opencode");
    let state = base_dirs
        .as_ref()
        .and_then(|dirs| dirs.state_dir().map(|dir| dir.to_path_buf()))
        .unwrap_or_else(|| home.join(".local/state"))
        .join("opencode");
    let bin = data.join("bin");
    let log = data.join("log");

    AppPaths {
        home,
        data,
        cache,
        config,
        state,
        bin,
        log,
    }
}

fn build_cors(cors_whitelist: &[String]) -> CorsLayer {
    let whitelist: Vec<String> = cors_whitelist.iter().cloned().collect();
    CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([CONTENT_TYPE, AUTHORIZATION])
        .allow_origin(AllowOrigin::predicate(move |origin, _| {
            is_allowed_origin(origin, &whitelist)
        }))
}

fn is_allowed_origin(origin: &HeaderValue, whitelist: &[String]) -> bool {
    let Ok(origin_str) = origin.to_str() else {
        return false;
    };
    if origin_str.starts_with("http://localhost:") || origin_str.starts_with("http://127.0.0.1:") {
        return true;
    }
    if origin_str == "tauri://localhost" || origin_str == "http://tauri.localhost" {
        return true;
    }
    if is_opencode_origin(origin_str) {
        return true;
    }
    whitelist.iter().any(|entry| entry == origin_str)
}

fn is_opencode_origin(origin: &str) -> bool {
    if !origin.starts_with("https://") {
        return false;
    }
    let host = origin.trim_start_matches("https://");
    if host == "opencode.ai" {
        return true;
    }
    host.ends_with(".opencode.ai")
}

async fn basic_auth(State(state): State<AppState>, req: Request<Body>, next: Next) -> Response {
    let Some(auth) = &state.auth else {
        return next.run(req).await;
    };
    if let Some(value) = req.headers().get(AUTHORIZATION) {
        if let Some((username, password)) = parse_basic_auth(value) {
            if username == auth.username && password == auth.password {
                return next.run(req).await;
            }
        }
    }
    warn!("unauthorized request");
    let mut response = StatusCode::UNAUTHORIZED.into_response();
    response
        .headers_mut()
        .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Basic"));
    response
}

fn parse_basic_auth(value: &HeaderValue) -> Option<(String, String)> {
    let header = value.to_str().ok()?;
    let header = header.strip_prefix("Basic ")?;
    let decoded = STANDARD.decode(header).ok()?;
    let decoded = String::from_utf8(decoded).ok()?;
    let mut parts = decoded.splitn(2, ':');
    let username = parts.next()?.to_string();
    let password = parts.next()?.to_string();
    Some((username, password))
}

async fn global_health() -> impl IntoResponse {
    let response = Health {
        healthy: true,
        version: opencode_version(),
    };
    Json(response)
}

async fn openapi_json() -> impl IntoResponse {
    (StatusCode::OK, [("Content-Type", "application/json")], OPENAPI_JSON)
}

async fn openapi_doc() -> impl IntoResponse {
    Html(DOC_HTML)
}

async fn config_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let value = load_config(&state, &ctx.directory).await;
    Json(value)
}

async fn config_update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
    Json(update): Json<Value>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let path = ctx.directory.join("config.json");
    let existing = read_json_file(&path)
        .await
        .unwrap_or_else(|_| None)
        .unwrap_or_else(|| json!({}));
    let merged = merge_json(existing, update);
    if let Err(err) = write_json_file(&path, &merged).await {
        warn!("failed to write config file: {err:?}");
    }
    Json(merged)
}

async fn config_providers(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let config = load_config(&state, &ctx.directory).await;
    let providers = providers_from_models(&state, &config).await;
    let default_map = default_models_map(&providers);
    Json(json!({
        "providers": providers,
        "default": default_map,
    }))
}

async fn project_list(State(state): State<AppState>) -> impl IntoResponse {
    let keys = state
        .storage
        .list_keys(&["project"])
        .await
        .unwrap_or_default();
    let mut projects = Vec::new();
    for key in keys {
        let refs = key.iter().map(|part| part.as_str()).collect::<Vec<_>>();
        if let Ok(Some(project)) = state.storage.read_json::<ProjectInfo>(&refs).await {
            projects.push(project);
        }
    }
    Json(projects)
}

async fn project_current(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let now = now_millis();
    let project_id = resolve_project_id(&ctx).await;
    let storage_key = ["project", project_id.as_str()];
    let mut entry = state
        .storage
        .read_json::<ProjectInfo>(&storage_key)
        .await
        .unwrap_or_default()
        .unwrap_or_else(|| build_project(&ctx, now, project_id.clone()));
    entry.time.updated = now;
    if ctx.worktree.to_string_lossy() != "/" && ctx.directory != ctx.worktree {
        let sandbox = ctx.directory.to_string_lossy().into_owned();
        if !entry.sandboxes.contains(&sandbox) {
            entry.sandboxes.push(sandbox);
        }
    }
    if let Err(err) = state.storage.write_json(&storage_key, &entry).await {
        warn!("failed to persist project: {err:?}");
    }
    Json(entry)
}

async fn instance_dispose(
    State(_state): State<AppState>,
    _headers: HeaderMap,
    Query(_query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    Json(true)
}

async fn path_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let response = PathInfo {
        home: state.paths.home.to_string_lossy().into_owned(),
        state: state.paths.state.to_string_lossy().into_owned(),
        config: state.paths.config.to_string_lossy().into_owned(),
        worktree: ctx.worktree.to_string_lossy().into_owned(),
        directory: ctx.directory.to_string_lossy().into_owned(),
    };
    Json(response)
}

async fn vcs_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let branch = detect_branch(&ctx.worktree).await;
    Json(VcsInfo { branch })
}

async fn provider_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let config = load_config(&state, &ctx.directory).await;
    let providers = providers_from_models(&state, &config).await;
    let default_map = default_models_map(&providers);
    let connected = connected_providers(&config);
    Json(json!({
        "all": providers,
        "default": default_map,
        "connected": connected,
    }))
}

async fn provider_auth() -> impl IntoResponse {
    Json(json!({}))
}

async fn provider_oauth_authorize(AxumPath(_provider_id): AxumPath<String>) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, Json(json!({ "error": "oauth not implemented" })))
}

async fn provider_oauth_callback(AxumPath(_provider_id): AxumPath<String>) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, Json(json!({ "error": "oauth not implemented" })))
}

async fn session_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SessionListQuery>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &DirectoryQuery { directory: query.directory.clone() }).await;
    let project_id = resolve_project_id(&ctx).await;
    let keys = state
        .storage
        .list_keys(&["session", project_id.as_str()])
        .await
        .unwrap_or_default();
    let mut sessions = Vec::new();
    let term = query.search.as_ref().map(|s| s.to_lowercase());
    for key in keys {
        let refs = key.iter().map(|part| part.as_str()).collect::<Vec<_>>();
        let Ok(Some(session)) = state.storage.read_json::<SessionInfo>(&refs).await else {
            continue;
        };
        if let Some(ref dir) = query.directory {
            if session.directory != *dir {
                continue;
            }
        }
        if query.roots.unwrap_or(false) && session.parent_id.is_some() {
            continue;
        }
        if let Some(start) = query.start {
            if session.time.updated < start {
                continue;
            }
        }
        if let Some(ref term) = term {
            if !session.title.to_lowercase().contains(term) {
                continue;
            }
        }
        sessions.push(session);
        if let Some(limit) = query.limit {
            if sessions.len() >= limit {
                break;
            }
        }
    }
    Json(sessions)
}

async fn session_status() -> impl IntoResponse {
    Json(json!({}))
}

async fn session_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
    AxumPath(session_id): AxumPath<String>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let project_id = resolve_project_id(&ctx).await;
    let key = ["session", project_id.as_str(), session_id.as_str()];
    match state.storage.read_json::<SessionInfo>(&key).await {
        Ok(Some(session)) => Json(session).into_response(),
        _ => (StatusCode::NOT_FOUND, Json(json!({ "error": "session not found" }))).into_response(),
    }
}

async fn session_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
    Json(body): Json<Option<SessionCreateRequest>>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let project_id = resolve_project_id(&ctx).await;
    let now = now_millis();
    let session_id = ulid::Ulid::new().to_string();
    let title = body
        .as_ref()
        .and_then(|req| req.title.clone())
        .unwrap_or_else(|| format!("New session - {}", chrono_now_iso()));
    let session = SessionInfo {
        id: session_id.clone(),
        slug: format!("session-{}", session_id),
        project_id: project_id.clone(),
        directory: ctx.directory.to_string_lossy().into_owned(),
        parent_id: body.as_ref().and_then(|req| req.parent_id.clone()),
        summary: None,
        share: None,
        title,
        version: opencode_version(),
        time: SessionTime {
            created: now,
            updated: now,
            compacting: None,
            archived: None,
        },
        permission: body.and_then(|req| req.permission),
        revert: None,
    };
    let key = ["session", project_id.as_str(), session_id.as_str()];
    if let Err(err) = state.storage.write_json(&key, &session).await {
        warn!("failed to write session: {err:?}");
    }
    Json(session)
}

async fn session_update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
    AxumPath(session_id): AxumPath<String>,
    Json(body): Json<SessionUpdateRequest>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let project_id = resolve_project_id(&ctx).await;
    let key = ["session", project_id.as_str(), session_id.as_str()];
    let mut session = match state.storage.read_json::<SessionInfo>(&key).await {
        Ok(Some(session)) => session,
        _ => {
            return (StatusCode::NOT_FOUND, Json(json!({ "error": "session not found" }))).into_response();
        }
    };
    if let Some(title) = body.title {
        session.title = title;
    }
    if let Some(time) = body.time {
        if let Some(archived) = time.archived {
            session.time.archived = Some(archived);
        }
    }
    session.time.updated = now_millis();
    if let Err(err) = state.storage.write_json(&key, &session).await {
        warn!("failed to update session: {err:?}");
    }
    Json(session).into_response()
}

async fn session_delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
    AxumPath(session_id): AxumPath<String>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let project_id = resolve_project_id(&ctx).await;
    let path = state
        .storage
        .key_path(&["session", project_id.as_str(), session_id.as_str()]);
    let _ = tokio::fs::remove_file(path).await;
    Json(true)
}

async fn session_children(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
    AxumPath(session_id): AxumPath<String>,
) -> impl IntoResponse {
    let ctx = resolve_context(&state, &headers, &query).await;
    let project_id = resolve_project_id(&ctx).await;
    let keys = state
        .storage
        .list_keys(&["session", project_id.as_str()])
        .await
        .unwrap_or_default();
    let mut children = Vec::new();
    for key in keys {
        let refs = key.iter().map(|part| part.as_str()).collect::<Vec<_>>();
        let Ok(Some(session)) = state.storage.read_json::<SessionInfo>(&refs).await else {
            continue;
        };
        if session.parent_id.as_deref() == Some(session_id.as_str()) {
            children.push(session);
        }
    }
    Json(children)
}

async fn session_messages(
    State(_state): State<AppState>,
    headers: HeaderMap,
    Query(_query): Query<DirectoryQuery>,
    AxumPath(_session_id): AxumPath<String>,
) -> impl IntoResponse {
    let _ = headers;
    Json(Vec::<Value>::new())
}

async fn server_event() -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    sse_stream(SseKind::Server)
}

async fn global_event() -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    sse_stream(SseKind::Global)
}

fn sse_stream(kind: SseKind) -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    let stream = stream! {
        yield Ok(Event::default().data(sse_payload(kind, "server.connected")));
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            yield Ok(Event::default().data(sse_payload(kind, "server.heartbeat")));
        }
    };
    Sse::new(stream)
}

fn sse_payload(kind: SseKind, event_type: &str) -> String {
    let payload = json!({
        "type": event_type,
        "properties": {},
    });
    match kind {
        SseKind::Server => payload.to_string(),
        SseKind::Global => json!({ "payload": payload }).to_string(),
    }
}

fn opencode_version() -> String {
    std::env::var("OPENCODE_VERSION").unwrap_or_else(|_| "local".to_string())
}

async fn resolve_context(state: &AppState, headers: &HeaderMap, query: &DirectoryQuery) -> RequestContext {
    let directory = resolve_directory(state, headers, query);
    let worktree = detect_worktree(&directory).await;
    RequestContext { directory, worktree }
}

fn resolve_directory(state: &AppState, headers: &HeaderMap, query: &DirectoryQuery) -> PathBuf {
    let raw = query
        .directory
        .as_deref()
        .or_else(|| headers.get("x-opencode-directory").and_then(|value| value.to_str().ok()));
    let decoded = raw
        .map(decode_directory)
        .filter(|value| !value.trim().is_empty());
    decoded
        .map(PathBuf::from)
        .unwrap_or_else(|| state.default_directory.clone())
}

fn decode_directory(raw: &str) -> String {
    percent_decode_str(raw)
        .decode_utf8()
        .map(|value| value.into_owned())
        .unwrap_or_else(|_| raw.to_string())
}

async fn read_json_file(path: &Path) -> Result<Option<Value>, StorageError> {
    let text = match tokio::fs::read_to_string(path).await {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(StorageError::Io(err)),
    };
    let value = serde_json::from_str(&text)?;
    Ok(Some(value))
}

async fn write_json_file(path: &Path, value: &Value) -> Result<(), StorageError> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let data = serde_json::to_string_pretty(value)?;
    tokio::fs::write(path, data).await?;
    Ok(())
}

async fn resolve_project_id(ctx: &RequestContext) -> String {
    if ctx.worktree.to_string_lossy() == "/" {
        return "global".to_string();
    }
    if let Some(id) = project_id_from_git(&ctx.worktree).await {
        return id;
    }
    hash_path(&ctx.worktree)
}

async fn project_id_from_git(worktree: &Path) -> Option<String> {
    let output = Command::new("git")
        .args(["rev-list", "--max-parents=0", "--all"])
        .current_dir(worktree)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let mut roots: Vec<String> = String::from_utf8_lossy(&output.stdout)
        .split('\n')
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        })
        .collect();
    roots.sort();
    roots.into_iter().next()
}

fn hash_path(path: &Path) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.to_string_lossy().hash(&mut hasher);
    format!("{:x}", hasher.finish())
}

fn build_project(ctx: &RequestContext, now: i64, project_id: String) -> ProjectInfo {
    let is_git = ctx.worktree.to_string_lossy() != "/";
    let name = if is_git {
        ctx.worktree
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
    } else {
        None
    };
    ProjectInfo {
        id: project_id,
        worktree: ctx.worktree.to_string_lossy().into_owned(),
        vcs: if is_git { Some("git".to_string()) } else { None },
        name,
        icon: None,
        time: ProjectTime {
            created: now,
            updated: now,
            initialized: None,
        },
        sandboxes: Vec::new(),
    }
}

async fn load_config(state: &AppState, directory: &Path) -> Value {
    let global_config = read_json_file(&state.paths.config.join("config.json"))
        .await
        .unwrap_or_else(|_| None)
        .unwrap_or_else(|| json!({}));
    let local_config = read_json_file(&directory.join("config.json"))
        .await
        .unwrap_or_else(|_| None)
        .unwrap_or_else(|| json!({}));
    merge_json(global_config, local_config)
}

async fn providers_from_models(state: &AppState, config: &Value) -> Vec<Value> {
    let Some(models) = load_models(state).await else {
        return Vec::new();
    };
    let providers = match models.as_object() {
        Some(obj) => obj,
        None => return Vec::new(),
    };
    let enabled = parse_string_set(config.get("enabled_providers"));
    let disabled = parse_string_set(config.get("disabled_providers"));
    let mut result = Vec::new();
    for (id, provider) in providers {
        if !enabled.is_empty() && !enabled.contains(id) {
            continue;
        }
        if disabled.contains(id) {
            continue;
        }
        if let Some(mapped) = map_provider(id, provider) {
            result.push(mapped);
        }
    }
    result
}

fn parse_string_set(value: Option<&Value>) -> std::collections::HashSet<String> {
    let mut set = std::collections::HashSet::new();
    let Some(Value::Array(items)) = value else {
        return set;
    };
    for item in items {
        if let Some(text) = item.as_str() {
            set.insert(text.to_string());
        }
    }
    set
}

fn map_provider(id: &str, provider: &Value) -> Option<Value> {
    let name = provider.get("name").and_then(|v| v.as_str()).unwrap_or(id);
    let env = provider
        .get("env")
        .and_then(|v| v.as_array())
        .map(|items| items.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect::<Vec<_>>())
        .unwrap_or_default();
    let api = provider.get("api").and_then(|v| v.as_str()).unwrap_or("");
    let provider_npm = provider.get("npm").and_then(|v| v.as_str());
    let models_value = provider.get("models").and_then(|v| v.as_object())?;
    let mut models = serde_json::Map::new();
    for (model_id, model) in models_value {
        let mapped = map_model(id, api, provider_npm, model_id, model);
        models.insert(model_id.clone(), mapped);
    }
    Some(json!({
        "id": id,
        "name": name,
        "source": "api",
        "env": env,
        "options": {},
        "models": models,
    }))
}

fn map_model(provider_id: &str, api_url: &str, provider_npm: Option<&str>, model_id: &str, model: &Value) -> Value {
    let name = model.get("name").and_then(|v| v.as_str()).unwrap_or(model_id);
    let family = model.get("family").and_then(|v| v.as_str());
    let status = model.get("status").and_then(|v| v.as_str()).unwrap_or("active");
    let headers = model.get("headers").cloned().unwrap_or_else(|| json!({}));
    let options = model.get("options").cloned().unwrap_or_else(|| json!({}));
    let release_date = model.get("release_date").and_then(|v| v.as_str()).unwrap_or("");
    let provider_npm = if provider_id.starts_with("github-copilot") {
        Some("@ai-sdk/github-copilot")
    } else {
        model.get("provider")
            .and_then(|v| v.get("npm"))
            .and_then(|v| v.as_str())
            .or(provider_npm)
            .or(Some("@ai-sdk/openai-compatible"))
    };

    let cost = model.get("cost").and_then(|v| v.as_object());
    let cost_input = cost.and_then(|c| c.get("input")).and_then(|v| v.as_f64()).unwrap_or(0.0);
    let cost_output = cost.and_then(|c| c.get("output")).and_then(|v| v.as_f64()).unwrap_or(0.0);
    let cache_read = cost
        .and_then(|c| c.get("cache_read"))
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0);
    let cache_write = cost
        .and_then(|c| c.get("cache_write"))
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0);
    let over_200k = cost.and_then(|c| c.get("context_over_200k")).and_then(|v| v.as_object());
    let over_200k_value = over_200k.map(|value| {
        json!({
            "cache": {
                "read": value.get("cache_read").and_then(|v| v.as_f64()).unwrap_or(0.0),
                "write": value.get("cache_write").and_then(|v| v.as_f64()).unwrap_or(0.0),
            },
            "input": value.get("input").and_then(|v| v.as_f64()).unwrap_or(0.0),
            "output": value.get("output").and_then(|v| v.as_f64()).unwrap_or(0.0),
        })
    });

    let limit = model.get("limit").and_then(|v| v.as_object());
    let limit_context = limit.and_then(|l| l.get("context")).and_then(|v| v.as_f64()).unwrap_or(0.0);
    let limit_input = limit.and_then(|l| l.get("input")).and_then(|v| v.as_f64());
    let limit_output = limit.and_then(|l| l.get("output")).and_then(|v| v.as_f64()).unwrap_or(0.0);

    let modalities = model.get("modalities").and_then(|v| v.as_object());
    let input_modalities = modalities.and_then(|m| m.get("input")).and_then(|v| v.as_array());
    let output_modalities = modalities.and_then(|m| m.get("output")).and_then(|v| v.as_array());
    let has_input = |kind: &str| input_modalities.map(|arr| arr.iter().any(|v| v.as_str() == Some(kind))).unwrap_or(false);
    let has_output = |kind: &str| output_modalities.map(|arr| arr.iter().any(|v| v.as_str() == Some(kind))).unwrap_or(false);
    let interleaved = model
        .get("interleaved")
        .map(|v| v.as_bool().unwrap_or(true))
        .unwrap_or(false);

    let mut limit_map = serde_json::Map::new();
    limit_map.insert("context".to_string(), json!(limit_context));
    if let Some(input) = limit_input {
        limit_map.insert("input".to_string(), json!(input));
    }
    limit_map.insert("output".to_string(), json!(limit_output));

    json!({
        "id": model_id,
        "providerID": provider_id,
        "name": name,
        "family": family,
        "api": {
            "id": model_id,
            "url": api_url,
            "npm": provider_npm.unwrap_or("@ai-sdk/openai-compatible"),
        },
        "status": status,
        "headers": headers,
        "options": options,
        "cost": {
            "input": cost_input,
            "output": cost_output,
            "cache": {
                "read": cache_read,
                "write": cache_write,
            },
            "experimentalOver200K": over_200k_value,
        },
        "limit": limit_map,
        "capabilities": {
            "temperature": model.get("temperature").and_then(|v| v.as_bool()).unwrap_or(false),
            "reasoning": model.get("reasoning").and_then(|v| v.as_bool()).unwrap_or(false),
            "attachment": model.get("attachment").and_then(|v| v.as_bool()).unwrap_or(false),
            "toolcall": model.get("tool_call").and_then(|v| v.as_bool()).unwrap_or(false),
            "input": {
                "text": has_input("text"),
                "audio": has_input("audio"),
                "image": has_input("image"),
                "video": has_input("video"),
                "pdf": has_input("pdf"),
            },
            "output": {
                "text": has_output("text"),
                "audio": has_output("audio"),
                "image": has_output("image"),
                "video": has_output("video"),
                "pdf": has_output("pdf"),
            },
            "interleaved": interleaved,
        },
        "release_date": release_date,
        "variants": model.get("variants").cloned().unwrap_or_else(|| json!({})),
    })
}

fn default_models_map(providers: &[Value]) -> Value {
    let mut defaults = serde_json::Map::new();
    for provider in providers {
        let id = provider.get("id").and_then(|v| v.as_str());
        let models = provider.get("models").and_then(|v| v.as_object());
        if let (Some(id), Some(models)) = (id, models) {
            let mut keys = models.keys().cloned().collect::<Vec<_>>();
            keys.sort();
            if let Some(first) = keys.first() {
                defaults.insert(id.to_string(), Value::String(first.clone()));
            }
        }
    }
    Value::Object(defaults)
}

fn connected_providers(config: &Value) -> Vec<String> {
    config
        .get("provider")
        .and_then(|v| v.as_object())
        .map(|obj| obj.keys().cloned().collect())
        .unwrap_or_default()
}

async fn load_models(state: &AppState) -> Option<Value> {
    let cache_path = state.paths.cache.join("models.json");
    if let Ok(Some(value)) = read_json_file(&cache_path).await {
        return Some(value);
    }
    if env_truthy("OPENCODE_DISABLE_MODELS_FETCH") {
        return None;
    }
    let response = reqwest::get("https://models.dev/api.json").await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let text = response.text().await.ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    let _ = tokio::fs::write(&cache_path, text).await;
    Some(value)
}

fn env_truthy(key: &str) -> bool {
    std::env::var(key)
        .ok()
        .map(|value| {
            let value = value.to_lowercase();
            value == "true" || value == "1"
        })
        .unwrap_or(false)
}

fn chrono_now_iso() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_secs();
    let datetime = chrono::DateTime::<chrono::Utc>::from(UNIX_EPOCH + Duration::from_secs(now));
    datetime.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn merge_json(base: Value, update: Value) -> Value {
    match (base, update) {
        (Value::Object(mut base_map), Value::Object(update_map)) => {
            for (key, value) in update_map {
                let merged = match base_map.remove(&key) {
                    Some(existing) => merge_json(existing, value),
                    None => value,
                };
                base_map.insert(key, merged);
            }
            Value::Object(base_map)
        }
        (_, update) => update,
    }
}

async fn detect_worktree(directory: &Path) -> PathBuf {
    let output = Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .current_dir(directory)
        .output()
        .await;
    if let Ok(output) = output {
        if output.status.success() {
            let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !text.is_empty() {
                return PathBuf::from(text);
            }
        }
    }
    PathBuf::from("/")
}

async fn detect_branch(worktree: &Path) -> Option<String> {
    if worktree.to_string_lossy() == "/" {
        return None;
    }
    let output = Command::new("git")
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .current_dir(worktree)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let branch = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if branch.is_empty() {
        None
    } else {
        Some(branch)
    }
}

async fn not_implemented(uri: Uri) -> impl IntoResponse {
    let body = NotImplemented {
        error: "endpoint not implemented in rust server",
        path: uri.to_string(),
    };
    (StatusCode::NOT_IMPLEMENTED, Json(body))
}
