use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures::future::join_all;
use reqwest::{redirect::Policy, Client, Url};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    env,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{fs, net::lookup_host, sync::RwLock};

const MAX_MANIFEST_BYTES: usize = 2 * 1024 * 1024;
const MAX_STREAM_BYTES: usize = 8 * 1024 * 1024;
const MAX_MANIFESTS: usize = 50;
const MAX_API_KEYS: usize = 50;
const MAX_URL_LEN: usize = 2048;
const MAX_REDIRECTS: usize = 3;
const MAX_SIZE_PROBES: usize = 12;
const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 100;
const CACHE_TTL_SECS: u64 = 900;
const MAX_CACHE_ENTRIES: usize = 256;
const DEFAULT_CINEMETA_BASE: &str = "https://v3-cinemeta.strem.io";
const LOGO_SVG: &str = include_str!("../assets/logo.svg");
const FAVICON_ICO: &[u8] = include_bytes!("../assets/favicon.ico");

#[derive(Clone, Serialize, Deserialize, Default)]
struct AppConfig {
    #[serde(default)]
    manifests: Vec<ManifestEntry>,
    #[serde(default)]
    api_keys: Vec<ApiKeyEntry>,
}

fn default_enabled() -> bool {
    true
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ManifestEntry {
    name: String,
    manifest_url: String,
    #[serde(default = "default_enabled")]
    enabled: bool,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ApiKeyEntry {
    id: String,
    name: String,
    key: String,
    #[serde(default)]
    created_at: u64,
    #[serde(default = "default_enabled")]
    enabled: bool,
}

type CacheMap = HashMap<String, (Instant, Vec<TorznabItem>)>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PluginDownloadJob {
    #[serde(rename = "ID", default)]
    id: String,
    #[serde(rename = "Name", default)]
    name: String,
    #[serde(rename = "Category", default)]
    category: String,
    #[serde(rename = "SavePath", default)]
    save_path: String,
    #[serde(rename = "ContentPath", default)]
    content_path: String,
    #[serde(rename = "Size", default)]
    size: i64,
    #[serde(rename = "Progress", default)]
    progress: f64,
    #[serde(rename = "Speed", default)]
    speed: i64,
    #[serde(rename = "ETA", default)]
    eta: i64,
    #[serde(rename = "State", default)]
    state: String,
    #[serde(rename = "Detail", default)]
    detail: String,
    #[serde(rename = "AddedAt", default)]
    added_at: i64,
    #[serde(rename = "DoneAt", default)]
    done_at: i64,
}

#[derive(Clone)]
struct AppState {
    admin_user: Option<String>,
    admin_password: Option<String>,
    ui_auth_required: bool,
    env_api_key: Option<String>,
    require_api_key: bool,
    torrents_only: bool,
    addon_tag_in_title: bool,
    data_path: PathBuf,
    allow_private_networks: bool,
    cinemeta_base: String,
    config: Arc<RwLock<AppConfig>>,
    cache: Arc<RwLock<CacheMap>>,
    plugin_jobs: Arc<RwLock<Vec<PluginDownloadJob>>>,
    http: Client,
    stream_http: Client,
}

#[derive(Deserialize)]
struct ManifestMeta {
    name: Option<String>,
}

#[derive(Deserialize)]
struct StremioStreamResponse {
    #[serde(default)]
    streams: Vec<StremioStream>,
}

#[derive(Deserialize)]
struct StremioStream {
    name: Option<String>,
    title: Option<String>,
    description: Option<String>,
    #[serde(rename = "infoHash")]
    info_hash: Option<String>,
    url: Option<String>,
    #[serde(default)]
    sources: Vec<String>,
    #[serde(rename = "behaviorHints")]
    behavior_hints: Option<BehaviorHints>,
}

#[derive(Deserialize, Default)]
struct BehaviorHints {
    #[serde(rename = "videoSize")]
    video_size: Option<u64>,
    #[serde(rename = "fileSize")]
    file_size: Option<u64>,
    size: Option<u64>,
    filename: Option<String>,
}

#[derive(Deserialize)]
struct ManifestPayload {
    manifest_url: String,
}

#[derive(Deserialize)]
struct ToggleManifestPayload {
    #[serde(default)]
    manifest_url: Option<String>,
    #[serde(default)]
    manifest_urls: Vec<String>,
    enabled: bool,
}

#[derive(Deserialize)]
struct TestManifestsPayload {
    manifest_urls: Vec<String>,
    query: String,
    #[serde(default = "default_media_type")]
    media_type: String,
    season: Option<String>,
    ep: Option<String>,
}

fn default_media_type() -> String {
    "movie".to_string()
}

#[derive(Serialize)]
struct UiStatusResponse {
    username_required: bool,
    password_configured: bool,
    ui_auth_required: bool,
    api_key_required: bool,
    torrents_only: bool,
    addon_tag_in_title: bool,
}

#[derive(Deserialize)]
struct CreateApiKeyPayload {
    name: String,
}

#[derive(Deserialize)]
struct ToggleApiKeyPayload {
    id: String,
    enabled: bool,
}

#[derive(Deserialize)]
struct DeleteApiKeyPayload {
    id: String,
}

#[derive(Serialize)]
struct ApiKeysResponse {
    env_key_configured: bool,
    env_key_preview: Option<String>,
    require_api_key_env: bool,
    api_enforced: bool,
    keys: Vec<ApiKeyEntry>,
}

#[derive(Serialize)]
struct CreateApiKeyResponse {
    created: ApiKeyEntry,
    state: ApiKeysResponse,
}

#[derive(Deserialize)]
struct CinemetaCatalogResponse {
    #[serde(default)]
    metas: Vec<CinemetaMetaItem>,
}

#[derive(Deserialize)]
struct CinemetaMetaLookupResponse {
    meta: Option<CinemetaMetaItem>,
}

#[derive(Deserialize)]
struct CinemetaMetaItem {
    id: Option<String>,
    name: Option<String>,
    #[serde(rename = "releaseInfo")]
    release_info: Option<String>,
}

#[derive(Clone, Serialize)]
struct CinemetaMatch {
    imdb_id: String,
    name: String,
    year: Option<String>,
}

#[derive(Serialize)]
struct StreamPreview {
    title: String,
    size_bytes: Option<u64>,
    seeders: Option<u32>,
    kind: &'static str,
}

#[derive(Serialize)]
struct ManifestTestResult {
    name: String,
    manifest_url: String,
    enabled: bool,
    ok: bool,
    latency_ms: u64,
    stream_count: usize,
    error: Option<String>,
    streams: Vec<StreamPreview>,
}

#[derive(Serialize)]
struct TestManifestsResponse {
    imdb_id: String,
    resolved_title: Option<String>,
    resolved_year: Option<String>,
    matches: Vec<CinemetaMatch>,
    results: Vec<ManifestTestResult>,
}

#[tokio::main]
async fn main() {
    let admin_user = ["AUTH_USER", "ADMIN_USER", "USERNAME"]
        .into_iter()
        .find_map(|var| {
            env::var(var)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });

    let admin_password = ["AUTH_PASSWORD", "ADMIN_PASSWORD", "PASSWORD"]
        .into_iter()
        .find_map(|var| {
            env::var(var)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });

    if let Some(ref pwd) = admin_password {
        if pwd == "changeme-secret-key"
            || pwd == "replace-with-strong-random-key"
            || pwd == "replace-with-strong-password"
        {
            eprintln!(
                "[SECURITY WARNING] Using default placeholder auth password. Set a strong AUTH_PASSWORD/ADMIN_PASSWORD or unset it for open local mode."
            );
        }
    } else {
        if admin_user.is_some() {
            eprintln!(
                "[WARN] AUTH_USER is set without AUTH_PASSWORD/ADMIN_PASSWORD — UI login remains disabled until a password is set."
            );
        }
        println!(
            "[INFO] No AUTH_PASSWORD/ADMIN_PASSWORD set — Web UI running in open local mode (no login required)."
        );
    }

    let ui_auth_required = admin_password.is_some()
        && env::var("UI_AUTH")
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
            .unwrap_or(true);

    let env_api_key = ["API_KEY", "TORZNAB_API_KEY"].into_iter().find_map(|var| {
        env::var(var)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    });

    let require_api_key = env::var("REQUIRE_API_KEY")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|p| p.trim().parse().ok())
        .unwrap_or(8787);

    let data_path = PathBuf::from(
        env::var("DATA_PATH")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "/data/config.json".to_string()),
    );

    let allow_private_networks = env::var("ALLOW_PRIVATE_NETWORKS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    let torrents_only = env::var("TORRENTS_ONLY")
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
        .unwrap_or(true);

    let addon_tag_in_title = env::var("ADDON_TAG_POSITION")
        .map(|v| {
            !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "none" | "off" | "false"
            )
        })
        .unwrap_or(true);

    let timeout_secs: u64 = env::var("REQUEST_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .map(|s: u64| s.clamp(3, 90))
        .unwrap_or(25);

    if let Some(parent) = data_path.parent() {
        if let Err(e) = fs::create_dir_all(parent).await {
            eprintln!(
                "[WARN] Could not create data directory {}: {e}",
                parent.display()
            );
        }
    }

    let initial_config = load_config(&data_path).await;

    let http = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(timeout_secs))
        .redirect(Policy::none())
        .user_agent(concat!("stremnab/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("failed to build HTTP client");

    let stream_http = Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .redirect(Policy::none())
        .user_agent(concat!("stremnab/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("failed to build streaming HTTP client");

    let state = AppState {
        admin_user,
        admin_password,
        ui_auth_required,
        env_api_key,
        require_api_key,
        torrents_only,
        addon_tag_in_title,
        data_path,
        allow_private_networks,
        cinemeta_base: DEFAULT_CINEMETA_BASE.to_string(),
        config: Arc::new(RwLock::new(initial_config)),
        cache: Arc::new(RwLock::new(HashMap::new())),
        plugin_jobs: Arc::new(RwLock::new(Vec::new())),
        http,
        stream_http,
    };

    let sabnzbd_port: Option<u16> = env::var("SABNZBD_PORT")
        .ok()
        .and_then(|v| {
            let t = v.trim().to_ascii_lowercase();
            if t.is_empty() || matches!(t.as_str(), "0" | "off" | "false" | "none") {
                None
            } else {
                t.parse::<u16>().ok().filter(|&p| p > 0)
            }
        })
        .or_else(|| {
            if env::var("SABNZBD_PORT").is_err() {
                Some(8788)
            } else {
                None
            }
        });

    let app = build_app(state.clone());

    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("failed to bind port");
    println!("Listening on {addr}");

    if let Some(sab_port) = sabnzbd_port {
        if sab_port != port {
            let sab_app = build_sabnzbd_app(state);
            let sab_addr = format!("0.0.0.0:{sab_port}");
            let sab_listener = tokio::net::TcpListener::bind(&sab_addr)
                .await
                .expect("failed to bind SABNZBD_PORT");
            println!("SABnzbd API listening on {sab_addr}");

            let main_srv = axum::serve(listener, app).with_graceful_shutdown(shutdown_signal());
            let sab_srv =
                axum::serve(sab_listener, sab_app).with_graceful_shutdown(shutdown_signal());
            let (r1, r2) = tokio::join!(main_srv, sab_srv);
            r1.expect("server error");
            r2.expect("sabnzbd server error");
            return;
        }
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

async fn load_config(data_path: &Path) -> AppConfig {
    match fs::read_to_string(data_path).await {
        Ok(raw) => serde_json::from_str(&raw).unwrap_or_else(|e| {
            eprintln!(
                "[WARN] Failed to parse existing config {}: {e}",
                data_path.display()
            );
            AppConfig::default()
        }),
        Err(_) => AppConfig::default(),
    }
}

fn build_sabnzbd_app(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health_check))
        .route("/", get(sabnzbd_api_handler))
        .route("/api", get(sabnzbd_api_handler))
        .route("/api/", get(sabnzbd_api_handler))
        .route("/sabnzbd", get(sabnzbd_api_handler))
        .route("/sabnzbd/", get(sabnzbd_api_handler))
        .route("/sabnzbd/api", get(sabnzbd_api_handler))
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}

fn build_app(state: AppState) -> Router {
    let ui_api = Router::new()
        .route("/ui/status", get(ui_status))
        .route(
            "/ui/manifests",
            get(list_manifests)
                .post(add_manifest)
                .patch(toggle_manifest)
                .delete(delete_manifest),
        )
        .route(
            "/ui/keys",
            get(list_api_keys)
                .post(create_api_key)
                .patch(toggle_api_key)
                .delete(delete_api_key),
        )
        .route("/ui/test", post(test_manifests))
        .layer(DefaultBodyLimit::max(32 * 1024));

    Router::new()
        .route("/", get(root_handler))
        .route("/health", get(health_check))
        .route("/favicon.ico", get(favicon_ico))
        .route("/favicon.svg", get(logo_svg))
        .route("/logo.svg", get(logo_svg))
        .route("/api", get(torznab_api))
        .route("/api/", get(torznab_api))
        .route(
            "/proxy",
            get(proxy_stream_handler).head(proxy_stream_handler),
        )
        .route("/sabnzbd", get(sabnzbd_api_handler))
        .route("/sabnzbd/", get(sabnzbd_api_handler))
        .route("/sabnzbd/api", get(sabnzbd_api_handler))
        .route("/sabnzbd/jobs", post(sabnzbd_push_jobs_handler))
        .merge(ui_api)
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}

async fn proxy_stream_handler(
    State(state): State<AppState>,
    method: Method,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    if !verify_torznab_api_key(&state, &params, &headers).await {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }

    let Some(raw_url) = params
        .get("url")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    else {
        return (StatusCode::BAD_REQUEST, "Missing url parameter").into_response();
    };
    if raw_url.len() > MAX_URL_LEN * 2 {
        return (StatusCode::BAD_REQUEST, "URL too long").into_response();
    }

    let Ok(mut current) = Url::parse(raw_url) else {
        return (StatusCode::BAD_REQUEST, "Invalid url").into_response();
    };
    if current.scheme() != "http" && current.scheme() != "https" {
        return (StatusCode::BAD_REQUEST, "Unsupported URL scheme").into_response();
    }

    let req_method = if method == Method::HEAD {
        reqwest::Method::HEAD
    } else {
        reqwest::Method::GET
    };

    let mut hops = 0usize;
    let resp = loop {
        if let Err(reason) = ensure_safe_target(&current, state.allow_private_networks).await {
            return (StatusCode::FORBIDDEN, reason).into_response();
        }

        let mut req = state
            .stream_http
            .request(req_method.clone(), current.clone());
        if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            req = req.header(reqwest::header::RANGE, range);
        }
        if let Some(ua) = headers
            .get(header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
        {
            req = req.header(reqwest::header::USER_AGENT, ua);
        }
        if let Some(acc) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) {
            req = req.header(reqwest::header::ACCEPT, acc);
        }

        let r = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    format!("Upstream request failed: {e}"),
                )
                    .into_response();
            }
        };

        if r.status().is_redirection() {
            if hops >= 10 {
                return (StatusCode::BAD_GATEWAY, "Too many redirects").into_response();
            }
            let Some(loc) = r
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
            else {
                return (StatusCode::BAD_GATEWAY, "Redirect missing Location").into_response();
            };
            let Ok(next_url) = current.join(loc) else {
                return (StatusCode::BAD_GATEWAY, "Invalid redirect Location").into_response();
            };
            if next_url.scheme() != "http" && next_url.scheme() != "https" {
                return (StatusCode::BAD_GATEWAY, "Unsupported redirect scheme").into_response();
            }
            current = next_url;
            hops += 1;
            continue;
        }

        break r;
    };

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    for h in [
        reqwest::header::CONTENT_TYPE,
        reqwest::header::CONTENT_LENGTH,
        reqwest::header::CONTENT_RANGE,
        reqwest::header::ACCEPT_RANGES,
        reqwest::header::CONTENT_DISPOSITION,
    ] {
        if let Some(val) = resp.headers().get(&h) {
            if let Ok(hv) = HeaderValue::from_bytes(val.as_bytes()) {
                builder = builder.header(h.as_str(), hv);
            }
        }
    }

    if method == Method::HEAD {
        return builder
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    builder
        .body(Body::from_stream(resp.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn sabnzbd_push_jobs_handler(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    Json(jobs): Json<Vec<PluginDownloadJob>>,
) -> Response {
    if !verify_torznab_api_key(&state, &params, &headers).await {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    let mut guard = state.plugin_jobs.write().await;
    *guard = jobs;
    StatusCode::NO_CONTENT.into_response()
}

fn format_sab_size(bytes: i64) -> String {
    let b = bytes.max(0) as f64;
    if b >= 1024.0 * 1024.0 * 1024.0 {
        format!("{:.2} GB", b / (1024.0 * 1024.0 * 1024.0))
    } else if b >= 1024.0 * 1024.0 {
        format!("{:.2} MB", b / (1024.0 * 1024.0))
    } else if b >= 1024.0 {
        format!("{:.2} KB", b / 1024.0)
    } else {
        format!("{} B", bytes.max(0))
    }
}

fn format_sab_eta(secs: i64) -> String {
    let s = secs.max(0);
    let h = s / 3600;
    let m = (s % 3600) / 60;
    let rem = s % 60;
    format!("{h}:{m:02}:{rem:02}")
}

async fn sabnzbd_api_handler(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    if !verify_torznab_api_key(&state, &params, &headers).await {
        return (
            StatusCode::OK,
            Json(serde_json::json!({"status": false, "error": "API Key Incorrect"})),
        )
            .into_response();
    }

    let mode = params
        .get("mode")
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "queue".to_string());

    let jobs = state.plugin_jobs.read().await.clone();

    match mode.as_str() {
        "version" => Json(serde_json::json!({"version": "4.3.2"})).into_response(),
        "auth" => Json(serde_json::json!({"auth": "apikey"})).into_response(),
        "get_config" => Json(serde_json::json!({
            "config": {
                "misc": {
                    "complete_dir": "/config/plugins/stremnab/data/downloads",
                    "download_dir": "/config/plugins/stremnab/data/downloads"
                },
                "categories": [
                    {"name": "*"},
                    {"name": "holyarrs"}
                ]
            }
        }))
        .into_response(),
        "queue" | "fullstatus" | "status" => {
            let mut active_slots = Vec::new();
            let mut total_bytes: i64 = 0;
            let mut left_bytes: i64 = 0;
            let mut total_speed: i64 = 0;
            let mut max_eta: i64 = 0;
            let mut any_downloading = false;

            for (idx, j) in jobs.iter().enumerate() {
                if !matches!(j.state.as_str(), "queued" | "downloading" | "paused") {
                    continue;
                }
                let pct = (j.progress.clamp(0.0, 1.0) * 100.0).round() as i64;
                let done_b = ((j.size.max(0) as f64) * j.progress.clamp(0.0, 1.0)) as i64;
                let rem_b = (j.size.max(0) - done_b).max(0);
                total_bytes += j.size.max(0);
                left_bytes += rem_b;
                if j.state == "downloading" {
                    any_downloading = true;
                    total_speed += j.speed.max(0);
                    if j.eta > max_eta {
                        max_eta = j.eta;
                    }
                }
                let sab_status = match j.state.as_str() {
                    "downloading" => "Downloading",
                    "paused" => "Paused",
                    _ => "Queued",
                };
                let cat = if j.category.is_empty() {
                    "holyarrs"
                } else {
                    &j.category
                };
                active_slots.push(serde_json::json!({
                    "index": idx,
                    "nzo_id": j.id,
                    "filename": j.name,
                    "cat": cat,
                    "status": sab_status,
                    "mb": format!("{:.2}", j.size.max(0) as f64 / (1024.0 * 1024.0)),
                    "mbleft": format!("{:.2}", rem_b as f64 / (1024.0 * 1024.0)),
                    "percentage": pct.to_string(),
                    "size": format_sab_size(j.size),
                    "sizeleft": format_sab_size(rem_b),
                    "timeleft": format_sab_eta(j.eta),
                    "priority": "Normal"
                }));
            }

            let speed_kb = total_speed as f64 / 1024.0;
            let speed_mb = total_speed as f64 / (1024.0 * 1024.0);
            let status_str = if any_downloading {
                "Downloading"
            } else {
                "Idle"
            };
            Json(serde_json::json!({
                "queue": {
                    "version": "4.3.2",
                    "status": status_str,
                    "paused": false,
                    "speed": format!("{:.1} M", speed_mb),
                    "kbpersec": format!("{:.1}", speed_kb),
                    "mb": format!("{:.2}", total_bytes as f64 / (1024.0 * 1024.0)),
                    "mbleft": format!("{:.2}", left_bytes as f64 / (1024.0 * 1024.0)),
                    "size": format_sab_size(total_bytes),
                    "sizeleft": format_sab_size(left_bytes),
                    "timeleft": format_sab_eta(max_eta),
                    "noofslots": active_slots.len(),
                    "noofslots_total": active_slots.len(),
                    "slots": active_slots
                }
            }))
            .into_response()
        }
        "history" => {
            let mut hist_slots = Vec::new();
            for j in jobs.iter() {
                if !matches!(j.state.as_str(), "finished" | "failed") {
                    continue;
                }
                let sab_status = if j.state == "finished" {
                    "Completed"
                } else {
                    "Failed"
                };
                let fail_msg = if j.state == "failed" {
                    j.detail.as_str()
                } else {
                    ""
                };
                let cat = if j.category.is_empty() {
                    "holyarrs"
                } else {
                    &j.category
                };
                hist_slots.push(serde_json::json!({
                    "nzo_id": j.id,
                    "name": j.name,
                    "nzb_name": format!("{}.nzb", j.name),
                    "category": cat,
                    "status": sab_status,
                    "fail_message": fail_msg,
                    "bytes": j.size.max(0),
                    "size": format_sab_size(j.size),
                    "completed": j.done_at,
                    "storage": j.content_path,
                    "download_time": (j.done_at - j.added_at).max(0)
                }));
            }
            Json(serde_json::json!({
                "history": {
                    "noofslots": hist_slots.len(),
                    "total_size": format_sab_size(jobs.iter().filter(|j| j.state == "finished").map(|j| j.size.max(0)).sum()),
                    "slots": hist_slots
                }
            }))
            .into_response()
        }
        _ => Json(serde_json::json!({"status": true})).into_response(),
    }
}

async fn root_handler(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    if params.contains_key("t") || params.contains_key("apikey") {
        torznab_api(State(state), Query(params), headers).await
    } else {
        ui_page().await.into_response()
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn security_headers(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let has_torznab_query = req
        .uri()
        .query()
        .map(|q| q.contains("t=") || q.contains("apikey="))
        .unwrap_or(false);
    let mut res = next.run(req).await;
    let headers = res.headers_mut();

    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::HeaderName::from_static("permissions-policy"),
        HeaderValue::from_static("camera=(), microphone=(), geolocation=()"),
    );

    if path == "/" && !has_torznab_query {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(
                "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; form-action 'none'; frame-ancestors 'none'; base-uri 'none'",
            ),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    } else if path.starts_with("/ui/") || path.starts_with("/api") || has_torznab_query {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }

    res
}

async fn health_check() -> &'static str {
    "ok"
}

async fn logo_svg() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "image/svg+xml; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        LOGO_SVG,
    )
        .into_response()
}

async fn favicon_ico() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "image/x-icon"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        FAVICON_ICO,
    )
        .into_response()
}

async fn ui_status(State(state): State<AppState>) -> Json<UiStatusResponse> {
    let cfg = state.config.read().await;
    let api_key_required =
        state.require_api_key || state.env_api_key.is_some() || !cfg.api_keys.is_empty();
    Json(UiStatusResponse {
        username_required: state.admin_user.is_some(),
        password_configured: state.admin_password.is_some(),
        ui_auth_required: state.ui_auth_required,
        api_key_required,
        torrents_only: state.torrents_only,
        addon_tag_in_title: state.addon_tag_in_title,
    })
}

/// Constant-time comparison of two UTF-8 strings over their full length.
fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let max_len = ab.len().max(bb.len());
    let mut diff = ab.len() ^ bb.len();
    for i in 0..max_len {
        let x = *ab.get(i).unwrap_or(&0);
        let y = *bb.get(i).unwrap_or(&0);
        diff |= (x ^ y) as usize;
    }
    diff == 0
}

fn verify_ui_auth(state: &AppState, headers: &HeaderMap) -> bool {
    if !state.ui_auth_required {
        return true;
    }
    let Some(ref expected_pwd) = state.admin_password else {
        return true;
    };

    let pwd_ok = headers
        .get("x-admin-password")
        .or_else(|| headers.get("x-api-key"))
        .and_then(|v| v.to_str().ok())
        .map(|k| constant_time_eq(k.trim(), expected_pwd))
        .unwrap_or(false);

    let user_ok = match state.admin_user {
        None => true,
        Some(ref expected_user) => headers
            .get("x-admin-user")
            .and_then(|v| v.to_str().ok())
            .map(|u| constant_time_eq(u.trim(), expected_user))
            .unwrap_or(false),
    };

    pwd_ok && user_ok
}

async fn verify_torznab_api_key(
    state: &AppState,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
) -> bool {
    let cfg = state.config.read().await;
    let enforced = state.require_api_key || state.env_api_key.is_some() || !cfg.api_keys.is_empty();
    if !enforced {
        return true;
    }

    let candidate = params
        .get("apikey")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|raw| raw.trim().strip_prefix("Bearer "))
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });

    let Some(provided) = candidate else {
        return false;
    };

    let mut matched = false;
    if let Some(ref env_key) = state.env_api_key {
        matched |= constant_time_eq(provided, env_key);
    }
    for entry in &cfg.api_keys {
        if entry.enabled {
            matched |= constant_time_eq(provided, &entry.key);
        }
    }
    matched
}

async fn save_config(state: &AppState, cfg: &AppConfig) -> Result<(), String> {
    let json = serde_json::to_string_pretty(cfg).map_err(|e| e.to_string())?;
    let tmp_path = state.data_path.with_extension("json.tmp");
    fs::write(&tmp_path, &json)
        .await
        .map_err(|e| e.to_string())?;
    if let Err(rename_err) = fs::rename(&tmp_path, &state.data_path).await {
        let _ = fs::remove_file(&tmp_path).await;
        fs::write(&state.data_path, &json)
            .await
            .map_err(|e| format!("rename failed ({rename_err}), write failed ({e})"))?;
    }
    Ok(())
}

fn normalize_manifest_input(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("stremio://") {
        format!("https://{rest}")
    } else {
        trimmed.to_string()
    }
}

fn validate_manifest_url(raw: &str) -> Result<Url, &'static str> {
    if raw.is_empty() || raw.len() > MAX_URL_LEN {
        return Err("Manifest URL must be between 1 and 2048 characters");
    }
    let parsed = Url::parse(raw).map_err(|_| "Invalid URL format")?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err("Only http:// and https:// URLs are allowed");
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("Credentials in manifest URL are not allowed");
    }
    if parsed.host_str().is_none() {
        return Err("Manifest URL must include a host");
    }
    if !parsed.path().ends_with("/manifest.json") {
        return Err("URL path must end with /manifest.json");
    }
    Ok(parsed)
}

fn is_blocked_v4(ip: Ipv4Addr, allow_private: bool) -> bool {
    let o = ip.octets();
    let is_cgnat = o[0] == 100 && (64..=127).contains(&o[1]);
    let always_blocked = o[0] == 0
        || ip.is_link_local()
        || ip.is_multicast()
        || ip.is_broadcast()
        || ip.is_documentation();
    if always_blocked {
        return true;
    }
    if !allow_private && (ip.is_loopback() || ip.is_private() || is_cgnat) {
        return true;
    }
    false
}

fn is_blocked_v6(ip: Ipv6Addr, allow_private: bool) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_blocked_v4(v4, allow_private);
    }
    let seg0 = ip.segments()[0];
    let is_link_local = (seg0 & 0xffc0) == 0xfe80;
    let is_unique_local = (seg0 & 0xfe00) == 0xfc00;
    let always_blocked = ip.is_unspecified() || is_link_local || ip.is_multicast();
    if always_blocked {
        return true;
    }
    if !allow_private && (ip.is_loopback() || is_unique_local) {
        return true;
    }
    false
}

fn is_blocked_ip(ip: IpAddr, allow_private: bool) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4, allow_private),
        IpAddr::V6(v6) => is_blocked_v6(v6, allow_private),
    }
}

async fn ensure_safe_target(url: &Url, allow_private: bool) -> Result<(), &'static str> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("Unsupported URL scheme");
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("Credentials in URL are not allowed");
    }
    let host = url.host_str().ok_or("Missing URL host")?;
    let host_lower = host.trim_end_matches('.').to_ascii_lowercase();

    if !allow_private
        && (host_lower == "localhost"
            || host_lower.ends_with(".localhost")
            || host_lower.ends_with(".local")
            || host_lower.ends_with(".internal"))
    {
        return Err("Private or local network hosts are blocked");
    }

    let trimmed_host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = trimmed_host.parse::<IpAddr>() {
        if is_blocked_ip(ip, allow_private) {
            return Err("Target IP address is not allowed");
        }
        return Ok(());
    }

    let port = url.port_or_known_default().ok_or("Unknown port")?;
    let addrs = lookup_host((trimmed_host, port))
        .await
        .map_err(|_| "Failed to resolve addon host")?;

    let mut resolved_any = false;
    for addr in addrs {
        resolved_any = true;
        if is_blocked_ip(addr.ip(), allow_private) {
            return Err("Resolved IP address is blocked");
        }
    }

    if !resolved_any {
        return Err("Host resolved to no addresses");
    }
    Ok(())
}

async fn fetch_limited_bytes(
    http: &Client,
    initial_url: Url,
    max_bytes: usize,
    allow_private: bool,
) -> Result<Vec<u8>, String> {
    let mut current_url = initial_url;

    for _ in 0..=MAX_REDIRECTS {
        ensure_safe_target(&current_url, allow_private).await?;

        let mut resp = http
            .get(current_url.clone())
            .send()
            .await
            .map_err(|e| format!("Request failed: {e}"))?;

        let status = resp.status();
        if status.is_redirection() {
            let loc = resp
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| "Redirect missing Location header".to_string())?;
            current_url = current_url
                .join(loc)
                .map_err(|_| "Invalid redirect URL".to_string())?;
            continue;
        }

        if !status.is_success() {
            return Err(format!("Upstream returned HTTP {status}"));
        }

        if let Some(len) = resp.content_length() {
            if len > max_bytes as u64 {
                return Err("Upstream response exceeds size limit".to_string());
            }
        }

        let mut buf = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| format!("Failed reading upstream body: {e}"))?
        {
            if buf.len().saturating_add(chunk.len()) > max_bytes {
                return Err("Upstream response exceeds size limit".to_string());
            }
            buf.extend_from_slice(&chunk);
        }

        return Ok(buf);
    }

    Err("Too many redirects".to_string())
}

fn parse_content_range_total(val: &str) -> Option<u64> {
    let (_, total_str) = val.rsplit_once('/')?;
    let total = total_str.trim().parse::<u64>().ok()?;
    (total > 0).then_some(total)
}

async fn probe_direct_content_length(
    http: &Client,
    url_str: &str,
    allow_private: bool,
) -> Option<u64> {
    let mut current_url = Url::parse(url_str).ok()?;
    for _ in 0..=MAX_REDIRECTS {
        ensure_safe_target(&current_url, allow_private).await.ok()?;
        let resp = http
            .head(current_url.clone())
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .ok()?;

        let status = resp.status();
        if status.is_redirection() {
            let loc = resp.headers().get(header::LOCATION)?.to_str().ok()?;
            current_url = current_url.join(loc).ok()?;
            continue;
        }

        if status.is_success() {
            if let Some(len) = resp
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .filter(|&n| n > 1024)
            {
                return Some(len);
            }
        }

        if status == StatusCode::METHOD_NOT_ALLOWED || status.is_success() {
            let range_resp = http
                .get(current_url)
                .header(header::RANGE, "bytes=0-0")
                .timeout(Duration::from_secs(3))
                .send()
                .await
                .ok()?;
            if let Some(total) = range_resp
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_total)
            {
                return Some(total);
            }
            if range_resp.status().is_success() {
                if let Some(len) = range_resp
                    .headers()
                    .get(header::CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.trim().parse::<u64>().ok())
                    .filter(|&n| n > 0)
                {
                    return Some(len);
                }
            }
        }
        return None;
    }
    None
}

async fn list_manifests(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }
    let cfg = state.config.read().await;
    Json(cfg.manifests.clone()).into_response()
}

async fn add_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<ManifestPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let normalized = normalize_manifest_input(&payload.manifest_url);
    let parsed_url = match validate_manifest_url(&normalized) {
        Ok(u) => u,
        Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
    };
    let canonical_url = parsed_url.to_string();

    {
        let cfg = state.config.read().await;
        if cfg.manifests.len() >= MAX_MANIFESTS {
            return (
                StatusCode::BAD_REQUEST,
                "Maximum number of manifests (50) reached",
            )
                .into_response();
        }
        if cfg
            .manifests
            .iter()
            .any(|m| m.manifest_url == canonical_url)
        {
            return (StatusCode::CONFLICT, "Manifest already exists").into_response();
        }
    }

    let body = match fetch_limited_bytes(
        &state.http,
        parsed_url,
        MAX_MANIFEST_BYTES,
        state.allow_private_networks,
    )
    .await
    {
        Ok(bytes) => bytes,
        Err(msg) => {
            eprintln!("[WARN] Failed to fetch manifest {canonical_url}: {msg}");
            return (StatusCode::BAD_GATEWAY, "Failed to reach manifest URL").into_response();
        }
    };

    let meta: ManifestMeta = match serde_json::from_slice(&body) {
        Ok(m) => m,
        Err(_) => return (StatusCode::BAD_GATEWAY, "Invalid manifest JSON").into_response(),
    };
    let addon_name = meta
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "Unnamed Addon".to_string());

    let mut cfg = state.config.write().await;
    if cfg.manifests.len() >= MAX_MANIFESTS {
        return (
            StatusCode::BAD_REQUEST,
            "Maximum number of manifests (50) reached",
        )
            .into_response();
    }
    if cfg
        .manifests
        .iter()
        .any(|m| m.manifest_url == canonical_url)
    {
        return (StatusCode::CONFLICT, "Manifest already exists").into_response();
    }

    let mut next_cfg = cfg.clone();
    next_cfg.manifests.push(ManifestEntry {
        name: addon_name,
        manifest_url: canonical_url,
        enabled: true,
    });

    if let Err(e) = save_config(&state, &next_cfg).await {
        eprintln!("[ERROR] Failed to persist config: {e}");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to persist configuration",
        )
            .into_response();
    }

    *cfg = next_cfg;
    state.cache.write().await.clear();
    Json(cfg.manifests.clone()).into_response()
}

async fn toggle_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<ToggleManifestPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let mut targets: HashSet<String> = payload
        .manifest_urls
        .into_iter()
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty())
        .collect();
    let single_mode = targets.is_empty();
    if let Some(single) = payload.manifest_url {
        let s = single.trim().to_string();
        if !s.is_empty() {
            targets.insert(s);
        }
    }
    if targets.is_empty() {
        return (StatusCode::BAD_REQUEST, "No manifest URL provided").into_response();
    }

    let mut cfg = state.config.write().await;
    let mut next_cfg = cfg.clone();
    let mut matched = 0usize;
    let mut changed = false;

    for entry in &mut next_cfg.manifests {
        if targets.contains(&entry.manifest_url) {
            matched += 1;
            if entry.enabled != payload.enabled {
                entry.enabled = payload.enabled;
                changed = true;
            }
        }
    }

    if single_mode && matched == 0 {
        return (StatusCode::NOT_FOUND, "Manifest not found").into_response();
    }

    if changed {
        if let Err(e) = save_config(&state, &next_cfg).await {
            eprintln!("[ERROR] Failed to persist config: {e}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to persist configuration",
            )
                .into_response();
        }
        *cfg = next_cfg;
        state.cache.write().await.clear();
    }

    Json(cfg.manifests.clone()).into_response()
}

async fn delete_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<ManifestPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let target = payload.manifest_url.trim();
    let mut cfg = state.config.write().await;
    let mut next_cfg = cfg.clone();
    next_cfg.manifests.retain(|m| m.manifest_url != target);

    if next_cfg.manifests.len() != cfg.manifests.len() {
        if let Err(e) = save_config(&state, &next_cfg).await {
            eprintln!("[ERROR] Failed to persist config: {e}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to persist configuration",
            )
                .into_response();
        }
        *cfg = next_cfg;
        state.cache.write().await.clear();
    }

    Json(cfg.manifests.clone()).into_response()
}

fn generate_random_hex(byte_len: usize) -> Result<String, getrandom::Error> {
    let mut buf = vec![0u8; byte_len];
    getrandom::getrandom(&mut buf)?;
    let mut out = String::with_capacity(byte_len * 2);
    for b in buf {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

fn mask_secret_tail(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() <= 4 {
        "••••".to_string()
    } else {
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("••••••••{tail}")
    }
}

fn build_keys_response(state: &AppState, cfg: &AppConfig) -> ApiKeysResponse {
    let api_enforced =
        state.require_api_key || state.env_api_key.is_some() || !cfg.api_keys.is_empty();
    ApiKeysResponse {
        env_key_configured: state.env_api_key.is_some(),
        env_key_preview: state.env_api_key.as_deref().map(mask_secret_tail),
        require_api_key_env: state.require_api_key,
        api_enforced,
        keys: cfg.api_keys.clone(),
    }
}

async fn list_api_keys(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }
    let cfg = state.config.read().await;
    Json(build_keys_response(&state, &cfg)).into_response()
}

async fn create_api_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<CreateApiKeyPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let name = payload.name.trim().to_string();
    if name.is_empty() || name.len() > 64 {
        return (
            StatusCode::BAD_REQUEST,
            "API key name must be between 1 and 64 characters",
        )
            .into_response();
    }

    let Ok(id) = generate_random_hex(8) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed generating key ID",
        )
            .into_response();
    };
    let Ok(raw_secret) = generate_random_hex(20) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed generating API key",
        )
            .into_response();
    };

    let created_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    let entry = ApiKeyEntry {
        id,
        name,
        key: format!("strem_{raw_secret}"),
        created_at,
        enabled: true,
    };

    let mut cfg = state.config.write().await;
    if cfg.api_keys.len() >= MAX_API_KEYS {
        return (
            StatusCode::BAD_REQUEST,
            "Maximum number of API keys (50) reached",
        )
            .into_response();
    }

    let mut next_cfg = cfg.clone();
    next_cfg.api_keys.push(entry.clone());

    if let Err(e) = save_config(&state, &next_cfg).await {
        eprintln!("[ERROR] Failed to persist config: {e}");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to persist configuration",
        )
            .into_response();
    }

    *cfg = next_cfg;
    let body = CreateApiKeyResponse {
        created: entry,
        state: build_keys_response(&state, &cfg),
    };
    (StatusCode::CREATED, Json(body)).into_response()
}

async fn toggle_api_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<ToggleApiKeyPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let target = payload.id.trim();
    let mut cfg = state.config.write().await;
    let mut next_cfg = cfg.clone();

    let Some(entry) = next_cfg.api_keys.iter_mut().find(|k| k.id == target) else {
        return (StatusCode::NOT_FOUND, "API key not found").into_response();
    };

    if entry.enabled != payload.enabled {
        entry.enabled = payload.enabled;
        if let Err(e) = save_config(&state, &next_cfg).await {
            eprintln!("[ERROR] Failed to persist config: {e}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to persist configuration",
            )
                .into_response();
        }
        *cfg = next_cfg;
    }

    Json(build_keys_response(&state, &cfg)).into_response()
}

async fn delete_api_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<DeleteApiKeyPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let target = payload.id.trim();
    let mut cfg = state.config.write().await;
    let mut next_cfg = cfg.clone();
    next_cfg.api_keys.retain(|k| k.id != target);

    if next_cfg.api_keys.len() != cfg.api_keys.len() {
        if let Err(e) = save_config(&state, &next_cfg).await {
            eprintln!("[ERROR] Failed to persist config: {e}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to persist configuration",
            )
                .into_response();
        }
        *cfg = next_cfg;
    }

    Json(build_keys_response(&state, &cfg)).into_response()
}

async fn resolve_title_via_cinemeta(
    state: &AppState,
    media_type: &str,
    query: &str,
) -> Result<Vec<CinemetaMatch>, (StatusCode, &'static str)> {
    let base = state.cinemeta_base.trim_end_matches('/');
    let encoded = urlencoding::encode(query);
    let endpoint = format!("{base}/catalog/{media_type}/top/search={encoded}.json");
    let url =
        Url::parse(&endpoint).map_err(|_| (StatusCode::BAD_REQUEST, "Invalid search query"))?;

    let bytes = fetch_limited_bytes(
        &state.http,
        url,
        MAX_MANIFEST_BYTES,
        state.allow_private_networks,
    )
    .await
    .map_err(|e| {
        eprintln!("[WARN] Cinemeta lookup failed: {e}");
        (
            StatusCode::BAD_GATEWAY,
            "Failed to search title via Cinemeta",
        )
    })?;

    let parsed: CinemetaCatalogResponse = serde_json::from_slice(&bytes)
        .map_err(|_| (StatusCode::BAD_GATEWAY, "Invalid Cinemeta response"))?;

    let matches: Vec<CinemetaMatch> = parsed
        .metas
        .into_iter()
        .filter_map(|m| {
            let imdb_id = m.id.as_deref().and_then(sanitize_imdb_id)?;
            let name = m
                .name
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())?;
            let year = m
                .release_info
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            Some(CinemetaMatch {
                imdb_id,
                name,
                year,
            })
        })
        .take(5)
        .collect();

    if matches.is_empty() {
        return Err((
            StatusCode::NOT_FOUND,
            "No matching movie or show found for that title",
        ));
    }

    Ok(matches)
}

async fn resolve_imdb_title_via_cinemeta(
    state: &AppState,
    media_type: &str,
    imdb_id: &str,
) -> Option<String> {
    let base = state.cinemeta_base.trim_end_matches('/');
    let endpoint = format!("{base}/meta/{media_type}/{imdb_id}.json");
    let url = Url::parse(&endpoint).ok()?;
    let bytes = fetch_limited_bytes(
        &state.http,
        url,
        MAX_MANIFEST_BYTES,
        state.allow_private_networks,
    )
    .await
    .ok()?;
    let parsed: CinemetaMetaLookupResponse = serde_json::from_slice(&bytes).ok()?;
    parsed
        .meta?
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn test_manifests(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<TestManifestsPayload>,
) -> Response {
    if !verify_ui_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    let media_type = match payload.media_type.trim() {
        "series" => "series",
        _ => "movie",
    };

    let query = payload.query.trim();
    if query.is_empty() || query.len() > 200 {
        return (
            StatusCode::BAD_REQUEST,
            "Enter an IMDb ID or a movie/show name",
        )
            .into_response();
    }

    let (imdb_id, resolved_title, resolved_year, matches) =
        if let Some(id) = sanitize_imdb_id(query) {
            let meta_title = resolve_imdb_title_via_cinemeta(&state, media_type, &id).await;
            (id, meta_title, None, Vec::new())
        } else {
            match resolve_title_via_cinemeta(&state, media_type, query).await {
                Ok(m) => {
                    let top = m[0].clone();
                    (top.imdb_id, Some(top.name), top.year, m)
                }
                Err((status, msg)) => return (status, msg).into_response(),
            }
        };

    let (stream_id, req_season_test, req_ep_test) = if media_type == "series" {
        let Some(s) = sanitize_positive_num(payload.season.as_ref(), "1") else {
            return (StatusCode::BAD_REQUEST, "Invalid season number").into_response();
        };
        let Some(e) = sanitize_positive_num(payload.ep.as_ref(), "1") else {
            return (StatusCode::BAD_REQUEST, "Invalid episode number").into_response();
        };
        (format!("{imdb_id}:{s}:{e}"), Some(s), Some(e))
    } else {
        (imdb_id.clone(), None, None)
    };

    let requested: HashSet<String> = payload
        .manifest_urls
        .into_iter()
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty())
        .collect();

    let all_manifests = state.config.read().await.manifests.clone();
    let targets: Vec<ManifestEntry> = if requested.is_empty() {
        all_manifests.into_iter().filter(|m| m.enabled).collect()
    } else {
        all_manifests
            .into_iter()
            .filter(|m| requested.contains(&m.manifest_url))
            .collect()
    };

    if targets.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            "Select at least one configured manifest to test",
        )
            .into_response();
    }

    let tasks = targets.into_iter().map(|entry| {
        let http = state.http.clone();
        let allow_private = state.allow_private_networks;
        let m_type = media_type.to_string();
        let s_id = stream_id.clone();
        let r_title = resolved_title.clone();
        let s_opt = req_season_test.clone();
        let e_opt = req_ep_test.clone();
        async move {
            let start = Instant::now();
            let Some(endpoint) = build_stream_url(&entry.manifest_url, &m_type, &s_id) else {
                return ManifestTestResult {
                    name: entry.name,
                    manifest_url: entry.manifest_url,
                    enabled: entry.enabled,
                    ok: false,
                    latency_ms: start.elapsed().as_millis() as u64,
                    stream_count: 0,
                    error: Some("Invalid manifest URL format".to_string()),
                    streams: Vec::new(),
                };
            };

            let bytes =
                match fetch_limited_bytes(&http, endpoint, MAX_STREAM_BYTES, allow_private).await {
                    Ok(b) => b,
                    Err(err) => {
                        return ManifestTestResult {
                            name: entry.name,
                            manifest_url: entry.manifest_url,
                            enabled: entry.enabled,
                            ok: false,
                            latency_ms: start.elapsed().as_millis() as u64,
                            stream_count: 0,
                            error: Some(err),
                            streams: Vec::new(),
                        };
                    }
                };

            let latency_ms = start.elapsed().as_millis() as u64;
            let body: StremioStreamResponse = match serde_json::from_slice(&bytes) {
                Ok(b) => b,
                Err(_) => {
                    return ManifestTestResult {
                        name: entry.name,
                        manifest_url: entry.manifest_url,
                        enabled: entry.enabled,
                        ok: false,
                        latency_ms,
                        stream_count: 0,
                        error: Some("Invalid stream JSON from addon".to_string()),
                        streams: Vec::new(),
                    };
                }
            };

            let stream_count = body.streams.len();
            let previews: Vec<StreamPreview> = body
                .streams
                .into_iter()
                .take(8)
                .filter_map(|st| {
                    let parsed = parse_stream_entry(
                        st,
                        r_title.as_deref(),
                        s_opt.as_deref(),
                        e_opt.as_deref(),
                    )?;
                    Some(StreamPreview {
                        title: parsed.clean_title,
                        size_bytes: parsed.size_bytes,
                        seeders: parsed.seeders,
                        kind: if parsed.is_torrent { "torrent" } else { "http" },
                    })
                })
                .collect();

            ManifestTestResult {
                name: entry.name,
                manifest_url: entry.manifest_url,
                enabled: entry.enabled,
                ok: true,
                latency_ms,
                stream_count,
                error: None,
                streams: previews,
            }
        }
    });

    let results = join_all(tasks).await;

    Json(TestManifestsResponse {
        imdb_id,
        resolved_title,
        resolved_year,
        matches,
        results,
    })
    .into_response()
}

fn sanitize_imdb_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let digits = trimmed.strip_prefix("tt").unwrap_or(trimmed);
    if digits.len() < 5 || digits.len() > 12 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(format!("tt{digits}"))
}

fn sanitize_positive_num(raw: Option<&String>, default: &str) -> Option<String> {
    match raw {
        None => Some(default.to_string()),
        Some(v) if v.trim().is_empty() => Some(default.to_string()),
        Some(v) => {
            let trimmed = v.trim();
            if trimmed.len() <= 5 && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                Some(trimmed.to_string())
            } else {
                None
            }
        }
    }
}

fn build_stream_url(manifest_url: &str, media_type: &str, stream_id: &str) -> Option<Url> {
    let mut url = Url::parse(manifest_url).ok()?;
    let path = url.path().to_string();
    let base_path = path.strip_suffix("/manifest.json")?;
    url.set_path(&format!("{base_path}/stream/{media_type}/{stream_id}.json"));
    Some(url)
}

fn is_valid_info_hash(raw: &str) -> bool {
    let len = raw.len();
    (len == 40 && raw.bytes().all(|b| b.is_ascii_hexdigit()))
        || (len == 32
            && raw
                .bytes()
                .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'2'..=b'7')))
}

fn parse_size_from_text(text: &str) -> Option<u64> {
    let lower = text.to_ascii_lowercase();
    for (unit, mult) in [
        ("tib", 1024f64 * 1024.0 * 1024.0 * 1024.0),
        ("tb", 1024f64 * 1024.0 * 1024.0 * 1024.0),
        ("gib", 1024f64 * 1024.0 * 1024.0),
        ("gb", 1024f64 * 1024.0 * 1024.0),
        ("mib", 1024f64 * 1024.0),
        ("mb", 1024f64 * 1024.0),
        ("kib", 1024f64),
        ("kb", 1024f64),
    ] {
        for (pos, _) in lower.match_indices(unit) {
            let after = &lower[pos + unit.len()..];
            if after
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphanumeric())
            {
                continue;
            }
            let before = lower[..pos].trim_end();
            let num_start = before
                .rfind(|c: char| !c.is_ascii_digit() && c != '.' && c != ',')
                .map(|idx| idx + 1)
                .unwrap_or(0);
            let raw_num = before[num_start..].trim().replace(',', ".");
            if let Ok(val) = raw_num.parse::<f64>() {
                if val.is_finite() && val > 0.0 {
                    return Some((val * mult) as u64);
                }
            }
        }
    }
    None
}

fn parse_seeders_from_text(text: &str) -> Option<u32> {
    for icon in ['👤', '👥', '🌱'] {
        if let Some(pos) = text.find(icon) {
            let after = text[pos + icon.len_utf8()..].trim_start();
            let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = digits.parse::<u32>() {
                return Some(n);
            }
        }
    }
    let lower = text.to_ascii_lowercase();
    for marker in ["seeders:", "seeds:", "seeders ", "seeds ", "s:"] {
        for (pos, _) in lower.match_indices(marker) {
            if pos > 0
                && lower[..pos]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_ascii_alphanumeric())
            {
                continue;
            }
            let after = lower[pos + marker.len()..].trim_start();
            let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = digits.parse::<u32>() {
                return Some(n);
            }
        }
    }
    None
}

struct ParsedStream {
    clean_title: String,
    link: String,
    info_hash: Option<String>,
    is_torrent: bool,
    size_bytes: Option<u64>,
    seeders: Option<u32>,
    summary: Option<String>,
}

fn extract_btih_from_magnet(magnet: &str) -> Option<String> {
    let query = magnet.split_once('?')?.1;
    for part in query.split('&') {
        if let Some(val) = part.strip_prefix("xt=") {
            let decoded = urlencoding::decode(val).ok()?;
            if let Some(hash) = decoded.strip_prefix("urn:btih:") {
                let trimmed = hash.trim();
                if is_valid_info_hash(trimmed) {
                    return Some(trimmed.to_ascii_lowercase());
                }
            }
        }
    }
    None
}

fn strip_video_extension(s: &str) -> &str {
    let lower = s.to_ascii_lowercase();
    for ext in [".mkv", ".mp4", ".avi", ".m4v", ".mov", ".webm", ".ts"] {
        if lower.ends_with(ext) {
            return &s[..s.len() - ext.len()];
        }
    }
    s
}

fn clean_filename_candidate(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let chosen = if let Some((parent, leaf)) = trimmed.rsplit_once('/') {
        let leaf_clean = strip_video_extension(leaf.trim()).trim();
        let parent_clean = parent.trim();
        if leaf_clean.len() < 12 && parent_clean.len() > leaf_clean.len() {
            parent_clean
        } else {
            leaf_clean
        }
    } else {
        strip_video_extension(trimmed).trim()
    };
    if chosen.len() < 4 {
        return None;
    }
    Some(chosen.to_string())
}

fn strip_leading_metadata_icons(s: &str) -> &str {
    s.trim_start_matches(|c: char| {
        matches!(
            c,
            '📂' | '📄'
                | '🎬'
                | '🎥'
                | '🎞'
                | '📺'
                | '⚡'
                | '🔗'
                | '🧲'
                | '💾'
                | '👤'
                | '👥'
                | '🌱'
                | '🎵'
                | '🔊'
                | '🌐'
                | '⚙'
                | '🔍'
                | '\u{fe0f}'
        ) || c.is_whitespace()
    })
    .trim()
}

fn looks_like_metadata_line(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return true;
    }
    if let Some(first) = trimmed.chars().next() {
        if !first.is_alphanumeric() && first != '[' && first != '(' {
            return true;
        }
    }
    if trimmed.chars().any(|c| {
        matches!(
            c,
            '📺' | '🎞' | '🎵' | '🔊' | '💾' | '👤' | '👥' | '🌱' | '⚙' | '🔗' | '🧲'
        )
    }) {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    let words: Vec<&str> = lower.split_whitespace().collect();
    !words.is_empty()
        && words.iter().all(|w| {
            matches!(
                *w,
                "4k" | "2160p"
                    | "1080p"
                    | "720p"
                    | "480p"
                    | "hdrip"
                    | "webrip"
                    | "web-dl"
                    | "webdl"
                    | "bluray"
                    | "bdrip"
                    | "cam"
                    | "ts"
                    | "telesync"
                    | "scr"
                    | "x264"
                    | "x265"
                    | "h264"
                    | "h265"
                    | "hevc"
                    | "avc"
                    | "aac"
                    | "ac3"
                    | "dts"
                    | "hdr"
                    | "hdr10"
                    | "dv"
                    | "remux"
            )
        })
}

fn pick_clean_title(
    title: Option<&str>,
    description: Option<&str>,
    filename: Option<&str>,
    name: Option<&str>,
) -> String {
    let text_sources: Vec<&str> = [title, description]
        .into_iter()
        .flatten()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    // 1. Prefer explicit folder/file lines (e.g. `📂 Release.Name` or `📄 Release.Name`)
    for src in &text_sources {
        for line in src.lines().map(str::trim) {
            if line.starts_with('📂') || line.starts_with('📄') {
                let cleaned = strip_leading_metadata_icons(line);
                if let Some(candidate) = clean_filename_candidate(cleaned) {
                    if !looks_like_metadata_line(&candidate) {
                        return candidate;
                    }
                }
            }
        }
    }

    // 2. Check line 1 of title/description if it's already a clean release title
    for src in &text_sources {
        if let Some(first_line) = src.lines().map(str::trim).find(|l| !l.is_empty()) {
            if !looks_like_metadata_line(first_line) {
                return first_line.to_string();
            }
        }
    }

    // 3. Fall back to Stremio's `behaviorHints.filename`
    if let Some(fname) = filename.and_then(clean_filename_candidate) {
        if !looks_like_metadata_line(&fname) {
            return fname;
        }
    }

    // 4. Scan remaining lines of title/description for any non-metadata line
    for src in &text_sources {
        for line in src.lines().map(str::trim).filter(|l| !l.is_empty()) {
            if !looks_like_metadata_line(line) {
                return line.to_string();
            }
        }
    }

    // 5. Final fallback: strip icons from first available text or name
    for src in text_sources
        .into_iter()
        .chain(name.map(str::trim).filter(|s| !s.is_empty()))
    {
        if let Some(first_line) = src.lines().map(str::trim).find(|l| !l.is_empty()) {
            let stripped = strip_leading_metadata_icons(first_line);
            if !stripped.is_empty() {
                return stripped.to_string();
            }
            return first_line.to_string();
        }
    }

    "Unknown Release".to_string()
}

fn has_meta_token(haystack_lower: &str, token: &str) -> bool {
    for (idx, _) in haystack_lower.match_indices(token) {
        let before_ok = idx == 0
            || haystack_lower[..idx]
                .chars()
                .next_back()
                .is_some_and(|c| !c.is_ascii_alphanumeric());
        let after = &haystack_lower[idx + token.len()..];
        let after_ok = after.is_empty()
            || after
                .chars()
                .next()
                .is_some_and(|c| !c.is_ascii_alphanumeric() && c != '+');
        if before_ok && after_ok {
            return true;
        }
    }
    false
}

fn has_any_meta_token(haystack_lower: &str, tokens: &[&str]) -> bool {
    tokens.iter().any(|t| has_meta_token(haystack_lower, t))
}

fn enrich_clean_title(base: &str, combined_meta: &str) -> String {
    let base_lower = base.to_ascii_lowercase();
    let meta_lower = combined_meta.to_ascii_lowercase();
    let mut additions: Vec<&str> = Vec::new();

    let has_res = has_any_meta_token(
        &base_lower,
        &["2160p", "4k", "1080p", "720p", "480p", "360p"],
    );
    if !has_res {
        for (needle, label) in [
            ("2160p", "2160p"),
            ("4k", "2160p"),
            ("1080p", "1080p"),
            ("720p", "720p"),
            ("480p", "480p"),
        ] {
            if has_meta_token(&meta_lower, needle) {
                additions.push(label);
                break;
            }
        }
    }

    let has_source = has_any_meta_token(
        &base_lower,
        &[
            "remux", "bluray", "blu-ray", "bdrip", "brrip", "web-dl", "webdl", "webrip", "hdrip",
            "hdtv", "dvdrip", "cam", "ts", "telesync", "scr", "screener",
        ],
    );
    if !has_source {
        for (needle, label) in [
            ("remux", "REMUX"),
            ("bluray", "BluRay"),
            ("blu-ray", "BluRay"),
            ("web-dl", "WEB-DL"),
            ("webdl", "WEB-DL"),
            ("webrip", "WEBRip"),
            ("hdrip", "HDRip"),
            ("hdtv", "HDTV"),
        ] {
            if has_meta_token(&meta_lower, needle) {
                additions.push(label);
                break;
            }
        }
    }

    let has_dv = has_any_meta_token(&base_lower, &["dv", "dovi", "dolby vision", "dolby.vision"]);
    if !has_dv && has_any_meta_token(&meta_lower, &["dv", "dovi", "dolby vision", "dolby.vision"]) {
        additions.push("DV");
    }

    let has_hdr = has_any_meta_token(&base_lower, &["hdr10+", "hdr10plus", "hdr10", "hdr", "hlg"]);
    if !has_hdr {
        for (needle, label) in [
            ("hdr10+", "HDR10+"),
            ("hdr10plus", "HDR10+"),
            ("hdr10", "HDR10"),
            ("hdr", "HDR"),
        ] {
            if has_meta_token(&meta_lower, needle) {
                additions.push(label);
                break;
            }
        }
    }

    let has_vcodec = has_any_meta_token(
        &base_lower,
        &[
            "x265", "h265", "h.265", "hevc", "x264", "h264", "h.264", "avc", "av1", "xvid",
        ],
    );
    if !has_vcodec {
        for (needles, label) in [
            (&["x265", "h265", "h.265", "hevc"][..], "HEVC"),
            (&["x264", "h264", "h.264", "avc"][..], "x264"),
            (&["av1"][..], "AV1"),
        ] {
            if has_any_meta_token(&meta_lower, needles) {
                additions.push(label);
                break;
            }
        }
    }

    // Add missing audio codec when the base title didn't already look like a full scene release
    if !has_res || !has_vcodec {
        let has_audio = has_any_meta_token(
            &base_lower,
            &[
                "atmos", "truehd", "dts-hd", "dtshd", "dts", "ddp5.1", "ddp", "dd+", "eac3", "ac3",
                "dd5.1", "aac", "flac", "opus",
            ],
        );
        if !has_audio {
            for (needles, label) in [
                (&["atmos"][..], "Atmos"),
                (&["truehd"][..], "TrueHD"),
                (&["dts-hd", "dtshd"][..], "DTS-HD"),
                (&["dts"][..], "DTS"),
                (&["ddp5.1", "ddp", "dd+", "eac3"][..], "DDP"),
                (&["ac3", "dd5.1"][..], "AC3"),
                (&["aac"][..], "AAC"),
                (&["flac"][..], "FLAC"),
            ] {
                if has_any_meta_token(&meta_lower, needles) {
                    additions.push(label);
                    break;
                }
            }
        }
    }

    // Extract language hints only from explicit metadata/icon lines
    let lang_lines: String = combined_meta
        .lines()
        .filter(|l| {
            let trimmed = l.trim();
            looks_like_metadata_line(trimmed)
                || trimmed.contains('🌐')
                || trimmed.contains('🔊')
                || trimmed.contains("lang")
                || trimmed.contains("audio")
        })
        .collect::<Vec<_>>()
        .join("\n")
        .to_ascii_lowercase();

    if !lang_lines.is_empty() {
        for (needles, check_present, label) in [
            (
                &["dual audio", "dual-audio"][..],
                &["dual audio", "dual"][..],
                "Dual.Audio",
            ),
            (&["multi"][..], &["multi"][..], "Multi"),
            (&["english"][..], &["english", "eng", "en"][..], "English"),
            (&["hindi"][..], &["hindi", "hin", "hi"][..], "Hindi"),
            (&["tamil"][..], &["tamil", "tam"][..], "Tamil"),
            (&["telugu"][..], &["telugu", "tel"][..], "Telugu"),
            (
                &["spanish"][..],
                &["spanish", "esp", "spa", "es"][..],
                "Spanish",
            ),
            (
                &["french"][..],
                &["french", "fre", "fra", "fr"][..],
                "French",
            ),
            (&["italian"][..], &["italian", "ita", "it"][..], "Italian"),
            (
                &["german"][..],
                &["german", "ger", "deu", "de"][..],
                "German",
            ),
            (
                &["japanese"][..],
                &["japanese", "jpn", "ja"][..],
                "Japanese",
            ),
            (&["korean"][..], &["korean", "kor", "ko"][..], "Korean"),
        ] {
            if has_any_meta_token(&lang_lines, needles)
                && !has_any_meta_token(&base_lower, check_present)
                && !additions.contains(&label)
            {
                additions.push(label);
            }
        }
    }

    if additions.is_empty() {
        base.to_string()
    } else {
        format!("{base} {}", additions.join(" "))
    }
}

fn build_stream_summary(title: &str, combined_meta: &str) -> Option<String> {
    let lines: Vec<&str> = combined_meta
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && *l != title)
        .collect();
    if lines.is_empty() {
        None
    } else {
        let joined = lines.join(" | ");
        let clipped: String = joined.chars().take(220).collect();
        Some(clipped)
    }
}

fn looks_like_server_label(clean_title: &str, media_title: Option<&str>) -> bool {
    let lower = clean_title.to_ascii_lowercase();
    if let Some(mt) = media_title {
        if let Some(first_word) = mt
            .split(|c: char| !c.is_alphanumeric())
            .find(|w| w.len() >= 3)
        {
            if lower.contains(&first_word.to_ascii_lowercase()) {
                return false;
            }
        }
    }
    has_any_meta_token(
        &lower,
        &[
            "server",
            "mirror",
            "link",
            "stream",
            "backup",
            "hls",
            "m3u8",
            "embed",
            "playdesi",
            "desiflix",
            "daily soaps",
        ],
    )
}

fn parse_stream_entry(
    st: StremioStream,
    media_title: Option<&str>,
    season: Option<&str>,
    episode: Option<&str>,
) -> Option<ParsedStream> {
    let filename = st
        .behavior_hints
        .as_ref()
        .and_then(|b| b.filename.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let combined_meta = [
        st.title.as_deref(),
        st.description.as_deref(),
        st.name.as_deref(),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n");

    let base_title = pick_clean_title(
        st.title.as_deref(),
        st.description.as_deref(),
        filename,
        st.name.as_deref(),
    );
    let mut clean_title = enrich_clean_title(&base_title, &combined_meta);

    if let Some(mt) = media_title.map(str::trim).filter(|s| !s.is_empty()) {
        if looks_like_server_label(&clean_title, Some(mt)) {
            let dot_name = mt.split_whitespace().collect::<Vec<_>>().join(".");
            let prefix = match (season, episode) {
                (Some(s), Some(e)) => {
                    let s_num: u32 = s.parse().unwrap_or(1);
                    let e_num: u32 = e.parse().unwrap_or(1);
                    format!("{dot_name}.S{s_num:02}E{e_num:02}")
                }
                _ => dot_name,
            };
            let suffix = clean_title
                .replace(['·', '•'], " ")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            clean_title = format!("{prefix} {suffix}");
        }
    }

    let size_bytes = st
        .behavior_hints
        .as_ref()
        .and_then(|b| {
            b.video_size
                .filter(|&s| s > 0)
                .or(b.file_size.filter(|&s| s > 0))
                .or(b.size.filter(|&s| s > 0))
        })
        .or_else(|| parse_size_from_text(&combined_meta));

    let (link, info_hash, is_torrent) = if let Some(raw_hash) = st.info_hash {
        let trimmed = raw_hash.trim();
        if !is_valid_info_hash(trimmed) {
            return None;
        }
        let h = trimmed.to_ascii_lowercase();
        let mut magnet = format!(
            "magnet:?xt=urn:btih:{}&dn={}",
            h,
            urlencoding::encode(&clean_title)
        );
        for src in st
            .sources
            .iter()
            .filter_map(|s| s.strip_prefix("tracker:"))
            .take(8)
        {
            magnet.push_str("&tr=");
            magnet.push_str(&urlencoding::encode(src.trim()));
        }
        (magnet, Some(h), true)
    } else {
        let u = st.url?;
        let u_trimmed = u.trim();
        if u_trimmed.len() >= 7 && u_trimmed[..7].eq_ignore_ascii_case("magnet:") {
            let normalized_magnet = format!("magnet:{}", &u_trimmed[7..]);
            let hash = extract_btih_from_magnet(&normalized_magnet);
            (normalized_magnet, hash, true)
        } else {
            let parsed = Url::parse(u_trimmed).ok()?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return None;
            }
            let lower_full = u_trimmed.to_ascii_lowercase();
            let lower_path = parsed.path().to_ascii_lowercase();
            let filename_is_torrent = filename
                .map(|f| f.to_ascii_lowercase().ends_with(".torrent"))
                .unwrap_or(false);
            let is_dot_torrent = lower_path.ends_with(".torrent")
                || lower_full.contains(".torrent?")
                || lower_full.contains(".torrent&")
                || lower_path.contains("/torrent/")
                || filename_is_torrent;
            (u_trimmed.to_string(), None, is_dot_torrent)
        }
    };

    let is_cached_debrid = combined_meta.contains('⚡') || {
        let lower = combined_meta.to_ascii_lowercase();
        [
            "[rd+]", "[ad+]", "[tb+]", "[pm+]", "[dl+]", "[ed+]", "cached", "instant",
        ]
        .iter()
        .any(|m| lower.contains(m))
    };
    let seeders =
        parse_seeders_from_text(&combined_meta).or(Some(if !is_torrent || is_cached_debrid {
            100
        } else {
            1
        }));
    let summary = build_stream_summary(&base_title, &combined_meta);

    Some(ParsedStream {
        clean_title,
        link,
        info_hash,
        is_torrent,
        size_bytes,
        seeders,
        summary,
    })
}

fn extract_season_ep_from_query(raw: &str) -> (String, Option<(String, String)>) {
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    let mut kept = Vec::with_capacity(tokens.len());
    let mut found: Option<(String, String)> = None;

    for tok in tokens {
        let lower = tok.to_ascii_lowercase();
        if found.is_none() {
            if let Some(rest) = lower.strip_prefix('s') {
                if let Some((s_part, e_part)) = rest.split_once('e') {
                    if !s_part.is_empty()
                        && !e_part.is_empty()
                        && s_part.bytes().all(|b| b.is_ascii_digit())
                        && e_part.bytes().all(|b| b.is_ascii_digit())
                    {
                        let s_num = s_part.trim_start_matches('0');
                        let e_num = e_part.trim_start_matches('0');
                        found = Some((
                            if s_num.is_empty() { "0" } else { s_num }.to_string(),
                            if e_num.is_empty() { "1" } else { e_num }.to_string(),
                        ));
                        continue;
                    }
                }
            }
        }
        kept.push(tok);
    }

    let cleaned = kept.join(" ").trim().to_string();
    (
        if cleaned.is_empty() {
            raw.trim().to_string()
        } else {
            cleaned
        },
        found,
    )
}

async fn torznab_api(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    if !verify_torznab_api_key(&state, &params, &headers).await {
        println!("[API] unauthorized (missing or invalid API key)");
        return xml_response(
            StatusCode::UNAUTHORIZED,
            r#"<?xml version="1.0" encoding="UTF-8"?><error code="100" description="Incorrect API key"/>"#,
        );
    }

    let t = params
        .get("t")
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if t == "caps" {
        let caps = r#"<?xml version="1.0" encoding="UTF-8"?>
<caps>
  <server version="1.1" title="Stremnab"/>
  <limits max="100" default="50"/>
  <registration available="no" open="no"/>
  <searching>
    <search available="yes" supportedParams="q"/>
    <tv-search available="yes" supportedParams="q,imdbid,season,ep"/>
    <movie-search available="yes" supportedParams="q,imdbid"/>
  </searching>
  <categories>
    <category id="2000" name="Movies">
      <subcat id="2010" name="Movies/Foreign"/>
      <subcat id="2030" name="Movies/SD"/>
      <subcat id="2040" name="Movies/HD"/>
      <subcat id="2045" name="Movies/UHD"/>
      <subcat id="2050" name="Movies/BluRay"/>
      <subcat id="2060" name="Movies/3D"/>
    </category>
    <category id="5000" name="TV">
      <subcat id="5020" name="TV/Foreign"/>
      <subcat id="5030" name="TV/SD"/>
      <subcat id="5040" name="TV/HD"/>
      <subcat id="5045" name="TV/UHD"/>
      <subcat id="5070" name="TV/Anime"/>
    </category>
  </categories>
</caps>"#;
        println!("[API] t=caps -> 200");
        return xml_response(StatusCode::OK, caps);
    }

    let cat_param = params.get("cat").map(String::as_str).unwrap_or("");
    let wants_tv = t == "tvsearch"
        || t == "tv-search"
        || cat_param.split(',').any(|c| c.trim().starts_with('5'));

    let raw_imdb = params
        .get("imdbid")
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let raw_q = params.get("q").map(String::as_str).unwrap_or("").trim();

    let (clean_q, q_se) = extract_season_ep_from_query(raw_q);
    let is_tv = wants_tv || q_se.is_some();

    let primary_type = if is_tv { "series" } else { "movie" };
    let (imdb_id, resolved_media_title) = if !raw_imdb.is_empty() {
        match sanitize_imdb_id(raw_imdb) {
            Some(id) => {
                let title = resolve_imdb_title_via_cinemeta(&state, primary_type, &id).await;
                (id, title)
            }
            None => {
                return xml_response(
                    StatusCode::BAD_REQUEST,
                    r#"<?xml version="1.0" encoding="UTF-8"?><error code="201" description="Invalid imdbid parameter"/>"#,
                );
            }
        }
    } else if !clean_q.is_empty() {
        if let Some(id) = sanitize_imdb_id(&clean_q) {
            let title = resolve_imdb_title_via_cinemeta(&state, primary_type, &id).await;
            (id, title)
        } else {
            match resolve_title_via_cinemeta(&state, primary_type, &clean_q).await {
                Ok(m) => (m[0].imdb_id.clone(), Some(m[0].name.clone())),
                Err(_) if !is_tv && t == "search" => {
                    match resolve_title_via_cinemeta(&state, "series", &clean_q).await {
                        Ok(m) => (m[0].imdb_id.clone(), Some(m[0].name.clone())),
                        Err(_) => {
                            println!("[API] t={t} q={raw_q:?} -> 0 items (title not found)");
                            return xml_response(StatusCode::OK, &render_rss(&[]));
                        }
                    }
                }
                Err(_) => {
                    println!("[API] t={t} q={raw_q:?} -> 0 items (title not found)");
                    return xml_response(StatusCode::OK, &render_rss(&[]));
                }
            }
        }
    } else {
        // Return empty RSS feed for generic connectivity tests without imdbid or q
        println!("[API] t={t} (connectivity check) -> 0 items");
        return xml_response(StatusCode::OK, &render_rss(&[]));
    };

    let (media_type, stream_id, category, req_season, req_ep) = if is_tv {
        let default_s = q_se.as_ref().map(|(s, _)| s.as_str()).unwrap_or("1");
        let default_e = q_se.as_ref().map(|(_, e)| e.as_str()).unwrap_or("1");
        let Some(s) = sanitize_positive_num(params.get("season"), default_s) else {
            return xml_response(
                StatusCode::BAD_REQUEST,
                r#"<?xml version="1.0" encoding="UTF-8"?><error code="201" description="Invalid season parameter"/>"#,
            );
        };
        let Some(e) = sanitize_positive_num(params.get("ep"), default_e) else {
            return xml_response(
                StatusCode::BAD_REQUEST,
                r#"<?xml version="1.0" encoding="UTF-8"?><error code="201" description="Invalid ep parameter"/>"#,
            );
        };
        (
            "series",
            format!("{imdb_id}:{s}:{e}"),
            "5000",
            Some(s),
            Some(e),
        )
    } else {
        ("movie", imdb_id.clone(), "2000", None, None)
    };

    let limit = params
        .get("limit")
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|n| n.clamp(1, MAX_LIMIT))
        .unwrap_or(DEFAULT_LIMIT);
    let offset = params
        .get("offset")
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0);

    let cache_key = format!("{media_type}:{stream_id}");
    let ttl = Duration::from_secs(CACHE_TTL_SECS);

    // 1. Return cached items if still fresh (respecting requested offset/limit)
    {
        let cache_read = state.cache.read().await;
        if let Some((inserted_at, cached_items)) = cache_read.get(&cache_key) {
            if inserted_at.elapsed() < ttl {
                let sliced = slice_items(cached_items, offset, limit);
                println!(
                    "[API] t={t} {cache_key} -> {} item(s) (cache=hit)",
                    sliced.len()
                );
                let xml = render_rss(sliced);
                return xml_response(StatusCode::OK, &xml);
            }
        }
    }

    // 2. Otherwise fan out to enabled manifests, build `items`, and store in bounded cache
    let manifests: Vec<ManifestEntry> = state
        .config
        .read()
        .await
        .manifests
        .iter()
        .filter(|m| m.enabled)
        .cloned()
        .collect();

    let tasks = manifests.into_iter().map(|entry| {
        let http = state.http.clone();
        let allow_private = state.allow_private_networks;
        let m_type = media_type.to_string();
        let s_id = stream_id.clone();
        let cat = category.to_string();
        async move {
            let endpoint = build_stream_url(&entry.manifest_url, &m_type, &s_id)?;
            let bytes =
                match fetch_limited_bytes(&http, endpoint, MAX_STREAM_BYTES, allow_private).await {
                    Ok(b) => b,
                    Err(err) => {
                        eprintln!("[WARN] Addon '{}' stream fetch error: {err}", entry.name);
                        return None;
                    }
                };
            let body: StremioStreamResponse = serde_json::from_slice(&bytes).ok()?;
            Some((entry.name, cat, body.streams))
        }
    });

    let results = join_all(tasks).await;
    let imdb_numeric = imdb_id.strip_prefix("tt").unwrap_or(&imdb_id).to_string();
    let mut per_addon_items: Vec<Vec<TorznabItem>> = Vec::new();
    let mut had_upstream_error = false;

    for res in results {
        let Some((addon_name, cat, streams)) = res else {
            had_upstream_error = true;
            continue;
        };
        let mut addon_items = Vec::new();
        for st in streams {
            let Some(parsed) = parse_stream_entry(
                st,
                resolved_media_title.as_deref(),
                req_season.as_deref(),
                req_ep.as_deref(),
            ) else {
                continue;
            };
            if state.torrents_only && !parsed.is_torrent {
                continue;
            }
            let title = if state.addon_tag_in_title {
                format!("{} [{addon_name}]", parsed.clean_title)
            } else {
                parsed.clean_title
            };
            addon_items.push(TorznabItem {
                title,
                link: parsed.link,
                category: cat.clone(),
                media_type: media_type.to_string(),
                source_name: Some(addon_name.clone()),
                details: parsed.summary,
                is_torrent: parsed.is_torrent,
                info_hash: parsed.info_hash,
                size_bytes: parsed.size_bytes,
                seeders: parsed.seeders,
                imdb_id: Some(imdb_numeric.clone()),
                season: req_season.clone(),
                episode: req_ep.clone(),
            });
        }
        if !addon_items.is_empty() {
            per_addon_items.push(addon_items);
        }
    }

    let mut items = interleave_addon_items(per_addon_items);

    let probe_indices: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, it)| !it.is_torrent && it.size_bytes.is_none())
        .map(|(idx, _)| idx)
        .take(MAX_SIZE_PROBES)
        .collect();
    if !probe_indices.is_empty() {
        let probe_tasks = probe_indices.iter().map(|&idx| {
            let http = state.http.clone();
            let link = items[idx].link.clone();
            let allow_private = state.allow_private_networks;
            async move {
                (
                    idx,
                    probe_direct_content_length(&http, &link, allow_private).await,
                )
            }
        });
        for (idx, maybe_len) in join_all(probe_tasks).await {
            if let Some(len) = maybe_len {
                items[idx].size_bytes = Some(len);
            }
        }
    }

    if !had_upstream_error {
        let mut cache_write = state.cache.write().await;
        insert_cache_entry(&mut cache_write, cache_key.clone(), items.clone(), ttl);
    }

    let sliced = slice_items(&items, offset, limit);
    println!(
        "[API] t={t} {cache_key} -> {} item(s) (cache=miss)",
        sliced.len()
    );
    xml_response(StatusCode::OK, &render_rss(sliced))
}

fn interleave_addon_items(per_addon: Vec<Vec<TorznabItem>>) -> Vec<TorznabItem> {
    let total: usize = per_addon.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(total);
    let mut iters: Vec<_> = per_addon.into_iter().map(Vec::into_iter).collect();
    loop {
        let mut progressed = false;
        for it in &mut iters {
            if let Some(item) = it.next() {
                out.push(item);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    out
}

fn slice_items(items: &[TorznabItem], offset: usize, limit: usize) -> &[TorznabItem] {
    if offset >= items.len() {
        &[]
    } else {
        let end = offset.saturating_add(limit).min(items.len());
        &items[offset..end]
    }
}

fn insert_cache_entry(cache: &mut CacheMap, key: String, items: Vec<TorznabItem>, ttl: Duration) {
    cache.retain(|_, (ts, _)| ts.elapsed() < ttl);
    if !cache.contains_key(&key) && cache.len() >= MAX_CACHE_ENTRIES {
        if let Some(oldest_key) = cache
            .iter()
            .min_by_key(|(_, (ts, _))| *ts)
            .map(|(k, _)| k.clone())
        {
            cache.remove(&oldest_key);
        }
    }
    cache.insert(key, (Instant::now(), items));
}

#[derive(Clone)]
struct TorznabItem {
    title: String,
    link: String,
    category: String,
    media_type: String,
    source_name: Option<String>,
    details: Option<String>,
    is_torrent: bool,
    info_hash: Option<String>,
    size_bytes: Option<u64>,
    seeders: Option<u32>,
    imdb_id: Option<String>,
    season: Option<String>,
    episode: Option<String>,
}

fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            // Strip ASCII control characters invalid in XML 1.0
            c if (c as u32) < 0x20 && c != '\t' && c != '\n' && c != '\r' => {}
            c => out.push(c),
        }
    }
    out
}

fn rfc2822_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;

    let dow = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][days.rem_euclid(7) as usize];
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][(m - 1) as usize];

    format!("{dow}, {d:02} {month} {year} {hour:02}:{min:02}:{sec:02} +0000")
}

fn detect_sub_category(base_cat: &str, title: &str) -> Option<&'static str> {
    let lower = title.to_ascii_lowercase();
    let is_tv = base_cat.starts_with('5');
    if has_any_meta_token(&lower, &["2160p", "4k", "uhd"]) {
        Some(if is_tv { "5045" } else { "2045" })
    } else if has_any_meta_token(&lower, &["1080p", "720p"]) {
        Some(if is_tv { "5040" } else { "2040" })
    } else if has_any_meta_token(&lower, &["480p", "360p", "dvdrip", "sd"]) {
        Some(if is_tv { "5030" } else { "2030" })
    } else {
        None
    }
}

fn enclosure_mime_type(link: &str, is_torrent: bool) -> &'static str {
    if is_torrent {
        return "application/x-bittorrent";
    }
    let lower_path = Url::parse(link)
        .map(|u| u.path().to_ascii_lowercase())
        .unwrap_or_else(|_| link.to_ascii_lowercase());
    if lower_path.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower_path.ends_with(".mp4") || lower_path.ends_with(".m4v") {
        "video/mp4"
    } else if lower_path.ends_with(".webm") {
        "video/webm"
    } else if lower_path.ends_with(".avi") {
        "video/x-msvideo"
    } else if lower_path.ends_with(".mov") {
        "video/quicktime"
    } else if lower_path.ends_with(".ts") {
        "video/mp2t"
    } else {
        "application/octet-stream"
    }
}

fn render_rss(items: &[TorznabItem]) -> String {
    let pub_date = rfc2822_now();
    let mut out = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <description>Bridged Stremio addons as a Torznab indexer</description>
"#,
    );

    for item in items {
        let title = escape_xml(&item.title);
        let link = escape_xml(&item.link);
        let length = item.size_bytes.unwrap_or(0);
        let cat_label = if item.category.starts_with('5') {
            "TV"
        } else {
            "Movies"
        };
        let escaped_cat = escape_xml(&item.category);
        let item_type = if item.media_type.is_empty() {
            if item.category.starts_with('5') {
                "series"
            } else {
                "movie"
            }
        } else {
            item.media_type.as_str()
        };
        let enclosure_type = enclosure_mime_type(&item.link, item.is_torrent);
        out.push_str(&format!(
            "    <item>\n      <title>{title}</title>\n      <guid isPermaLink=\"false\">{link}</guid>\n      <link>{link}</link>\n      <comments>{link}</comments>\n      <pubDate>{pub_date}</pubDate>\n      <category>{cat_label}</category>\n      <size>{length}</size>\n      <enclosure url=\"{link}\" length=\"{length}\" type=\"{enclosure_type}\"/>\n      <torznab:attr name=\"category\" value=\"{escaped_cat}\"/>\n"
        ));
        if let Some(subcat) = detect_sub_category(&item.category, &item.title) {
            out.push_str(&format!(
                "      <torznab:attr name=\"category\" value=\"{subcat}\"/>\n"
            ));
        }
        let proto_attr = if item.is_torrent { "torrent" } else { "direct" };
        out.push_str(&format!(
            "      <torznab:attr name=\"type\" value=\"{}\"/>\n      <torznab:attr name=\"protocol\" value=\"{proto_attr}\"/>\n      <torznab:attr name=\"size\" value=\"{length}\"/>\n      <torznab:attr name=\"files\" value=\"1\"/>\n      <torznab:attr name=\"grabs\" value=\"1\"/>\n      <torznab:attr name=\"downloadvolumefactor\" value=\"0\"/>\n      <torznab:attr name=\"uploadvolumefactor\" value=\"1\"/>\n",
            escape_xml(item_type)
        ));

        let proto = if item.is_torrent { "Torrent" } else { "Direct" };
        let mut desc_parts = Vec::new();
        if let Some(source) = &item.source_name {
            let escaped_src = escape_xml(source);
            desc_parts.push(format!("Source: {source} ({proto})"));
            out.push_str(&format!(
                "      <source>{escaped_src}</source>\n      <jackettindexer>{escaped_src}</jackettindexer>\n      <torznab:attr name=\"indexer\" value=\"{escaped_src}\"/>\n"
            ));
        } else {
            desc_parts.push(format!("Type: {proto}"));
        }
        if let Some(details) = &item.details {
            desc_parts.push(details.clone());
        }
        out.push_str(&format!(
            "      <description>{}</description>\n",
            escape_xml(&desc_parts.join(" | "))
        ));

        if item.link.starts_with("magnet:") {
            out.push_str(&format!(
                "      <torznab:attr name=\"magneturl\" value=\"{link}\"/>\n"
            ));
        }
        if let Some(seeders) = item.seeders {
            out.push_str(&format!(
                "      <torznab:attr name=\"seeders\" value=\"{seeders}\"/>\n      <torznab:attr name=\"leechers\" value=\"0\"/>\n      <torznab:attr name=\"peers\" value=\"{seeders}\"/>\n"
            ));
        }
        if let Some(imdb) = &item.imdb_id {
            let escaped_imdb = escape_xml(imdb);
            out.push_str(&format!(
                "      <torznab:attr name=\"imdbid\" value=\"{escaped_imdb}\"/>\n      <torznab:attr name=\"imdb\" value=\"{escaped_imdb}\"/>\n"
            ));
        }
        if let Some(s) = &item.season {
            out.push_str(&format!(
                "      <torznab:attr name=\"season\" value=\"{}\"/>\n",
                escape_xml(s)
            ));
        }
        if let Some(e) = &item.episode {
            out.push_str(&format!(
                "      <torznab:attr name=\"episode\" value=\"{}\"/>\n",
                escape_xml(e)
            ));
        }
        if let Some(hash) = &item.info_hash {
            out.push_str(&format!(
                "      <torznab:attr name=\"infohash\" value=\"{}\"/>\n",
                escape_xml(hash)
            ));
        }
        out.push_str("    </item>\n");
    }

    out.push_str("  </channel>\n</rss>");
    out
}

fn xml_response(status: StatusCode, body: &str) -> Response {
    (
        status,
        [("Content-Type", "application/xml; charset=utf-8")],
        body.to_string(),
    )
        .into_response()
}

async fn ui_page() -> Html<&'static str> {
    Html(
        r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>Stremnab — Stremio → Torznab Bridge</title>
<link rel="icon" type="image/svg+xml" href="/favicon.svg">
<link rel="alternate icon" href="/favicon.ico">
<style>
  :root {
    --md-bg: #101118;
    --md-surface: #171822;
    --md-surface-container: #1d1f2b;
    --md-surface-container-high: #262938;
    --md-surface-container-highest: #313548;
    --md-primary: #d0bcff;
    --md-on-primary: #381e72;
    --md-primary-container: #4f378b;
    --md-on-primary-container: #eaddff;
    --md-secondary-container: #34384c;
    --md-on-secondary-container: #e2e4f3;
    --md-on-surface: #e6e1e5;
    --md-on-surface-variant: #b8b3c2;
    --md-outline: rgba(202, 196, 208, 0.24);
    --md-outline-variant: rgba(202, 196, 208, 0.12);
    --md-success: #6ee7b7;
    --md-success-container: rgba(16, 185, 129, 0.16);
    --md-warn: #fbbf24;
    --md-warn-container: rgba(245, 158, 11, 0.16);
    --md-error: #ffb4ab;
    --md-error-container: rgba(239, 68, 68, 0.16);
    --md-ease: cubic-bezier(0.2, 0, 0, 1);
  }
- { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
  html, body { height: 100%; margin: 0; overflow: hidden; }
  body {
    font-family: "Google Sans", Roboto, Inter, ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif;
    color: var(--md-on-surface);
    line-height: 1.4;
    background:
      radial-gradient(680px 340px at 12% -60px, rgba(208, 188, 255, 0.12), transparent 65%),
      radial-gradient(620px 340px at 90% -40px, rgba(99, 102, 241, 0.10), transparent 65%),
      var(--md-bg);
  }

  .wrap {
    height: 100dvh;
    width: 100%;
    max-width: 1120px;
    min-width: 0;
    margin: 0 auto;
    padding: .7rem .95rem;
    display: flex;
    flex-direction: column;
    gap: .55rem;
    overflow: hidden;
  }

  /* Material Top App Bar */
  .top-bar {
    flex: 0 0 auto;
    min-height: 46px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: .6rem;
    padding: .1rem .15rem;
    min-width: 0;
  }
  .brand { display: flex; align-items: center; gap: .65rem; min-width: 0; }
  .logo {
    width: 36px; height: 36px; border-radius: 12px; flex-shrink: 0;
    overflow: hidden;
    box-shadow: 0 4px 14px rgba(103, 80, 164, 0.38);
  }
  .brand-text { min-width: 0; }
  h1 {
    font-size: 1.14rem; font-weight: 600; margin: 0; letter-spacing: -0.015em;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .brand-sub { font-size: .74rem; color: var(--md-on-surface-variant); margin: 0; }
  .top-actions { display: flex; align-items: center; gap: .45rem; flex-shrink: 0; }

  .pill {
    display: inline-flex; align-items: center; gap: .38rem;
    font-size: .74rem; font-weight: 500; padding: .28rem .66rem;
    border-radius: 9999px; border: 1px solid var(--md-outline-variant);
    background: var(--md-surface-container); color: var(--md-on-surface-variant);
    white-space: nowrap;
  }
  .pill.ok { color: var(--md-success); background: var(--md-success-container); border-color: rgba(110, 231, 183, 0.28); }
  .pill.warn { color: var(--md-warn); background: var(--md-warn-container); border-color: rgba(251, 191, 36, 0.28); }
  .pill.err { color: var(--md-error); background: var(--md-error-container); border-color: rgba(255, 180, 171, 0.28); }
  .dot { width: 6px; height: 6px; border-radius: 50%; background: currentColor; flex-shrink: 0; }

  /* Material Elevated Card & Linked Accordions */
  .m-card {
    background: var(--md-surface-container);
    border: 1px solid var(--md-outline-variant);
    border-radius: 20px;
    min-width: 0;
  }
  .auth-card { flex: 0 0 auto; padding: 1rem 1.15rem; }

  .acc-card {
    flex: 0 0 48px;
    min-height: 48px;
    display: flex;
    flex-direction: column;
    overflow: hidden;
    transition: flex-grow 280ms var(--md-ease), border-color 200ms var(--md-ease), box-shadow 200ms var(--md-ease);
  }
  .acc-card.open {
    flex: 1 1 48px;
    min-height: 48px;
    border-color: rgba(208, 188, 255, 0.22);
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.26);
  }
  .acc-card.collapsed {
    flex: 0 0 48px;
  }

  .acc-head {
    flex: 0 0 48px;
    height: 48px;
    min-height: 48px;
    max-height: 48px;
    padding: 0 .85rem 0 1rem;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: .6rem;
    flex-wrap: nowrap;
    cursor: pointer;
    user-select: none;
    transition: background-color 160ms var(--md-ease);
  }
  .acc-head:hover { background: rgba(208, 188, 255, 0.06); }
  .acc-head:focus-visible { outline: 2px solid var(--md-primary); outline-offset: -2px; }
  .acc-title-wrap {
    min-width: 0; flex: 1 1 auto;
    display: flex; align-items: center; gap: .5rem;
    overflow: hidden; white-space: nowrap;
  }
  .acc-title {
    font-size: .95rem; font-weight: 600; margin: 0;
    letter-spacing: 0.005em;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .acc-badge {
    font-size: .72rem; font-weight: 600;
    color: var(--md-on-secondary-container);
    background: var(--md-surface-container-highest);
    padding: .12rem .52rem; border-radius: 9999px;
    flex-shrink: 0;
  }
  .acc-chevron-wrap {
    width: 30px; height: 30px; border-radius: 9999px; flex-shrink: 0;
    display: grid; place-items: center;
    color: var(--md-on-surface-variant);
    transition: background-color 160ms var(--md-ease);
  }
  .acc-head:hover .acc-chevron-wrap { background: rgba(255, 255, 255, 0.08); color: var(--md-on-surface); }
  .acc-chevron {
    width: 20px; height: 20px;
    transform: rotate(0deg);
    transition: transform 260ms var(--md-ease);
  }
  .acc-card.open .acc-chevron { transform: rotate(180deg); color: var(--md-primary); }

  .acc-body {
    flex: 1 1 0%;
    min-height: 0;
    min-width: 0;
    padding: 0 .9rem .8rem .9rem;
    display: flex;
    flex-direction: column;
    gap: .55rem;
    opacity: 1;
    visibility: visible;
    transition: opacity 200ms var(--md-ease) 40ms, visibility 0s linear 0s;
  }
  .acc-card.collapsed .acc-body {
    opacity: 0;
    pointer-events: none;
    visibility: hidden;
    transition: opacity 110ms var(--md-ease), visibility 0s linear 260ms;
  }

  .scroll-area {
    flex: 1 1 0%;
    min-height: 0;
    min-width: 0;
    overflow-y: auto;
    overflow-x: hidden;
    padding-right: .2rem;
  }
  .scroll-area::-webkit-scrollbar { width: 6px; }
  .scroll-area::-webkit-scrollbar-thumb {
    background: rgba(202, 196, 208, 0.2); border-radius: 9999px;
  }

  /* Material Controls: Buttons, Icon Buttons, Inputs, Segmented */
  button {
    font-family: inherit;
    border: 0;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: .38rem;
    white-space: nowrap;
    font-weight: 500;
    transition: background-color 160ms var(--md-ease), color 160ms var(--md-ease), transform 80ms var(--md-ease), opacity 160ms var(--md-ease), box-shadow 160ms var(--md-ease);
  }
  button:active:not(:disabled) { transform: scale(0.97); }
  button:disabled { opacity: .45; cursor: not-allowed; }
  button:focus-visible, input:focus-visible { outline: 2px solid var(--md-primary); outline-offset: 2px; }

  .btn-filled {
    background: var(--md-primary);
    color: var(--md-on-primary);
    border-radius: 9999px;
    padding: .5rem 1.05rem;
    font-size: .84rem;
    font-weight: 600;
    min-height: 38px;
  }
  .btn-filled:hover:not(:disabled) { filter: brightness(1.06); box-shadow: 0 2px 10px rgba(208, 188, 255, 0.25); }

  .btn-tonal {
    background: var(--md-secondary-container);
    color: var(--md-on-secondary-container);
    border-radius: 9999px;
    padding: .36rem .82rem;
    font-size: .78rem;
    min-height: 32px;
  }
  .btn-tonal:hover:not(:disabled) { background: #41465f; }
  .btn-tonal.primary {
    background: var(--md-primary-container);
    color: var(--md-on-primary-container);
  }
  .btn-tonal.primary:hover:not(:disabled) { background: #5e44a3; }
  .btn-tonal.success {
    background: var(--md-success-container);
    color: var(--md-success);
    border: 1px solid rgba(110, 231, 183, 0.24);
  }
  .btn-tonal.success:hover:not(:disabled) { background: rgba(16, 185, 129, 0.25); }
  .btn-tonal.danger {
    background: var(--md-error-container);
    color: var(--md-error);
    border: 1px solid rgba(255, 180, 171, 0.24);
  }
  .btn-tonal.danger:hover:not(:disabled) { background: rgba(239, 68, 68, 0.25); }

  .btn-outlined {
    background: transparent;
    color: var(--md-on-surface);
    border: 1px solid var(--md-outline);
    border-radius: 9999px;
    padding: .42rem .88rem;
    font-size: .8rem;
    min-height: 36px;
  }
  .btn-outlined:hover:not(:disabled) { background: rgba(255, 255, 255, 0.06); }

  .icon-btn {
    width: 36px; height: 36px; min-width: 36px; padding: 0;
    border-radius: 9999px;
    background: transparent;
    color: var(--md-on-surface-variant);
    flex-shrink: 0;
  }
  .icon-btn:hover:not(:disabled) { background: rgba(255, 255, 255, 0.08); color: var(--md-on-surface); }
  .icon-btn.tonal { background: var(--md-surface-container-high); color: var(--md-on-surface); }
  .icon-btn.tonal:hover:not(:disabled) { background: var(--md-surface-container-highest); }
  .icon-btn.primary:hover:not(:disabled) { background: rgba(208, 188, 255, 0.14); color: var(--md-primary); }
  .icon-btn.copied { background: var(--md-success-container); color: var(--md-success); }
  .icon-btn.danger:hover:not(:disabled) { background: var(--md-error-container); color: var(--md-error); }
  .icon-btn svg, button svg { width: 18px; height: 18px; flex-shrink: 0; }

  .field-row { display: flex; gap: .5rem; align-items: center; flex-wrap: wrap; min-width: 0; }
  .input-wrap { position: relative; flex: 1 1 200px; min-width: 0; display: flex; align-items: center; }
  input[type="text"], input[type="url"], input[type="password"], input[type="number"] {
    width: 100%; min-width: 0;
    background: var(--md-surface);
    border: 1px solid var(--md-outline);
    color: var(--md-on-surface);
    padding: .54rem .82rem;
    border-radius: 12px;
    font-size: .86rem;
    outline: none;
    transition: border-color 160ms var(--md-ease), box-shadow 160ms var(--md-ease);
  }
  input:focus {
    border-color: var(--md-primary);
    box-shadow: 0 0 0 2px rgba(208, 188, 255, 0.2);
  }
  input.has-toggle { padding-right: 3.6rem; }
  input.small-num { width: 64px; flex: 0 0 auto; text-align: center; padding: .5rem .45rem; }
  .toggle-vis {
    position: absolute; right: .35rem; background: transparent; border: 0;
    color: var(--md-on-surface-variant); font-size: .74rem; padding: .28rem .5rem; border-radius: 9999px;
  }
  .toggle-vis:hover { color: var(--md-on-surface); background: rgba(255, 255, 255, 0.08); }

  /* Material 3 Segmented Button */
  .seg {
    display: inline-flex;
    background: var(--md-surface);
    border: 1px solid var(--md-outline);
    border-radius: 9999px;
    overflow: hidden;
    flex-shrink: 0;
  }
  .seg button {
    background: transparent;
    color: var(--md-on-surface-variant);
    padding: .4rem .78rem;
    font-size: .78rem;
    border-radius: 0;
    min-height: 36px;
  }
  .seg button + button { border-left: 1px solid var(--md-outline); }
  .seg button.active {
    background: var(--md-secondary-container);
    color: var(--md-on-primary-container);
    font-weight: 600;
  }

  .hint { font-size: .77rem; color: var(--md-on-surface-variant); }
  code, .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }

  .alert {
    margin-top: .5rem; padding: .48rem .75rem; border-radius: 12px;
    font-size: .8rem; display: none;
  }
  .alert.show { display: block; }
  .alert.err { background: var(--md-error-container); color: var(--md-error); border: 1px solid rgba(255, 180, 171, 0.28); }
  .alert.ok { background: var(--md-success-container); color: var(--md-success); border: 1px solid rgba(110, 231, 183, 0.28); }

  /* Manifests Toolbar */
  .toolbar {
    flex: 0 0 auto;
    display: flex; align-items: center; justify-content: space-between;
    gap: .5rem; flex-wrap: wrap;
    padding: .38rem .65rem;
    border-radius: 14px;
    background: var(--md-surface);
    border: 1px solid var(--md-outline-variant);
  }
  .toolbar-left { display: flex; align-items: center; gap: .5rem; }
  .select-wrap { display: inline-flex; align-items: center; gap: .45rem; cursor: pointer; }
  .toolbar-actions { display: flex; align-items: center; gap: .38rem; flex-wrap: wrap; }

  .chk {
    width: 18px; height: 18px;
    accent-color: var(--md-primary);
    cursor: pointer; flex-shrink: 0;
    margin: 0;
  }

  /* Manifest Cards */
  .list {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: .48rem;
    align-content: start;
    width: 100%;
    min-width: 0;
  }
  .addon-item {
    display: flex; align-items: center; justify-content: space-between; gap: .55rem;
    width: 100%; min-width: 0; max-width: 100%; overflow: hidden;
    height: 64px; min-height: 64px; max-height: 64px;
    padding: 0 .65rem 0 .75rem;
    background: var(--md-surface-container-high);
    border: 1px solid var(--md-outline-variant);
    border-radius: 14px;
    transition: background-color 160ms var(--md-ease), border-color 160ms var(--md-ease), opacity 160ms var(--md-ease);
  }
  .addon-item:hover {
    background: var(--md-surface-container-highest);
    border-color: rgba(208, 188, 255, 0.28);
  }
  .addon-item.selected {
    border-color: rgba(208, 188, 255, 0.45);
    background: rgba(79, 55, 139, 0.22);
  }
  .addon-item.disabled { opacity: .62; }
  .addon-left {
    display: flex; align-items: center; gap: .62rem;
    min-width: 0; flex: 1 1 0%; overflow: hidden;
  }
  .avatar {
    position: relative;
    width: 34px; height: 34px; border-radius: 10px; flex-shrink: 0;
    background: var(--md-primary-container); color: var(--md-on-primary-container);
    display: grid; place-items: center; font-weight: 700; font-size: .86rem;
    text-transform: uppercase;
  }
  .avatar-dot {
    position: absolute; right: -2px; bottom: -2px;
    width: 9px; height: 9px; border-radius: 50%;
    border: 2px solid var(--md-surface-container-high);
    background: var(--md-success);
  }
  .addon-item.disabled .avatar-dot { background: var(--md-on-surface-variant); }
  .addon-meta { min-width: 0; flex: 1 1 0%; overflow: hidden; }
  .addon-title-row {
    display: flex; align-items: center; gap: .38rem;
    min-width: 0; max-width: 100%; white-space: nowrap; overflow: hidden;
  }
  .addon-name {
    font-weight: 600; font-size: .88rem;
    min-width: 0; flex: 0 1 auto;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .host-pill {
    font-size: .68rem; color: var(--md-on-surface-variant);
    background: var(--md-surface); border: 1px solid var(--md-outline-variant);
    padding: .06rem .44rem; border-radius: 9999px;
    min-width: 0; max-width: 150px; flex: 0 1 auto;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .state-chip {
    font-size: .66rem; font-weight: 600;
    padding: .05rem .42rem; border-radius: 9999px; flex-shrink: 0;
    background: var(--md-warn-container); color: var(--md-warn);
  }
  .addon-url {
    font-size: .73rem; color: var(--md-on-surface-variant); margin-top: .12rem;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
    display: block; width: 100%; max-width: 100%; min-width: 0;
  }
  .addon-actions { display: flex; align-items: center; gap: .15rem; flex-shrink: 0; }

  .empty {
    text-align: center; padding: 1.5rem 1rem; color: var(--md-on-surface-variant);
    font-size: .84rem; border: 1px dashed var(--md-outline); border-radius: 16px;
    display: flex; flex-direction: column; align-items: center; gap: .75rem;
  }

  /* Test Streams Targets & Results */
  .tags-row {
    flex: 0 0 auto;
    display: flex; align-items: center; gap: .35rem; flex-wrap: wrap;
    padding: .34rem .6rem; border-radius: 12px;
    background: var(--md-surface); border: 1px solid var(--md-outline-variant);
    position: relative;
  }
  .tag-pill {
    font-size: .72rem; font-weight: 500; color: var(--md-on-primary-container);
    background: var(--md-primary-container);
    border-radius: 9999px; padding: .14rem .54rem;
    max-width: 170px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .tag-pill.more {
    cursor: help; background: var(--md-surface-container-highest);
    color: var(--md-on-surface); border: 1px solid var(--md-outline);
  }
  .tag-tooltip {
    position: fixed; z-index: 75; display: none;
    background: #141620; color: var(--md-on-surface);
    border: 1px solid var(--md-outline); border-radius: 12px;
    padding: .5rem .72rem; font-size: .76rem; line-height: 1.5;
    box-shadow: 0 12px 28px rgba(0, 0, 0, 0.55);
    max-width: 280px; pointer-events: none;
  }
  .tag-tooltip.show { display: block; }

  .match-chips { display: flex; gap: .38rem; flex-wrap: wrap; margin-top: .35rem; }
  .match-btn {
    background: var(--md-surface-container-high); border: 1px solid var(--md-outline-variant);
    color: var(--md-on-surface); padding: .24rem .62rem; border-radius: 9999px; font-size: .73rem;
  }
  .match-btn.active {
    background: var(--md-primary-container); border-color: var(--md-primary); color: var(--md-on-primary-container);
  }

  .test-results {
    display: grid; grid-template-columns: minmax(0, 1fr);
    gap: .5rem; align-content: start; width: 100%; min-width: 0;
  }
  .result-card {
    background: var(--md-surface); border: 1px solid var(--md-outline-variant);
    border-radius: 14px; padding: .7rem .82rem; min-width: 0;
  }
  .result-head {
    display: flex; align-items: center; justify-content: space-between;
    gap: .5rem; flex-wrap: wrap; margin-bottom: .35rem;
  }
  .stream-list { display: grid; gap: .28rem; margin-top: .32rem; }
  .stream-row {
    display: flex; align-items: center; justify-content: space-between; gap: .5rem;
    padding: .38rem .55rem; border-radius: 10px;
    background: var(--md-surface-container-high); font-size: .77rem; flex-wrap: wrap;
  }
  .stream-title { word-break: break-word; flex: 1 1 220px; }
  .stream-meta { display: flex; gap: .38rem; flex-shrink: 0; color: var(--md-on-surface-variant); font-size: .71rem; }

  /* Material Dialogs */
  .modal-backdrop {
    position: fixed; inset: 0; z-index: 50;
    background: rgba(8, 9, 14, 0.72); backdrop-filter: blur(6px);
    display: grid; place-items: center; padding: 1rem;
    opacity: 1; transition: opacity 180ms var(--md-ease);
  }
  .modal-card {
    width: 100%; max-width: 520px;
    background: var(--md-surface-container-high);
    border: 1px solid var(--md-outline);
    border-radius: 28px; padding: 1.25rem 1.35rem;
    box-shadow: 0 22px 54px rgba(0, 0, 0, 0.55);
  }
  .modal-head {
    display: flex; align-items: center; justify-content: space-between;
    gap: .6rem; margin-bottom: .65rem;
  }
  .modal-title { font-size: 1.05rem; font-weight: 600; margin: 0; }
  .endpoint-bar {
    display: flex; align-items: center; justify-content: space-between; gap: .55rem;
    background: var(--md-surface); border: 1px solid var(--md-outline-variant);
    border-radius: 14px; padding: .55rem .75rem;
  }
  .endpoint-url { font-size: .82rem; color: var(--md-primary); word-break: break-all; flex: 1 1 auto; }
  .chips { display: flex; gap: .4rem; flex-wrap: wrap; margin-top: .75rem; }
  .chip {
    font-size: .72rem; color: var(--md-on-surface-variant);
    background: var(--md-surface); border: 1px solid var(--md-outline-variant);
    border-radius: 9999px; padding: .2rem .58rem;
  }

  /* API Keys List inside Dialog */
  .modal-card.wide { max-width: 600px; max-height: 88dvh; display: flex; flex-direction: column; }
  .keys-scroll {
    margin-top: .75rem;
    flex: 1 1 auto;
    min-height: 0;
    max-height: 46dvh;
    overflow-y: auto;
    overflow-x: hidden;
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: .45rem;
    padding-right: .2rem;
  }
  .keys-scroll::-webkit-scrollbar { width: 6px; }
  .keys-scroll::-webkit-scrollbar-thumb { background: rgba(202, 196, 208, 0.2); border-radius: 9999px; }
  .key-item {
    display: flex; align-items: center; justify-content: space-between; gap: .5rem;
    padding: .55rem .72rem; border-radius: 14px;
    background: var(--md-surface); border: 1px solid var(--md-outline-variant);
    min-width: 0;
  }
  .key-item.disabled { opacity: .62; }
  .key-meta { min-width: 0; flex: 1 1 0%; overflow: hidden; }
  .key-title-row { display: flex; align-items: center; gap: .4rem; min-width: 0; }
  .key-name { font-size: .86rem; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .key-val {
    font-size: .73rem; color: var(--md-on-surface-variant); margin-top: .12rem;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: block;
  }
  .key-actions { display: flex; align-items: center; gap: .12rem; flex-shrink: 0; }

  /* Material Snackbar */
  .snackbar {
    position: fixed; left: 50%; bottom: 1rem; z-index: 80;
    transform: translate(-50%, 16px); opacity: 0; pointer-events: none;
    background: #e6e1e5; color: #1c1b1f;
    padding: .56rem 1rem; border-radius: 12px;
    font-size: .82rem; font-weight: 500;
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.45);
    max-width: calc(100vw - 2rem); white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
    transition: opacity 180ms var(--md-ease), transform 180ms var(--md-ease);
  }
  .snackbar.show { opacity: 1; transform: translate(-50%, 0); }

  .hidden { display: none !important; }

  @media (max-width: 640px) {
    .wrap { padding: .48rem .55rem; gap: .45rem; }
    .brand-sub { display: none; }
    .logo { width: 32px; height: 32px; border-radius: 10px; }
    h1 { font-size: 1.05rem; }
    .acc-head { padding: 0 .65rem 0 .85rem; }
    .acc-body { padding: 0 .6rem .6rem .6rem; gap: .45rem; }
    .addon-item { height: 60px; min-height: 60px; max-height: 60px; padding: 0 .42rem 0 .58rem; gap: .35rem; }
    .addon-left { gap: .48rem; }
    .avatar { width: 30px; height: 30px; font-size: .78rem; border-radius: 9px; }
    .host-pill { max-width: 92px; }
    .icon-btn { width: 34px; height: 34px; min-width: 34px; }
    .icon-btn svg { width: 17px; height: 17px; }
    .toolbar { padding: .35rem .52rem; gap: .4rem; }
    .btn-tonal { padding: .28rem .64rem; font-size: .74rem; min-height: 28px; }
    .modal-card { border-radius: 24px; padding: 1.05rem 1.1rem; }
  }
  @media (max-width: 440px) {
    .pill .pill-label { display: none; }
    .pill { padding: .32rem .45rem; }
    .host-pill { display: none; }
  }
</style>
</head>
<body>
<div class="wrap">
  <header class="top-bar">
    <div class="brand">
      <div class="logo" aria-hidden="true">
        <img src="/logo.svg" alt="" width="36" height="36" style="width:100%;height:100%;display:block;">
      </div>
      <div class="brand-text">
        <h1>Stremnab</h1>
        <p class="brand-sub">Stremio → Torznab Bridge</p>
      </div>
    </div>
    <div class="top-actions">
      <div id="statusBadge" class="pill" title="Connection mode"><span class="dot"></span><span id="statusText" class="pill-label">Checking…</span></div>
      <button id="openAddModalBtn" class="btn-filled hidden" type="button" style="min-height:36px;padding:.38rem .85rem;" title="Add Stremio Addon">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <line x1="12" y1="5" x2="12" y2="19"/><line x1="5" y1="12" x2="19" y2="12"/>
        </svg>
        <span>Add</span>
      </button>
      <button id="openKeysModalBtn" class="icon-btn tonal hidden" type="button" title="API Keys" aria-label="API Keys">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <path d="M21 2l-2 2m-7.61 7.61a5.5 5.5 0 1 1-7.778 7.778 5.5 5.5 0 0 1 7.777-7.777zm0 0L15.5 7.5m0 0l3 3L22 7l-3-3m-3.5 3.5L19 4"/>
        </svg>
      </button>
      <button id="settingsBtn" class="icon-btn tonal" type="button" title="Settings &amp; Torznab URL" aria-label="Settings">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <circle cx="12" cy="12" r="3"/>
          <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/>
        </svg>
      </button>
    </div>
  </header>

  <section class="m-card auth-card hidden" id="authCard">
    <div class="modal-head" style="margin-bottom:.5rem;">
      <h2 class="acc-title">Sign In</h2>
      <span class="hint" id="authSubHint">Credentials required</span>
    </div>
    <div class="field-row">
      <div class="input-wrap hidden" id="userWrap" style="flex:1 1 150px;">
        <input id="adminUser" type="text" autocomplete="username" placeholder="Username">
      </div>
      <div class="input-wrap">
        <input id="adminPassword" class="has-toggle" type="password" autocomplete="current-password" placeholder="Enter password">
        <button id="togglePwdBtn" class="toggle-vis" type="button">Show</button>
      </div>
      <button id="loginBtn" class="btn-filled" type="button">Sign In</button>
    </div>
    <div id="authAlert" class="alert"></div>
  </section>

  <section class="m-card acc-card open hidden" id="manifestsPanel">
    <div class="acc-head" id="manifestsHead" role="button" tabindex="0" aria-expanded="true">
      <div class="acc-title-wrap">
        <h2 class="acc-title">Configured Manifests</h2>
        <span id="countBadge" class="acc-badge">0 / 0</span>
      </div>
      <span class="acc-chevron-wrap" aria-hidden="true">
        <svg class="acc-chevron" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
          <polyline points="6 9 12 15 18 9"/>
        </svg>
      </span>
    </div>

    <div class="acc-body">
      <div class="toolbar">
        <div class="toolbar-left">
          <label class="select-wrap">
            <input id="selectAllChk" class="chk" type="checkbox" aria-label="Select all manifests">
            <span class="hint" id="selectedCountLabel">0 selected</span>
          </label>
        </div>
        <div class="toolbar-actions">
          <button id="enableSelectedBtn" class="btn-tonal success hidden" type="button" title="Enable selected manifests">Enable</button>
          <button id="disableSelectedBtn" class="btn-tonal hidden" type="button" title="Disable selected manifests">Disable</button>
          <button id="testSelectedBtn" class="btn-tonal primary hidden" type="button" title="Test selected manifests">Test</button>
          <button id="testEnabledBtn" class="btn-tonal" type="button" title="Test all enabled manifests">Test Enabled</button>
          <button id="refreshBtn" class="icon-btn" type="button" title="Refresh list" aria-label="Refresh list">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <polyline points="23 4 23 10 17 10"/><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"/>
            </svg>
          </button>
        </div>
      </div>

      <div class="scroll-area">
        <div id="list" class="list">
          <div class="empty">Loading configured manifests…</div>
        </div>
      </div>
    </div>
  </section>

  <section class="m-card acc-card collapsed hidden" id="testPanel">
    <div class="acc-head" id="testHead" role="button" tabindex="0" aria-expanded="false">
      <div class="acc-title-wrap">
        <h2 class="acc-title">Test Streams</h2>
      </div>
      <span class="acc-chevron-wrap" aria-hidden="true">
        <svg class="acc-chevron" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
          <polyline points="6 9 12 15 18 9"/>
        </svg>
      </span>
    </div>

    <div class="acc-body">
      <div class="tags-row" id="targetTagsBar">
        <span class="hint">Targets:</span>
      </div>

      <div class="field-row" style="flex:0 0 auto;">
        <div class="seg" role="tablist" aria-label="Media type">
          <button id="modeMovieBtn" type="button" class="active">Movie</button>
          <button id="modeSeriesBtn" type="button">TV</button>
        </div>
        <div class="input-wrap">
          <input id="testQuery" type="text" placeholder="IMDb ID (tt1254207) or title">
        </div>
        <div id="seriesFields" class="field-row hidden" style="gap:.35rem;flex-wrap:nowrap;">
          <input id="testSeason" class="small-num" type="number" min="1" value="1" title="Season" aria-label="Season">
          <input id="testEp" class="small-num" type="number" min="1" value="1" title="Episode" aria-label="Episode">
        </div>
        <button id="runTestBtn" class="btn-filled" type="button">
          <svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><polygon points="6 4 20 12 6 20 6 4"/></svg>
          <span>Test</span>
        </button>
      </div>

      <div id="testAlert" class="alert" style="margin-top:0;"></div>

      <div id="resolvedBar" class="hidden" style="flex:0 0 auto;">
        <div class="hint" id="resolvedSummary"></div>
        <div id="matchChips" class="match-chips"></div>
      </div>

      <div class="scroll-area">
        <div id="testResults" class="test-results">
          <div class="empty">Enter an IMDb ID or title above and tap Test.</div>
        </div>
      </div>
    </div>
  </section>
</div>

<div id="tagTooltip" class="tag-tooltip" role="tooltip"></div>
<div id="snackbar" class="snackbar" role="status" aria-live="polite"></div>

<!-- Add Stremio Addon Modal -->
<div id="addModal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="addModalTitle">
  <div class="modal-card">
    <div class="modal-head">
      <h2 class="modal-title" id="addModalTitle">Add Stremio Addon</h2>
      <button id="closeAddModalBtn" class="icon-btn" type="button" aria-label="Close">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <p class="hint" style="margin:0 0 .7rem;">Paste a <span class="mono">https://</span> or <span class="mono">stremio://</span> manifest URL:</p>
    <div class="field-row">
      <div class="input-wrap">
        <input id="manifestUrl" type="url" placeholder="https://example-addon.local/manifest.json">
      </div>
      <button id="addBtn" class="btn-filled" type="button">Add Manifest</button>
    </div>
    <div id="addAlert" class="alert"></div>
  </div>
</div>

<!-- Settings Modal -->
<div id="settingsModal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="settingsTitle">
  <div class="modal-card">
    <div class="modal-head">
      <h2 class="modal-title" id="settingsTitle">Settings &amp; Torznab Endpoint</h2>
      <button id="closeSettingsBtn" class="icon-btn" type="button" aria-label="Close">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <p id="settingsHint" class="hint" style="margin:0 0 .55rem;">Add this Torznab URL in HolyArrs / Prowlarr / Sonarr / Radarr:</p>
    <div class="endpoint-bar">
      <code id="tzUrl" class="endpoint-url"></code>
      <button id="copyTzBtn" class="icon-btn tonal" type="button" title="Copy Torznab URL" aria-label="Copy Torznab URL"></button>
    </div>
    <div class="chips">
      <span class="chip">Categories: <span class="mono">2000</span> Movies · <span class="mono">5000</span> TV</span>
      <span class="chip" id="apiAuthChip">API Auth: Checking…</span>
      <span class="chip" id="filterModeChip">Filter: Torrents Only</span>
      <span class="chip" id="tagModeChip">Title Tag: Suffix</span>
      <span class="chip">Cache: <span class="mono">15m</span></span>
    </div>
    <div class="field-row" style="margin-top:1rem;justify-content:space-between;">
      <button id="settingsKeysBtn" class="btn-tonal primary hidden" type="button">Manage API Keys</button>
      <div id="settingsAuthRow" class="hidden" style="margin-left:auto;">
        <button id="logoutBtn" class="btn-tonal danger" type="button">Lock / Sign Out</button>
      </div>
    </div>
  </div>
</div>

<!-- API Key Management Modal -->
<div id="keysModal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="keysModalTitle">
  <div class="modal-card wide">
    <div class="modal-head">
      <div style="display:flex;align-items:center;gap:.55rem;min-width:0;">
        <h2 class="modal-title" id="keysModalTitle">API Keys</h2>
        <span id="keysEnforcedBadge" class="pill">Checking…</span>
      </div>
      <button id="closeKeysModalBtn" class="icon-btn" type="button" aria-label="Close">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <p class="hint" style="margin:0 0 .65rem;">Create API keys for external systems (HolyArrs, Prowlarr, Sonarr, Radarr) to call <span class="mono">/api?apikey=...</span> or <span class="mono">X-Api-Key</span>.</p>
    <div class="field-row" style="flex:0 0 auto;">
      <div class="input-wrap">
        <input id="newKeyName" type="text" maxlength="64" placeholder="Client name (e.g. HolyArrs, Prowlarr)">
      </div>
      <button id="createKeyBtn" class="btn-filled" type="button">Create Key</button>
    </div>
    <div id="keysAlert" class="alert"></div>
    <div id="keysList" class="keys-scroll"></div>
  </div>
</div>

<!-- Clipboard Permission / Manual Copy Modal -->
<div id="copyModal" class="modal-backdrop hidden" style="z-index:65;" role="dialog" aria-modal="true" aria-labelledby="copyModalTitle">
  <div class="modal-card">
    <div class="modal-head">
      <h2 class="modal-title" id="copyModalTitle">Clipboard Permission Needed</h2>
      <button id="closeCopyModalBtn" class="icon-btn" type="button" aria-label="Close">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <p id="copyModalMsg" class="hint" style="margin:0 0 .7rem;line-height:1.5;"></p>
    <div class="field-row">
      <div class="input-wrap">
        <input id="copyModalInput" class="mono" type="text" readonly aria-label="URL to copy">
      </div>
      <button id="retryCopyBtn" class="btn-filled" type="button">Retry Copy</button>
    </div>
  </div>
</div>

<script>
(() => {
  const $ = (id) => document.getElementById(id);
  const STORAGE_KEY = 'stremnab_admin_pwd';
  const STORAGE_USER_KEY = 'stremnab_admin_user';
  const MAX_VISIBLE_TAGS = 3;

  const SVG_NS = 'http://www.w3.org/2000/svg';
  function makeSvg(paths) {
    const svg = document.createElementNS(SVG_NS, 'svg');
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('fill', 'none');
    svg.setAttribute('stroke', 'currentColor');
    svg.setAttribute('stroke-width', '2');
    svg.setAttribute('stroke-linecap', 'round');
    svg.setAttribute('stroke-linejoin', 'round');
    svg.setAttribute('aria-hidden', 'true');
    for (const p of paths) {
      const el = document.createElementNS(SVG_NS, p.tag);
      for (const [k, v] of Object.entries(p.attrs)) el.setAttribute(k, v);
      svg.appendChild(el);
    }
    return svg;
  }
  const iconPlay = () => makeSvg([{ tag: 'polygon', attrs: { points: '6 4 20 12 6 20 6 4', fill: 'currentColor', stroke: 'none' } }]);
  const iconCopy = () => makeSvg([
    { tag: 'rect', attrs: { x: '9', y: '9', width: '13', height: '13', rx: '2', ry: '2' } },
    { tag: 'path', attrs: { d: 'M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1' } }
  ]);
  const iconLink = () => makeSvg([
    { tag: 'path', attrs: { d: 'M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71' } },
    { tag: 'path', attrs: { d: 'M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71' } }
  ]);
  const iconEye = () => makeSvg([
    { tag: 'path', attrs: { d: 'M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z' } },
    { tag: 'circle', attrs: { cx: '12', cy: '12', r: '3' } }
  ]);
  const iconPause = () => makeSvg([
    { tag: 'rect', attrs: { x: '6', y: '4', width: '4', height: '16' } },
    { tag: 'rect', attrs: { x: '14', y: '4', width: '4', height: '16' } }
  ]);
  const iconCheck = () => makeSvg([{ tag: 'polyline', attrs: { points: '20 6 9 17 4 12' } }]);
  const iconTrash = () => makeSvg([
    { tag: 'polyline', attrs: { points: '3 6 5 6 21 6' } },
    { tag: 'path', attrs: { d: 'M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6' } },
    { tag: 'path', attrs: { d: 'M10 11v6' } },
    { tag: 'path', attrs: { d: 'M14 11v6' } },
    { tag: 'path', attrs: { d: 'M9 6V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2' } }
  ]);

  let usernameRequired = false;
  let uiAuthRequired = false;
  let apiKeyRequired = false;
  let torrentsOnly = true;
  let addonTagInTitle = true;
  let manifests = [];
  let keysState = null;
  let revealedKeys = new Set();
  let selectedUrls = new Set();
  let mediaType = 'movie';
  let activePanel = 'manifests';
  let snackTimer = null;

  $('tzUrl').textContent = window.location.origin + '/api';
  $('copyTzBtn').appendChild(iconCopy());

  function showSnack(msg) {
    const sb = $('snackbar');
    sb.textContent = msg;
    sb.classList.add('show');
    clearTimeout(snackTimer);
    snackTimer = setTimeout(() => sb.classList.remove('show'), 2600);
  }

  function getUsername() {
    return $('adminUser').value.trim();
  }

  function getPassword() {
    return $('adminPassword').value.trim();
  }

  function authHeaders(extra = {}) {
    const h = { ...extra };
    const u = getUsername();
    const p = getPassword();
    if (u) h['X-Admin-User'] = u;
    if (p) h['X-Admin-Password'] = p;
    return h;
  }

  function setStatusPill(text, cls) {
    $('statusBadge').className = 'pill ' + cls;
    $('statusText').textContent = text;
  }

  function showAlert(el, msg, kind) {
    if (!msg) {
      el.textContent = '';
      el.className = 'alert';
      return;
    }
    el.textContent = msg;
    el.className = 'alert show ' + (kind === 'ok' ? 'ok' : 'err');
  }

  function updateApiAuthBadges(enforced) {
    apiKeyRequired = !!enforced;
    $('apiAuthChip').textContent = enforced ? 'API Auth: Key Required' : 'API Auth: Open';
    $('settingsHint').textContent = enforced
      ? 'Add this Torznab URL in HolyArrs / Prowlarr / Sonarr / Radarr with an API key from API Keys:'
      : 'Add this Torznab URL in HolyArrs / Prowlarr / Sonarr / Radarr (or create an API key to restrict /api):';
    const badge = $('keysEnforcedBadge');
    badge.className = 'pill ' + (enforced ? 'ok' : 'warn');
    badge.textContent = enforced ? 'Enforced' : 'Open';
  }

  function setWorkspaceVisible(visible) {
    $('openAddModalBtn').classList.toggle('hidden', !visible);
    $('openKeysModalBtn').classList.toggle('hidden', !visible);
    $('settingsKeysBtn').classList.toggle('hidden', !visible);
    $('manifestsPanel').classList.toggle('hidden', !visible);
    $('testPanel').classList.toggle('hidden', !visible);
  }

  function setActivePanel(panel) {
    activePanel = panel;
    const isManifests = panel === 'manifests';
    $('manifestsPanel').classList.toggle('open', isManifests);
    $('manifestsPanel').classList.toggle('collapsed', !isManifests);
    $('manifestsHead').setAttribute('aria-expanded', String(isManifests));

    $('testPanel').classList.toggle('open', !isManifests);
    $('testPanel').classList.toggle('collapsed', isManifests);
    $('testHead').setAttribute('aria-expanded', String(!isManifests));
    if (!isManifests) renderTargetTags();
  }

  function openAddModal() {
    showAlert($('addAlert'), '', 'err');
    $('addModal').classList.remove('hidden');
    setTimeout(() => $('manifestUrl').focus(), 40);
  }

  function closeAddModal() {
    $('addModal').classList.add('hidden');
  }

  function normalizeUrlInput(raw) {
    const trimmed = raw.trim();
    if (trimmed.startsWith('stremio://')) {
      return 'https://' + trimmed.slice('stremio://'.length);
    }
    return trimmed;
  }

  function formatBytes(bytes) {
    if (!bytes || bytes <= 0) return null;
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    let v = bytes;
    let i = 0;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i++;
    }
    return v.toFixed(i >= 2 ? 2 : 0) + ' ' + units[i];
  }

  function execCommandCopy(text) {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.top = '0';
    ta.style.left = '-9999px';
    ta.style.opacity = '0';
    ta.style.fontSize = '16px';
    document.body.appendChild(ta);
    ta.focus({ preventScroll: true });
    ta.select();
    ta.setSelectionRange(0, text.length);
    let ok = false;
    try {
      ok = document.execCommand('copy');
    } catch {
      ok = false;
    }
    ta.remove();
    return ok;
  }

  function openCopyModal(text, reason) {
    $('copyModalMsg').textContent = reason;
    const inp = $('copyModalInput');
    inp.value = text;
    $('copyModal').classList.remove('hidden');
    setTimeout(() => {
      inp.focus();
      inp.select();
      inp.setSelectionRange(0, text.length);
    }, 0);
  }

  function closeCopyModal() {
    $('copyModal').classList.add('hidden');
  }

  async function getClipboardPermissionState() {
    if (!navigator.permissions || typeof navigator.permissions.query !== 'function') return null;
    try {
      const res = await navigator.permissions.query({ name: 'clipboard-write' });
      return res.state;
    } catch {
      return null;
    }
  }

  async function copyText(text, btn, isIconOnly) {
    const markCopied = () => {
      showSnack('Copied to clipboard');
      if (isIconOnly) {
        btn.classList.add('copied');
        btn.replaceChildren(iconCheck());
        setTimeout(() => {
          btn.classList.remove('copied');
          btn.replaceChildren(iconCopy());
        }, 1400);
      } else {
        const prev = btn.textContent;
        btn.textContent = 'Copied!';
        setTimeout(() => { btn.textContent = prev; }, 1400);
      }
    };

    if (!window.isSecureContext || !navigator.clipboard || typeof navigator.clipboard.writeText !== 'function') {
      if (execCommandCopy(text)) {
        markCopied();
        return true;
      }
      openCopyModal(
        text,
        'Automatic clipboard copy is restricted on non-HTTPS URLs by your browser. Allow clipboard permission if prompted, open via HTTPS/localhost, or press Ctrl+C / Cmd+C below:'
      );
      return false;
    }

    let denied = false;
    try {
      await navigator.clipboard.writeText(text);
      markCopied();
      return true;
    } catch (err) {
      denied = err && err.name === 'NotAllowedError';
    }

    if (execCommandCopy(text)) {
      markCopied();
      return true;
    }

    const permState = await getClipboardPermissionState();
    const reason = (permState === 'denied' || denied)
      ? 'Clipboard permission is blocked for this site. Please allow Clipboard access in your browser site settings (click the icon next to the address bar) and click Retry Copy, or press Ctrl+C / Cmd+C below:'
      : 'Your browser blocked automatic clipboard access. Check clipboard permissions in site settings and click Retry Copy, or press Ctrl+C / Cmd+C below:';
    openCopyModal(text, reason);
    return false;
  }

  function resolveTargetManifests() {
    if (selectedUrls.size > 0) {
      return manifests.filter(m => selectedUrls.has(m.manifest_url));
    }
    return manifests.filter(m => m.enabled);
  }

  function showTooltip(anchor, lines) {
    const tip = $('tagTooltip');
    tip.replaceChildren();
    lines.forEach((line, idx) => {
      if (idx > 0) tip.appendChild(document.createElement('br'));
      tip.appendChild(document.createTextNode(line));
    });
    const rect = anchor.getBoundingClientRect();
    tip.classList.add('show');
    const top = Math.min(window.innerHeight - tip.offsetHeight - 8, rect.bottom + 6);
    const left = Math.min(window.innerWidth - tip.offsetWidth - 8, Math.max(8, rect.left));
    tip.style.top = top + 'px';
    tip.style.left = left + 'px';
  }

  function hideTooltip() {
    $('tagTooltip').classList.remove('show');
  }

  function attachTooltip(el, lines) {
    el.title = lines.join(', ');
    el.addEventListener('mouseenter', () => showTooltip(el, lines));
    el.addEventListener('mouseleave', hideTooltip);
    el.addEventListener('focus', () => showTooltip(el, lines));
    el.addEventListener('blur', hideTooltip);
  }

  function renderTargetTags() {
    const bar = $('targetTagsBar');
    bar.replaceChildren();
    const label = document.createElement('span');
    label.className = 'hint';
    label.textContent = selectedUrls.size > 0 ? 'Selected:' : 'Active:';
    bar.appendChild(label);

    const targets = resolveTargetManifests();
    if (!targets.length) {
      const none = document.createElement('span');
      none.className = 'hint';
      none.textContent = 'No manifests selected or enabled';
      bar.appendChild(none);
      return;
    }

    const allNames = targets.map(m => m.name || 'Unnamed Addon');
    if (manifests.length > 0 && targets.length === manifests.length) {
      const allPill = document.createElement('span');
      allPill.className = 'tag-pill more';
      allPill.tabIndex = 0;
      allPill.textContent = `All (${targets.length})`;
      attachTooltip(allPill, allNames);
      bar.appendChild(allPill);
      return;
    }

    const visible = allNames.slice(0, MAX_VISIBLE_TAGS);
    for (const name of visible) {
      const pill = document.createElement('span');
      pill.className = 'tag-pill';
      pill.title = name;
      pill.textContent = name;
      bar.appendChild(pill);
    }

    const remaining = allNames.slice(MAX_VISIBLE_TAGS);
    if (remaining.length > 0) {
      const more = document.createElement('span');
      more.className = 'tag-pill more';
      more.tabIndex = 0;
      more.textContent = `+${remaining.length}`;
      attachTooltip(more, remaining);
      bar.appendChild(more);
    }
  }

  function updateSelectionUI() {
    const validSet = new Set(manifests.map(m => m.manifest_url));
    for (const u of Array.from(selectedUrls)) {
      if (!validSet.has(u)) selectedUrls.delete(u);
    }
    const count = selectedUrls.size;
    $('selectedCountLabel').textContent = count > 0 ? `${count} selected` : 'Select all';

    const hasSelection = count > 0;
    const selectedEntries = manifests.filter(m => selectedUrls.has(m.manifest_url));
    const anyDisabled = selectedEntries.some(m => !m.enabled);
    const anyEnabled = selectedEntries.some(m => m.enabled);

    $('enableSelectedBtn').classList.toggle('hidden', !hasSelection);
    $('disableSelectedBtn').classList.toggle('hidden', !hasSelection);
    $('testSelectedBtn').classList.toggle('hidden', !hasSelection);
    $('testEnabledBtn').classList.toggle('hidden', hasSelection);

    $('enableSelectedBtn').disabled = !anyDisabled;
    $('disableSelectedBtn').disabled = !anyEnabled;
    $('testSelectedBtn').disabled = !hasSelection;
    $('testSelectedBtn').textContent = `Test (${count})`;
    $('selectAllChk').checked = manifests.length > 0 && count === manifests.length;
    $('selectAllChk').indeterminate = count > 0 && count < manifests.length;

    for (const row of $('list').querySelectorAll('.addon-item')) {
      row.classList.toggle('selected', selectedUrls.has(row.dataset.url));
    }
    renderTargetTags();
  }

  function renderList() {
    const el = $('list');
    const enabledCount = manifests.filter(m => m.enabled).length;
    $('countBadge').textContent = `${enabledCount} / ${manifests.length}`;
    el.replaceChildren();

    if (!manifests.length) {
      const empty = document.createElement('div');
      empty.className = 'empty';
      const msg = document.createElement('div');
      msg.textContent = 'No Stremio addons configured yet.';
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn-filled';
      btn.textContent = 'Add Stremio Addon';
      btn.addEventListener('click', openAddModal);
      empty.append(msg, btn);
      el.appendChild(empty);
      updateSelectionUI();
      return;
    }

    for (const m of manifests) {
      const row = document.createElement('div');
      row.className = 'addon-item' + (m.enabled ? '' : ' disabled') + (selectedUrls.has(m.manifest_url) ? ' selected' : '');
      row.dataset.url = m.manifest_url;

      const left = document.createElement('div');
      left.className = 'addon-left';

      const chk = document.createElement('input');
      chk.type = 'checkbox';
      chk.className = 'chk';
      chk.checked = selectedUrls.has(m.manifest_url);
      chk.setAttribute('aria-label', `Select ${m.name}`);
      chk.addEventListener('change', () => {
        if (chk.checked) selectedUrls.add(m.manifest_url);
        else selectedUrls.delete(m.manifest_url);
        updateSelectionUI();
      });

      const avatar = document.createElement('div');
      avatar.className = 'avatar';
      avatar.textContent = (m.name || '?').trim().charAt(0) || '?';
      const dot = document.createElement('span');
      dot.className = 'avatar-dot';
      dot.title = m.enabled ? 'Enabled' : 'Disabled';
      avatar.appendChild(dot);

      const meta = document.createElement('div');
      meta.className = 'addon-meta';

      const titleRow = document.createElement('div');
      titleRow.className = 'addon-title-row';

      const nameEl = document.createElement('span');
      nameEl.className = 'addon-name';
      nameEl.textContent = m.name || 'Unnamed Addon';

      const hostPill = document.createElement('span');
      hostPill.className = 'host-pill';
      try {
        hostPill.textContent = new URL(m.manifest_url).host;
      } catch {
        hostPill.textContent = 'addon';
      }

      titleRow.append(nameEl, hostPill);
      if (!m.enabled) {
        const pausedChip = document.createElement('span');
        pausedChip.className = 'state-chip';
        pausedChip.textContent = 'Paused';
        titleRow.appendChild(pausedChip);
      }

      const urlEl = document.createElement('div');
      urlEl.className = 'addon-url mono';
      urlEl.title = m.manifest_url;
      urlEl.textContent = m.manifest_url;

      meta.append(titleRow, urlEl);
      left.append(chk, avatar, meta);

      const actions = document.createElement('div');
      actions.className = 'addon-actions';

      const testOneBtn = document.createElement('button');
      testOneBtn.type = 'button';
      testOneBtn.className = 'icon-btn primary';
      testOneBtn.title = 'Test addon streams';
      testOneBtn.setAttribute('aria-label', `Test ${m.name}`);
      testOneBtn.appendChild(iconPlay());
      testOneBtn.addEventListener('click', () => {
        selectedUrls = new Set([m.manifest_url]);
        renderList();
        setActivePanel('test');
        runManifestTest([m.manifest_url]);
      });

      const copyBtn = document.createElement('button');
      copyBtn.type = 'button';
      copyBtn.className = 'icon-btn primary';
      copyBtn.title = 'Copy manifest URL';
      copyBtn.setAttribute('aria-label', `Copy URL for ${m.name}`);
      copyBtn.appendChild(iconCopy());
      copyBtn.addEventListener('click', () => copyText(m.manifest_url, copyBtn, true));

      const delBtn = document.createElement('button');
      delBtn.type = 'button';
      delBtn.className = 'icon-btn danger';
      delBtn.title = 'Delete manifest';
      delBtn.setAttribute('aria-label', `Delete ${m.name}`);
      delBtn.appendChild(iconTrash());
      delBtn.addEventListener('click', () => deleteManifest(m.manifest_url, delBtn));

      actions.append(testOneBtn, copyBtn, delBtn);
      row.append(left, actions);
      el.appendChild(row);
    }
    updateSelectionUI();
  }

  async function init() {
    try {
      const res = await fetch('/ui/status');
      const status = await res.json();
      usernameRequired = !!status.username_required;
      uiAuthRequired = !!status.ui_auth_required;
      apiKeyRequired = !!status.api_key_required;
      torrentsOnly = status.torrents_only !== false;
      addonTagInTitle = status.addon_tag_in_title !== false;
    } catch {
      uiAuthRequired = false;
    }

    $('userWrap').classList.toggle('hidden', !usernameRequired);
    $('authSubHint').textContent = usernameRequired ? 'Username & password required' : 'Password required';
    $('filterModeChip').textContent = torrentsOnly ? 'Filter: Torrents Only' : 'Filter: Torrents + HTTP';
    $('tagModeChip').textContent = addonTagInTitle ? 'Title Tag: End [Addon]' : 'Title Tag: Metadata Only';
    $('settingsAuthRow').classList.toggle('hidden', !uiAuthRequired);
    updateApiAuthBadges(apiKeyRequired);

    if (uiAuthRequired) {
      const savedUser = localStorage.getItem(STORAGE_USER_KEY) || '';
      const savedPwd = localStorage.getItem(STORAGE_KEY) || '';
      if (savedUser) $('adminUser').value = savedUser;
      if (savedPwd && (!usernameRequired || savedUser)) {
        $('adminPassword').value = savedPwd;
        await loadManifests();
      } else {
        setStatusPill('Locked', 'warn');
        $('authCard').classList.remove('hidden');
        setWorkspaceVisible(false);
      }
    } else {
      $('authCard').classList.add('hidden');
      setWorkspaceVisible(true);
      await loadManifests();
    }
  }

  async function loadManifests() {
    showAlert($('authAlert'), '', 'err');
    if (uiAuthRequired && ((usernameRequired && !getUsername()) || !getPassword())) {
      setStatusPill('Locked', 'warn');
      $('authCard').classList.remove('hidden');
      setWorkspaceVisible(false);
      showAlert(
        $('authAlert'),
        usernameRequired ? 'Please enter your username and password.' : 'Please enter the admin password.',
        'err'
      );
      return;
    }

    $('loginBtn').disabled = true;
    try {
      const res = await fetch('/ui/manifests', { headers: authHeaders() });
      if (!res.ok) {
        setStatusPill('Locked', 'warn');
        $('authCard').classList.remove('hidden');
        setWorkspaceVisible(false);
        showAlert($('authAlert'), await res.text(), 'err');
        return;
      }
      if (uiAuthRequired) {
        if (getUsername()) localStorage.setItem(STORAGE_USER_KEY, getUsername());
        else localStorage.removeItem(STORAGE_USER_KEY);
        localStorage.setItem(STORAGE_KEY, getPassword());
        $('authCard').classList.add('hidden');
        setStatusPill(getUsername() || 'Signed In', 'ok');
      } else {
        setStatusPill('Local', 'ok');
      }
      setWorkspaceVisible(true);
      manifests = await res.json();
      renderList();
    } catch {
      showAlert($('authAlert'), 'Network error reaching server.', 'err');
    } finally {
      $('loginBtn').disabled = false;
    }
  }

  function maskKeyPreview(key) {
    if (!key) return '••••';
    if (key.length <= 10) return '••••' + key.slice(-4);
    const prefix = key.startsWith('strem_') ? 'strem_' : '';
    return prefix + '••••••••' + key.slice(-4);
  }

  async function openKeysModal() {
    toggleSettings(false);
    showAlert($('keysAlert'), '', 'err');
    $('keysModal').classList.remove('hidden');
    await loadKeys();
  }

  function closeKeysModal() {
    $('keysModal').classList.add('hidden');
  }

  function renderKeys() {
    const out = $('keysList');
    out.replaceChildren();
    if (!keysState) return;

    updateApiAuthBadges(keysState.api_enforced);

    if (keysState.env_key_configured) {
      const envRow = document.createElement('div');
      envRow.className = 'key-item';
      const meta = document.createElement('div');
      meta.className = 'key-meta';
      const titleRow = document.createElement('div');
      titleRow.className = 'key-title-row';
      const nameEl = document.createElement('span');
      nameEl.className = 'key-name';
      nameEl.textContent = 'Docker Env Key (API_KEY)';
      const envPill = document.createElement('span');
      envPill.className = 'acc-badge';
      envPill.textContent = 'Env';
      titleRow.append(nameEl, envPill);
      const valEl = document.createElement('div');
      valEl.className = 'key-val mono';
      valEl.textContent = keysState.env_key_preview || '••••••••';
      meta.append(titleRow, valEl);
      envRow.appendChild(meta);
      out.appendChild(envRow);
    }

    const keys = keysState.keys || [];
    if (!keys.length && !keysState.env_key_configured) {
      const empty = document.createElement('div');
      empty.className = 'empty';
      empty.textContent = 'No API keys yet. Create one above to require an API key on /api.';
      out.appendChild(empty);
      return;
    }

    for (const k of keys) {
      const row = document.createElement('div');
      row.className = 'key-item' + (k.enabled ? '' : ' disabled');

      const meta = document.createElement('div');
      meta.className = 'key-meta';

      const titleRow = document.createElement('div');
      titleRow.className = 'key-title-row';
      const nameEl = document.createElement('span');
      nameEl.className = 'key-name';
      nameEl.textContent = k.name;
      titleRow.appendChild(nameEl);
      if (!k.enabled) {
        const paused = document.createElement('span');
        paused.className = 'state-chip';
        paused.textContent = 'Disabled';
        titleRow.appendChild(paused);
      }

      const shown = revealedKeys.has(k.id);
      const valEl = document.createElement('div');
      valEl.className = 'key-val mono';
      valEl.title = shown ? k.key : 'Hidden — click eye icon to reveal or copy';
      valEl.textContent = shown ? k.key : maskKeyPreview(k.key);
      meta.append(titleRow, valEl);

      const actions = document.createElement('div');
      actions.className = 'key-actions';

      const revealBtn = document.createElement('button');
      revealBtn.type = 'button';
      revealBtn.className = 'icon-btn';
      revealBtn.title = shown ? 'Hide key' : 'Reveal key';
      revealBtn.setAttribute('aria-label', `${shown ? 'Hide' : 'Reveal'} ${k.name}`);
      revealBtn.appendChild(iconEye());
      revealBtn.addEventListener('click', () => {
        if (revealedKeys.has(k.id)) revealedKeys.delete(k.id);
        else revealedKeys.add(k.id);
        renderKeys();
      });

      const copyKeyBtn = document.createElement('button');
      copyKeyBtn.type = 'button';
      copyKeyBtn.className = 'icon-btn primary';
      copyKeyBtn.title = 'Copy API key';
      copyKeyBtn.setAttribute('aria-label', `Copy API key for ${k.name}`);
      copyKeyBtn.appendChild(iconCopy());
      copyKeyBtn.addEventListener('click', () => copyText(k.key, copyKeyBtn, true));

      const copyUrlBtn = document.createElement('button');
      copyUrlBtn.type = 'button';
      copyUrlBtn.className = 'icon-btn primary';
      copyUrlBtn.title = 'Copy Torznab URL with ?apikey=';
      copyUrlBtn.setAttribute('aria-label', `Copy Torznab URL with key for ${k.name}`);
      copyUrlBtn.appendChild(iconLink());
      copyUrlBtn.addEventListener('click', () => {
        const fullUrl = `${window.location.origin}/api?apikey=${encodeURIComponent(k.key)}`;
        copyText(fullUrl, copyUrlBtn, true);
      });

      const toggleBtn = document.createElement('button');
      toggleBtn.type = 'button';
      toggleBtn.className = 'icon-btn ' + (k.enabled ? '' : 'primary');
      toggleBtn.title = k.enabled ? 'Disable API key' : 'Enable API key';
      toggleBtn.setAttribute('aria-label', `${k.enabled ? 'Disable' : 'Enable'} ${k.name}`);
      toggleBtn.appendChild(k.enabled ? iconPause() : iconPlay());
      toggleBtn.addEventListener('click', () => toggleKey(k.id, !k.enabled, toggleBtn));

      const delBtn = document.createElement('button');
      delBtn.type = 'button';
      delBtn.className = 'icon-btn danger';
      delBtn.title = 'Delete API key';
      delBtn.setAttribute('aria-label', `Delete ${k.name}`);
      delBtn.appendChild(iconTrash());
      delBtn.addEventListener('click', () => deleteKey(k.id, delBtn));

      actions.append(revealBtn, copyKeyBtn, copyUrlBtn, toggleBtn, delBtn);
      row.append(meta, actions);
      out.appendChild(row);
    }
  }

  async function loadKeys() {
    showAlert($('keysAlert'), '', 'err');
    try {
      const res = await fetch('/ui/keys', { headers: authHeaders() });
      if (!res.ok) {
        showAlert($('keysAlert'), await res.text(), 'err');
        return;
      }
      keysState = await res.json();
      renderKeys();
    } catch {
      showAlert($('keysAlert'), 'Network error loading API keys.', 'err');
    }
  }

  async function createKey() {
    showAlert($('keysAlert'), '', 'err');
    const inp = $('newKeyName');
    const name = inp.value.trim();
    if (!name) {
      showAlert($('keysAlert'), 'Enter a client name for this API key.', 'err');
      return;
    }
    const btn = $('createKeyBtn');
    btn.disabled = true;
    try {
      const res = await fetch('/ui/keys', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ name })
      });
      if (!res.ok) {
        showAlert($('keysAlert'), await res.text(), 'err');
        return;
      }
      const data = await res.json();
      inp.value = '';
      if (data.created && data.created.id) revealedKeys.add(data.created.id);
      keysState = data.state;
      renderKeys();
      showSnack(`Created API key "${name}"`);
    } catch {
      showAlert($('keysAlert'), 'Network error creating API key.', 'err');
    } finally {
      btn.disabled = false;
    }
  }

  async function toggleKey(id, enabled, btn) {
    btn.disabled = true;
    try {
      const res = await fetch('/ui/keys', {
        method: 'PATCH',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ id, enabled })
      });
      if (!res.ok) {
        showSnack(await res.text() || 'Failed updating key');
        btn.disabled = false;
        return;
      }
      keysState = await res.json();
      renderKeys();
      showSnack(enabled ? 'API key enabled' : 'API key disabled');
    } catch {
      showSnack('Network error updating API key');
      btn.disabled = false;
    }
  }

  async function deleteKey(id, btn) {
    btn.disabled = true;
    try {
      const res = await fetch('/ui/keys', {
        method: 'DELETE',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ id })
      });
      if (!res.ok) {
        showSnack(await res.text() || 'Failed deleting key');
        btn.disabled = false;
        return;
      }
      revealedKeys.delete(id);
      keysState = await res.json();
      renderKeys();
      showSnack('API key deleted');
    } catch {
      showSnack('Network error deleting API key');
      btn.disabled = false;
    }
  }

  async function addManifest() {
    showAlert($('addAlert'), '', 'err');
    const input = $('manifestUrl');
    const url = normalizeUrlInput(input.value);
    if (!url) {
      showAlert($('addAlert'), 'Enter a manifest URL.', 'err');
      return;
    }
    input.value = url;

    const btn = $('addBtn');
    btn.disabled = true;
    btn.textContent = 'Validating…';
    try {
      const res = await fetch('/ui/manifests', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ manifest_url: url })
      });
      if (!res.ok) {
        showAlert($('addAlert'), await res.text(), 'err');
        return;
      }
      input.value = '';
      manifests = await res.json();
      closeAddModal();
      setActivePanel('manifests');
      renderList();
      showSnack('Addon manifest verified and added');
    } catch {
      showAlert($('addAlert'), 'Network error adding manifest.', 'err');
    } finally {
      btn.disabled = false;
      btn.textContent = 'Add Manifest';
    }
  }

  async function setSelectedEnabled(enabled) {
    const urls = Array.from(selectedUrls);
    if (!urls.length) return;
    $('enableSelectedBtn').disabled = true;
    $('disableSelectedBtn').disabled = true;
    try {
      const res = await fetch('/ui/manifests', {
        method: 'PATCH',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ manifest_urls: urls, enabled })
      });
      if (!res.ok) {
        showSnack(await res.text() || 'Failed to update manifests');
        updateSelectionUI();
        return;
      }
      manifests = await res.json();
      renderList();
      showSnack(`${enabled ? 'Enabled' : 'Disabled'} ${urls.length} manifest${urls.length > 1 ? 's' : ''}`);
    } catch {
      showSnack('Network error updating manifests');
      updateSelectionUI();
    }
  }

  async function deleteManifest(url, btn) {
    btn.disabled = true;
    try {
      const res = await fetch('/ui/manifests', {
        method: 'DELETE',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ manifest_url: url })
      });
      if (!res.ok) {
        showSnack(await res.text() || 'Failed to delete manifest');
        btn.disabled = false;
        return;
      }
      selectedUrls.delete(url);
      manifests = await res.json();
      renderList();
      showSnack('Manifest removed');
    } catch {
      showSnack('Network error removing manifest');
      btn.disabled = false;
    }
  }

  function renderTestResponse(data) {
    const resolvedBar = $('resolvedBar');
    const summary = $('resolvedSummary');
    const matchChips = $('matchChips');
    const out = $('testResults');
    matchChips.replaceChildren();
    out.replaceChildren();

    resolvedBar.classList.remove('hidden');
    if (data.resolved_title) {
      const yr = data.resolved_year ? ` (${data.resolved_year})` : '';
      summary.textContent = `Testing ${mediaType === 'series' ? 'TV Show' : 'Movie'}: ${data.resolved_title}${yr} · ${data.imdb_id}`;
    } else {
      summary.textContent = `Testing IMDb ID: ${data.imdb_id}`;
    }

    if (data.matches && data.matches.length > 1) {
      for (const m of data.matches) {
        const b = document.createElement('button');
        b.type = 'button';
        b.className = 'match-btn' + (m.imdb_id === data.imdb_id ? ' active' : '');
        b.textContent = `${m.name}${m.year ? ' (' + m.year + ')' : ''} · ${m.imdb_id}`;
        b.addEventListener('click', () => {
          $('testQuery').value = m.imdb_id;
          runManifestTest(null);
        });
        matchChips.appendChild(b);
      }
    }

    for (const r of data.results) {
      const card = document.createElement('div');
      card.className = 'result-card';

      const head = document.createElement('div');
      head.className = 'result-head';

      const titleGroup = document.createElement('div');
      titleGroup.style.display = 'flex';
      titleGroup.style.alignItems = 'center';
      titleGroup.style.gap = '.4rem';
      const nameEl = document.createElement('strong');
      nameEl.textContent = r.name;
      titleGroup.appendChild(nameEl);
      if (!r.enabled) {
        const paused = document.createElement('span');
        paused.className = 'state-chip';
        paused.textContent = 'Paused';
        titleGroup.appendChild(paused);
      }

      const statusPill = document.createElement('span');
      statusPill.className = 'pill ' + (r.ok ? 'ok' : 'err');
      statusPill.textContent = r.ok
        ? `OK · ${r.stream_count} · ${r.latency_ms}ms`
        : `Err · ${r.latency_ms}ms`;

      head.append(titleGroup, statusPill);
      card.appendChild(head);

      if (r.error) {
        const errEl = document.createElement('div');
        errEl.className = 'hint';
        errEl.style.color = 'var(--md-error)';
        errEl.textContent = r.error;
        card.appendChild(errEl);
      } else if (!r.streams.length) {
        const noneEl = document.createElement('div');
        noneEl.className = 'hint';
        noneEl.textContent = '0 streams returned for this title.';
        card.appendChild(noneEl);
      } else {
        const sList = document.createElement('div');
        sList.className = 'stream-list';
        for (const st of r.streams) {
          const sRow = document.createElement('div');
          sRow.className = 'stream-row';

          const stTitle = document.createElement('span');
          stTitle.className = 'stream-title';
          stTitle.textContent = st.title;

          const stMeta = document.createElement('span');
          stMeta.className = 'stream-meta mono';
          const kindLabel = st.kind === 'http'
            ? (torrentsOnly ? 'Direct (filtered)' : 'Direct')
            : 'Torrent';
          const parts = [kindLabel];
          const sz = formatBytes(st.size_bytes);
          if (sz) parts.push(sz);
          if (st.seeders !== null && st.seeders !== undefined) parts.push(`👤 ${st.seeders}`);
          stMeta.textContent = parts.join(' · ');

          sRow.append(stTitle, stMeta);
          sList.appendChild(sRow);
        }
        card.appendChild(sList);
      }

      out.appendChild(card);
    }
  }

  async function runManifestTest(explicitUrls) {
    showAlert($('testAlert'), '', 'err');
    const urls = explicitUrls || resolveTargetManifests().map(m => m.manifest_url);

    if (!urls.length) {
      showAlert($('testAlert'), 'Add and select (or enable) at least one manifest first.', 'err');
      return;
    }

    let query = $('testQuery').value.trim();
    if (!query) {
      query = mediaType === 'series' ? 'tt1727587' : 'tt1254207';
      $('testQuery').value = query;
    }

    const btn = $('runTestBtn');
    btn.disabled = true;
    btn.lastElementChild.textContent = 'Testing…';
    $('testSelectedBtn').disabled = true;
    $('testEnabledBtn').disabled = true;

    try {
      const res = await fetch('/ui/test', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({
          manifest_urls: urls,
          query,
          media_type: mediaType,
          season: $('testSeason').value.trim() || '1',
          ep: $('testEp').value.trim() || '1'
        })
      });
      if (!res.ok) {
        showAlert($('testAlert'), await res.text(), 'err');
        return;
      }
      renderTestResponse(await res.json());
    } catch {
      showAlert($('testAlert'), 'Network error running manifest test.', 'err');
    } finally {
      btn.disabled = false;
      btn.lastElementChild.textContent = 'Test';
      $('testEnabledBtn').disabled = false;
      updateSelectionUI();
    }
  }

  function setMediaType(next) {
    mediaType = next;
    $('modeMovieBtn').classList.toggle('active', next === 'movie');
    $('modeSeriesBtn').classList.toggle('active', next === 'series');
    $('seriesFields').classList.toggle('hidden', next !== 'series');
  }

  function toggleSettings(open) {
    $('settingsModal').classList.toggle('hidden', !open);
  }

  $('manifestsHead').addEventListener('click', () => setActivePanel(activePanel === 'manifests' ? 'test' : 'manifests'));
  $('testHead').addEventListener('click', () => setActivePanel(activePanel === 'test' ? 'manifests' : 'test'));
  $('manifestsHead').addEventListener('keydown', (e) => {
    if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setActivePanel(activePanel === 'manifests' ? 'test' : 'manifests'); }
  });
  $('testHead').addEventListener('keydown', (e) => {
    if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setActivePanel(activePanel === 'test' ? 'manifests' : 'test'); }
  });

  $('openAddModalBtn').addEventListener('click', openAddModal);
  $('closeAddModalBtn').addEventListener('click', closeAddModal);
  $('addModal').addEventListener('click', (e) => { if (e.target === $('addModal')) closeAddModal(); });

  $('openKeysModalBtn').addEventListener('click', openKeysModal);
  $('settingsKeysBtn').addEventListener('click', openKeysModal);
  $('closeKeysModalBtn').addEventListener('click', closeKeysModal);
  $('keysModal').addEventListener('click', (e) => { if (e.target === $('keysModal')) closeKeysModal(); });
  $('createKeyBtn').addEventListener('click', createKey);

  $('settingsBtn').addEventListener('click', () => toggleSettings(true));
  $('closeSettingsBtn').addEventListener('click', () => toggleSettings(false));
  $('settingsModal').addEventListener('click', (e) => { if (e.target === $('settingsModal')) toggleSettings(false); });
  $('closeCopyModalBtn').addEventListener('click', closeCopyModal);
  $('copyModal').addEventListener('click', (e) => { if (e.target === $('copyModal')) closeCopyModal(); });
  $('copyModalInput').addEventListener('click', (e) => { e.target.select(); });
  $('retryCopyBtn').addEventListener('click', async () => {
    const val = $('copyModalInput').value;
    const ok = await copyText(val, $('retryCopyBtn'), false);
    if (ok) setTimeout(closeCopyModal, 400);
  });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      if (!$('copyModal').classList.contains('hidden')) closeCopyModal();
      else if (!$('keysModal').classList.contains('hidden')) closeKeysModal();
      else if (!$('addModal').classList.contains('hidden')) closeAddModal();
      else toggleSettings(false);
    }
  });

  $('copyTzBtn').addEventListener('click', () => copyText($('tzUrl').textContent, $('copyTzBtn'), true));
  $('togglePwdBtn').addEventListener('click', () => {
    const inp = $('adminPassword');
    const isPass = inp.type === 'password';
    inp.type = isPass ? 'text' : 'password';
    $('togglePwdBtn').textContent = isPass ? 'Hide' : 'Show';
  });
  $('loginBtn').addEventListener('click', loadManifests);
  $('refreshBtn').addEventListener('click', loadManifests);
  $('addBtn').addEventListener('click', addManifest);
  $('selectAllChk').addEventListener('change', () => {
    if ($('selectAllChk').checked) {
      selectedUrls = new Set(manifests.map(m => m.manifest_url));
    } else {
      selectedUrls.clear();
    }
    renderList();
  });
  $('enableSelectedBtn').addEventListener('click', () => setSelectedEnabled(true));
  $('disableSelectedBtn').addEventListener('click', () => setSelectedEnabled(false));
  $('testSelectedBtn').addEventListener('click', () => {
    setActivePanel('test');
    runManifestTest(Array.from(selectedUrls));
  });
  $('testEnabledBtn').addEventListener('click', () => {
    selectedUrls.clear();
    renderList();
    setActivePanel('test');
    runManifestTest(manifests.filter(m => m.enabled).map(m => m.manifest_url));
  });
  $('runTestBtn').addEventListener('click', () => runManifestTest(null));
  $('modeMovieBtn').addEventListener('click', () => setMediaType('movie'));
  $('modeSeriesBtn').addEventListener('click', () => setMediaType('series'));
  $('logoutBtn').addEventListener('click', () => {
    localStorage.removeItem(STORAGE_KEY);
    localStorage.removeItem(STORAGE_USER_KEY);
    $('adminUser').value = '';
    $('adminPassword').value = '';
    manifests = [];
    keysState = null;
    revealedKeys.clear();
    selectedUrls.clear();
    toggleSettings(false);
    closeKeysModal();
    setStatusPill('Locked', 'warn');
    $('authCard').classList.remove('hidden');
    setWorkspaceVisible(false);
  });

  $('adminUser').addEventListener('keydown', (e) => { if (e.key === 'Enter') loadManifests(); });
  $('adminPassword').addEventListener('keydown', (e) => { if (e.key === 'Enter') loadManifests(); });
  $('manifestUrl').addEventListener('keydown', (e) => { if (e.key === 'Enter') addManifest(); });
  $('newKeyName').addEventListener('keydown', (e) => { if (e.key === 'Enter') createKey(); });
  $('testQuery').addEventListener('keydown', (e) => { if (e.key === 'Enter') runManifestTest(null); });

  init();
})();
</script>
</body>
</html>"##,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_stream_entry_plain(st: StremioStream) -> Option<ParsedStream> {
        parse_stream_entry(st, None, None, None)
    }

    #[test]
    fn test_constant_time_eq() {
        assert!(constant_time_eq("secret-123", "secret-123"));
        assert!(!constant_time_eq("secret-123", "secret-124"));
        assert!(!constant_time_eq("secret-123", "secret-12"));
        assert!(!constant_time_eq("", "a"));
    }

    #[test]
    fn test_validate_manifest_url() {
        assert!(validate_manifest_url("https://example-addon.local/manifest.json").is_ok());
        assert!(validate_manifest_url("https://addon.example/sub/manifest.json?token=abc").is_ok());
        assert!(validate_manifest_url("ftp://addon.example/manifest.json").is_err());
        assert!(validate_manifest_url("https://user:pass@addon.example/manifest.json").is_err());
        assert!(validate_manifest_url("https://addon.example/not-manifest").is_err());
    }

    #[test]
    fn test_normalize_stremio_scheme() {
        assert_eq!(
            normalize_manifest_input("  stremio://example-addon.local/manifest.json "),
            "https://example-addon.local/manifest.json"
        );
    }

    #[test]
    fn test_legacy_config_defaults_enabled_true() {
        let json =
            r#"{"manifests":[{"name":"Legacy","manifest_url":"https://a.example/manifest.json"}]}"#;
        let cfg: AppConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.manifests.len(), 1);
        assert!(cfg.manifests[0].enabled);
    }

    #[test]
    fn test_ssrf_ip_blocking() {
        let metadata: IpAddr = "169.254.169.254".parse().unwrap();
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let private_v4: IpAddr = "192.168.1.50".parse().unwrap();
        let mapped_v6: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        let public_v4: IpAddr = "1.1.1.1".parse().unwrap();

        assert!(is_blocked_ip(metadata, false));
        assert!(is_blocked_ip(metadata, true));
        assert!(is_blocked_ip(loopback, false));
        assert!(!is_blocked_ip(loopback, true));
        assert!(is_blocked_ip(private_v4, false));
        assert!(!is_blocked_ip(private_v4, true));
        assert!(is_blocked_ip(mapped_v6, false));
        assert!(!is_blocked_ip(public_v4, false));
    }

    #[test]
    fn test_sanitize_imdb_and_nums() {
        assert_eq!(sanitize_imdb_id("tt1254207"), Some("tt1254207".to_string()));
        assert_eq!(sanitize_imdb_id("1254207"), Some("tt1254207".to_string()));
        assert_eq!(sanitize_imdb_id("tt1254207/../admin"), None);
        assert_eq!(sanitize_imdb_id("123"), None);

        assert_eq!(sanitize_positive_num(None, "1"), Some("1".to_string()));
        assert_eq!(
            sanitize_positive_num(Some(&"12".to_string()), "1"),
            Some("12".to_string())
        );
        assert_eq!(
            sanitize_positive_num(Some(&"1/../x".to_string()), "1"),
            None
        );
    }

    #[test]
    fn test_build_stream_url_preserves_query() {
        let u = build_stream_url(
            "https://addon.example/cfg/manifest.json?key=xyz",
            "series",
            "tt1727587:1:1",
        )
        .unwrap();
        assert_eq!(
            u.as_str(),
            "https://addon.example/cfg/stream/series/tt1727587:1:1.json?key=xyz"
        );
    }

    #[test]
    fn test_size_and_seeders_parsing() {
        let desc = "Movie.2024.1080p.WEB-DL\n👤 142 💾 4.5 GB ⚙️ SampleAddon";
        assert_eq!(parse_seeders_from_text(desc), Some(142));
        let size = parse_size_from_text(desc).unwrap();
        assert!(size > 4_800_000_000 && size < 4_900_000_000);
    }

    #[test]
    fn test_escape_xml_and_render_rss() {
        assert_eq!(escape_xml("<a&b>\"'\x01"), "&lt;a&amp;b&gt;&quot;&apos;");
        let rss = render_rss(&[TorznabItem {
            title: "Test <Movie> 1080p".to_string(),
            link: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_string(),
            category: "2000".to_string(),
            media_type: "movie".to_string(),
            source_name: Some("SampleAddon".to_string()),
            details: Some("1080p WEB-DL".to_string()),
            is_torrent: true,
            info_hash: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            size_bytes: Some(1024),
            seeders: Some(10),
            imdb_id: Some("1254207".to_string()),
            season: None,
            episode: None,
        }]);
        assert!(rss.contains("<title>Test &lt;Movie&gt; 1080p</title>"));
        assert!(rss.contains("<torznab:attr name=\"indexer\" value=\"SampleAddon\"/>"));
        assert!(rss.contains("<torznab:attr name=\"size\" value=\"1024\"/>"));
        assert!(rss.contains("<torznab:attr name=\"seeders\" value=\"10\"/>"));
        assert!(rss.contains("<torznab:attr name=\"leechers\" value=\"0\"/>"));
        assert!(rss.contains("<torznab:attr name=\"category\" value=\"2040\"/>"));
        assert!(rss.contains("<torznab:attr name=\"imdb\" value=\"1254207\"/>"));
        assert!(rss.contains("<torznab:attr name=\"downloadvolumefactor\" value=\"0\"/>"));
    }

    #[test]
    fn test_slice_items_and_cache_bounds() {
        let item = |name: &str| TorznabItem {
            title: name.to_string(),
            link: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_string(),
            category: "2000".to_string(),
            media_type: "movie".to_string(),
            source_name: None,
            details: None,
            is_torrent: true,
            info_hash: None,
            size_bytes: None,
            seeders: None,
            imdb_id: None,
            season: None,
            episode: None,
        };
        let list = vec![item("a"), item("b"), item("c")];
        assert_eq!(slice_items(&list, 1, 2).len(), 2);
        assert_eq!(slice_items(&list, 1, 2)[0].title, "b");
        assert_eq!(slice_items(&list, 5, 10).len(), 0);

        let mut cache = HashMap::new();
        let ttl = Duration::from_secs(900);
        for i in 0..(MAX_CACHE_ENTRIES + 5) {
            insert_cache_entry(&mut cache, format!("movie:tt{i:07}"), vec![item("x")], ttl);
        }
        assert_eq!(cache.len(), MAX_CACHE_ENTRIES);

        let mut exp_cache = HashMap::new();
        exp_cache.insert(
            "movie:tt0000001".to_string(),
            (
                Instant::now() - Duration::from_secs(1000),
                vec![item("old")],
            ),
        );
        insert_cache_entry(
            &mut exp_cache,
            "movie:tt0000002".to_string(),
            vec![item("new")],
            ttl,
        );
        assert!(!exp_cache.contains_key("movie:tt0000001"));
        assert!(exp_cache.contains_key("movie:tt0000002"));
    }

    #[tokio::test]
    async fn test_end_to_end_torznab_ui_persistence_and_cache() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let fail_upstream = Arc::new(AtomicBool::new(false));

        let mock_hits = upstream_hits.clone();
        let mock_fail = fail_upstream.clone();
        let mock_app = Router::new()
            .route(
                "/manifest.json",
                get(|| async { Json(serde_json::json!({ "name": "MockAddon" })) }),
            )
            .route(
                "/catalog/{media_type}/top/{extra}",
                get(|| async {
                    Json(serde_json::json!({
                        "metas": [{
                            "id": "tt1254207",
                            "name": "Big Buck Bunny",
                            "releaseInfo": "2008"
                        }]
                    }))
                }),
            )
            .route(
                "/stream/{media_type}/{id}",
                get(move || {
                    let hits = mock_hits.clone();
                    let fail = mock_fail.clone();
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        if fail.load(Ordering::SeqCst) {
                            return (StatusCode::GATEWAY_TIMEOUT, "upstream timeout")
                                .into_response();
                        }
                        Json(serde_json::json!({
                            "streams": [
                                {
                                    "title": "Big.Buck.Bunny.2008.1080p.BluRay\n👤 88 💾 4.5 GB ⚙️ Mock",
                                    "infoHash": "0123456789ABCDEF0123456789ABCDEF01234567",
                                    "sources": ["tracker:udp://tracker.example:6969/announce"]
                                },
                                {
                                    "title": "Big.Buck.Bunny.Direct.mkv",
                                    "url": "https://cdn.example/big-buck-bunny.mkv"
                                }
                            ]
                        }))
                        .into_response()
                    }
                }),
            );

        let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock_listener.local_addr().unwrap();
        let mock_handle = tokio::spawn(async move {
            let _ = axum::serve(mock_listener, mock_app).await;
        });

        let temp_dir = env::temp_dir().join(format!("stb-test-{}", std::process::id()));
        let _ = fs::create_dir_all(&temp_dir).await;
        let data_path = temp_dir.join("config.json");
        let _ = fs::remove_file(&data_path).await;

        let mock_base = format!("http://{mock_addr}");
        let make_state = |cfg: AppConfig, admin_password: Option<String>| AppState {
            admin_user: None,
            admin_password,
            ui_auth_required: true,
            env_api_key: None,
            require_api_key: false,
            torrents_only: true,
            addon_tag_in_title: true,
            data_path: data_path.clone(),
            allow_private_networks: true,
            cinemeta_base: mock_base.clone(),
            config: Arc::new(RwLock::new(cfg)),
            cache: Arc::new(RwLock::new(HashMap::new())),
            plugin_jobs: Arc::new(RwLock::new(Vec::new())),
            http: Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(Policy::none())
                .build()
                .unwrap(),
            stream_http: Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(Policy::none())
                .build()
                .unwrap(),
        };

        // Test open local mode (no ADMIN_PASSWORD / UI_AUTH=false)
        let local_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_addr = local_listener.local_addr().unwrap();
        let mut open_state = make_state(AppConfig::default(), None);
        open_state.ui_auth_required = false;
        let local_handle = tokio::spawn(async move {
            let _ = axum::serve(local_listener, build_app(open_state)).await;
        });

        let client = Client::new();
        let status_res: serde_json::Value = client
            .get(format!("http://{local_addr}/ui/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status_res["password_configured"], false);
        assert_eq!(status_res["ui_auth_required"], false);
        assert_eq!(
            client
                .get(format!("http://{local_addr}/ui/manifests"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        local_handle.abort();

        // Admin-password mode tests
        let bridge_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge_addr = bridge_listener.local_addr().unwrap();
        let bridge_app = build_app(make_state(
            AppConfig::default(),
            Some("test-secret-key".to_string()),
        ));
        let bridge_handle = tokio::spawn(async move {
            let _ = axum::serve(bridge_listener, bridge_app).await;
        });

        let base = format!("http://{bridge_addr}");

        // 1. UI endpoints reject missing/wrong X-Admin-Password when UI auth is enabled
        for method in [
            reqwest::Method::GET,
            reqwest::Method::POST,
            reqwest::Method::PATCH,
            reqwest::Method::DELETE,
        ] {
            let unauth = client
                .request(method.clone(), format!("{base}/ui/manifests"))
                .header("content-type", "application/json")
                .body(r#"{"manifest_url":"http://127.0.0.1/manifest.json","enabled":false}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

            let wrong = client
                .request(method, format!("{base}/ui/manifests"))
                .header("x-admin-password", "wrong-key")
                .header("content-type", "application/json")
                .body(r#"{"manifest_url":"http://127.0.0.1/manifest.json","enabled":false}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
        }

        // 2. Add manifest via UI API using X-Admin-Password
        let manifest_url = format!("http://{mock_addr}/manifest.json");
        let added = client
            .post(format!("{base}/ui/manifests"))
            .header("x-admin-password", "test-secret-key")
            .json(&serde_json::json!({ "manifest_url": manifest_url }))
            .send()
            .await
            .unwrap();
        assert_eq!(added.status(), StatusCode::OK);
        let list_json: Vec<ManifestEntry> = added.json().await.unwrap();
        assert_eq!(list_json.len(), 1);
        assert_eq!(list_json[0].name, "MockAddon");
        assert!(list_json[0].enabled);

        // 3. Test individual/bulk manifest with movie title (resolved via Cinemeta)
        let title_test: serde_json::Value = client
            .post(format!("{base}/ui/test"))
            .header("x-admin-password", "test-secret-key")
            .json(&serde_json::json!({
                "manifest_urls": [manifest_url],
                "query": "Big Buck Bunny",
                "media_type": "movie"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(title_test["imdb_id"], "tt1254207");
        assert_eq!(title_test["resolved_title"], "Big Buck Bunny");
        assert_eq!(title_test["results"][0]["ok"], true);
        assert_eq!(title_test["results"][0]["stream_count"], 2);
        assert_eq!(title_test["results"][0]["streams"][0]["kind"], "torrent");
        assert_eq!(title_test["results"][0]["streams"][1]["kind"], "http");
        upstream_hits.store(0, Ordering::SeqCst);

        // 4. /api does NOT require an API key even when admin password is set
        let caps_no_key = client
            .get(format!("{base}/api?t=caps"))
            .send()
            .await
            .unwrap();
        assert_eq!(caps_no_key.status(), StatusCode::OK);
        assert!(caps_no_key.text().await.unwrap().contains("<caps>"));

        // 5. t=caps -> valid <caps> XML (also via / and /api/)
        let caps_res = client
            .get(format!("{base}/api?t=caps"))
            .send()
            .await
            .unwrap();
        assert_eq!(caps_res.status(), StatusCode::OK);
        let caps_xml = caps_res.text().await.unwrap();
        assert!(caps_xml.contains("<caps>") && caps_xml.contains(r#"id="2000""#));

        let root_caps = client.get(format!("{base}/?t=caps")).send().await.unwrap();
        assert_eq!(root_caps.status(), StatusCode::OK);
        assert!(root_caps.text().await.unwrap().contains("<caps>"));

        let slash_caps = client
            .get(format!("{base}/api/?t=caps"))
            .send()
            .await
            .unwrap();
        assert_eq!(slash_caps.status(), StatusCode::OK);
        assert!(slash_caps.text().await.unwrap().contains("<caps>"));

        // 5b. t=search&q=Big Buck Bunny resolves title via Cinemeta without imdbid
        let q_search = client
            .get(format!(
                "{base}/api?t=search&q=Big%20Buck%20Bunny&apikey=test-secret-key"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(q_search.status(), StatusCode::OK);
        let q_xml = q_search.text().await.unwrap();
        assert!(q_xml.contains("<item>"));
        assert!(q_xml.contains("<pubDate>"));
        assert!(q_xml.contains(r#"name="magneturl""#));
        upstream_hits.store(0, Ordering::SeqCst);
        // Clear cache via toggle round-trip before next cache assertions
        client
            .patch(format!("{base}/ui/manifests"))
            .header("x-api-key", "test-secret-key")
            .json(&serde_json::json!({ "manifest_url": manifest_url, "enabled": false }))
            .send()
            .await
            .unwrap();
        client
            .patch(format!("{base}/ui/manifests"))
            .header("x-api-key", "test-secret-key")
            .json(&serde_json::json!({ "manifest_url": manifest_url, "enabled": true }))
            .send()
            .await
            .unwrap();

        let (cleaned_q, se) = extract_season_ep_from_query("ExampleShow S02E05");
        assert_eq!(cleaned_q, "ExampleShow");
        assert_eq!(se, Some(("2".to_string(), "5".to_string())));

        // 6. Disable manifest -> /api returns 0 items and makes 0 upstream hits
        let disabled_res = client
            .patch(format!("{base}/ui/manifests"))
            .header("x-api-key", "test-secret-key")
            .json(&serde_json::json!({ "manifest_url": manifest_url, "enabled": false }))
            .send()
            .await
            .unwrap();
        assert_eq!(disabled_res.status(), StatusCode::OK);
        let disabled_list: Vec<ManifestEntry> = disabled_res.json().await.unwrap();
        assert!(!disabled_list[0].enabled);

        let paused_api = client
            .get(format!(
                "{base}/api?t=movie&imdbid=tt1254207&apikey=test-secret-key"
            ))
            .send()
            .await
            .unwrap();
        assert!(!paused_api.text().await.unwrap().contains("<item>"));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

        // Re-enable manifest via bulk manifest_urls array
        let bulk_re_enabled: Vec<ManifestEntry> = client
            .patch(format!("{base}/ui/manifests"))
            .header("x-admin-password", "test-secret-key")
            .json(&serde_json::json!({ "manifest_urls": [manifest_url], "enabled": true }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(bulk_re_enabled[0].enabled);

        // 7. Failed upstream timeout is NOT cached as empty result
        fail_upstream.store(true, Ordering::SeqCst);
        let failed_res = client
            .get(format!(
                "{base}/api?t=movie&imdbid=tt1254207&apikey=test-secret-key"
            ))
            .send()
            .await
            .unwrap();
        assert!(!failed_res.text().await.unwrap().contains("<item>"));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 1);

        fail_upstream.store(false, Ordering::SeqCst);
        let movie_res = client
            .get(format!(
                "{base}/api?t=movie&imdbid=tt1254207&apikey=test-secret-key"
            ))
            .send()
            .await
            .unwrap();
        let movie_xml = movie_res.text().await.unwrap();
        assert!(movie_xml.contains("<title>Big.Buck.Bunny.2008.1080p.BluRay [MockAddon]</title>"));
        assert!(movie_xml.contains(r#"<torznab:attr name="indexer" value="MockAddon"/>"#));
        assert!(movie_xml.contains("Source: MockAddon"));
        assert!(movie_xml.contains(r#"<torznab:attr name="imdb" value="1254207"/>"#));
        assert!(movie_xml.contains(r#"<torznab:attr name="category" value="2040"/>"#));
        assert!(movie_xml.contains(r#"<torznab:attr name="downloadvolumefactor" value="0"/>"#));
        assert!(!movie_xml.contains("Big.Buck.Bunny.Direct.mkv"));
        assert!(movie_xml.contains(r#"name="seeders" value="88""#));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 2);

        // Cache hit avoids second upstream call
        let cached_movie = client
            .get(format!(
                "{base}/api?t=movie&imdbid=tt1254207&apikey=test-secret-key"
            ))
            .send()
            .await
            .unwrap();
        assert!(cached_movie.text().await.unwrap().contains("<item>"));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 2);

        // 8. Config persistence across restart
        bridge_handle.abort();
        let reloaded_cfg = load_config(&data_path).await;
        assert_eq!(reloaded_cfg.manifests.len(), 1);
        assert!(reloaded_cfg.manifests[0].enabled);

        mock_handle.abort();
        let _ = fs::remove_dir_all(&temp_dir).await;
    }

    #[test]
    fn test_torrent_vs_direct_media_classification() {
        let magnet_stream = parse_stream_entry_plain(StremioStream {
            name: None,
            title: Some("Movie.Magnet".to_string()),
            description: None,
            info_hash: None,
            url: Some("magnet:?xt=urn:btih:0123456789ABCDEF0123456789ABCDEF01234567".to_string()),
            sources: vec![],
            behavior_hints: None,
        })
        .unwrap();
        assert!(magnet_stream.is_torrent);
        assert_eq!(
            magnet_stream.info_hash.as_deref(),
            Some("0123456789abcdef0123456789abcdef01234567")
        );

        let dot_torrent = parse_stream_entry_plain(StremioStream {
            name: None,
            title: Some("Movie.Torrent".to_string()),
            description: None,
            info_hash: None,
            url: Some("https://cdn.example/download/movie.torrent?key=1".to_string()),
            sources: vec![],
            behavior_hints: None,
        })
        .unwrap();
        assert!(dot_torrent.is_torrent);

        let mkv_stream = parse_stream_entry_plain(StremioStream {
            name: None,
            title: Some("Movie.MKV".to_string()),
            description: None,
            info_hash: None,
            url: Some("https://cdn.example/stream/movie.mkv".to_string()),
            sources: vec![],
            behavior_hints: None,
        })
        .unwrap();
        assert!(!mkv_stream.is_torrent);
    }

    #[test]
    fn test_generic_addon_title_and_metadata_parsing() {
        // Addon-style: line 1 has quality/codec icons, actual name in behaviorHints.filename
        let mf_filename = parse_stream_entry_plain(StremioStream {
            name: Some("SampleAddon | Midnight\n720p".to_string()),
            title: None,
            description: Some("📺 HDRip 🎞 avc 🎵 AAC\n💾 2.8 GB 👥 45".to_string()),
            info_hash: Some("0123456789ABCDEF0123456789ABCDEF01234567".to_string()),
            url: None,
            sources: vec![],
            behavior_hints: Some(BehaviorHints {
                video_size: None,
                filename: Some("Scene.2025.720p.HDRip.x264.AAC.mkv".to_string()),
                ..Default::default()
            }),
        })
        .unwrap();
        assert_eq!(mf_filename.clean_title, "Scene.2025.720p.HDRip.x264.AAC");
        assert_eq!(mf_filename.seeders, Some(45));
        assert!(mf_filename.size_bytes.is_some());

        // Folder-style metadata line `📂 ...`
        let mf_folder = parse_stream_entry_plain(StremioStream {
            name: None,
            title: Some("   ".to_string()),
            description: Some(
                "📺 SCR 🎞 avc 🎵 AAC\n📂 Scene.2025.720p.SCR.x264.mp4\n💾 2.7 GB 👤 4312"
                    .to_string(),
            ),
            info_hash: Some("0123456789ABCDEF0123456789ABCDEF01234567".to_string()),
            url: None,
            sources: vec![],
            behavior_hints: None,
        })
        .unwrap();
        assert_eq!(mf_folder.clean_title, "Scene.2025.720p.SCR.x264");
        assert_eq!(mf_folder.seeders, Some(4312));

        // Quality-only line 1 falls back to behaviorHints.filename
        let quality_only = parse_stream_entry_plain(StremioStream {
            name: None,
            title: Some("1080p WEB-DL x265".to_string()),
            description: None,
            info_hash: Some("0123456789ABCDEF0123456789ABCDEF01234567".to_string()),
            url: None,
            sources: vec![],
            behavior_hints: Some(BehaviorHints {
                video_size: Some(1_500_000_000),
                filename: Some("Sintel.2010.1080p.WEB-DL.x265.mkv".to_string()),
                ..Default::default()
            }),
        })
        .unwrap();
        assert_eq!(quality_only.clean_title, "Sintel.2010.1080p.WEB-DL.x265");

        // Subfolder with short leaf preserves folder name
        assert_eq!(
            clean_filename_candidate("Show.S01.1080p/E01.mkv").as_deref(),
            Some("Show.S01.1080p")
        );

        // HTTPS/Debrid stream: size after word with 'hub'/'tb', missing metadata tags enriched from `name`/description, and default seeders populated
        let debrid_stream = parse_stream_entry_plain(StremioStream {
            name: Some("DirectAddon Bridge · Main\n1080p • HEVC".to_string()),
            title: Some(
                "Example.Movie.2026.1080p.WEB-DL.DDP5.1.ATMOS-RELEASEHUB\n💾 7.9 GB 🌐 English"
                    .to_string(),
            ),
            description: None,
            info_hash: None,
            url: Some("https://cdn.debrid.example/stream/example.mkv".to_string()),
            sources: vec![],
            behavior_hints: None,
        })
        .unwrap();
        assert!(!debrid_stream.is_torrent);
        assert_eq!(debrid_stream.seeders, Some(100));
        assert!(debrid_stream.size_bytes.unwrap() > 8_400_000_000);
        assert!(debrid_stream.clean_title.contains("1080p"));
        assert!(debrid_stream.clean_title.contains("HEVC"));
        assert!(debrid_stream.clean_title.contains("English"));

        // Server-only label stream (e.g., DesiFlix) prepends resolved show/movie title + SxxExx
        let desi_stream = parse_stream_entry(
            StremioStream {
                name: Some("DesiFlix".to_string()),
                title: Some("playdesi · Server 1".to_string()),
                description: None,
                info_hash: None,
                url: Some("https://cdn.desiflix.example/stream/ep1.m3u8".to_string()),
                sources: vec![],
                behavior_hints: None,
            },
            Some("Koffee with Karan"),
            Some("1"),
            Some("1"),
        )
        .unwrap();
        assert_eq!(
            desi_stream.clean_title,
            "Koffee.with.Karan.S01E01 playdesi Server 1"
        );

        let tv_rss = render_rss(&[TorznabItem {
            title: format!("{} [DirectAddon]", debrid_stream.clean_title),
            link: debrid_stream.link,
            category: "5000".to_string(),
            media_type: "series".to_string(),
            source_name: Some("DirectAddon".to_string()),
            details: debrid_stream.summary,
            is_torrent: debrid_stream.is_torrent,
            info_hash: debrid_stream.info_hash,
            size_bytes: debrid_stream.size_bytes,
            seeders: debrid_stream.seeders,
            imdb_id: Some("1727587".to_string()),
            season: Some("2".to_string()),
            episode: Some("5".to_string()),
        }]);
        assert!(tv_rss.contains(r#"<torznab:attr name="category" value="5040"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="type" value="series"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="season" value="2"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="episode" value="5"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="seeders" value="100"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="leechers" value="0"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="peers" value="100"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="files" value="1"/>"#));
        assert!(tv_rss.contains(r#"<torznab:attr name="grabs" value="1"/>"#));
        assert!(tv_rss.contains(r#"type="video/x-matroska""#));
        assert!(tv_rss.contains(r#"<torznab:attr name="protocol" value="direct"/>"#));
        assert!(tv_rss.contains("Source: DirectAddon (Direct)"));
        assert_eq!(
            enclosure_mime_type("https://cdn.example/a.mp4?token=1", false),
            "video/mp4"
        );
        assert_eq!(
            enclosure_mime_type("https://cdn.example/a.torrent", true),
            "application/x-bittorrent"
        );
    }

    #[tokio::test]
    async fn test_probe_direct_content_length() {
        use axum::routing::{head, on, MethodFilter};
        let app = Router::new()
            .route(
                "/head-ok.mkv",
                head(|| async { (StatusCode::OK, [(header::CONTENT_LENGTH, "1500000000")], "") }),
            )
            .route(
                "/range-only.mp4",
                on(MethodFilter::GET, || async {
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [(header::CONTENT_RANGE, "bytes 0-0/2400000000")],
                        "x",
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let http = Client::builder().redirect(Policy::none()).build().unwrap();
        assert_eq!(
            probe_direct_content_length(&http, &format!("http://{addr}/head-ok.mkv"), true).await,
            Some(1_500_000_000)
        );
        assert_eq!(
            probe_direct_content_length(&http, &format!("http://{addr}/range-only.mp4"), true)
                .await,
            Some(2_400_000_000)
        );
        // Blocked when allow_private = false
        assert_eq!(
            probe_direct_content_length(&http, &format!("http://{addr}/head-ok.mkv"), false).await,
            None
        );

        srv.abort();
    }

    #[test]
    fn test_interleave_addon_items() {
        let mk = |t: &str| TorznabItem {
            title: t.to_string(),
            link: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_string(),
            category: "2000".to_string(),
            media_type: "movie".to_string(),
            source_name: None,
            details: None,
            is_torrent: true,
            info_hash: None,
            size_bytes: None,
            seeders: None,
            imdb_id: None,
            season: None,
            episode: None,
        };
        let mixed = interleave_addon_items(vec![
            vec![mk("T1"), mk("T2"), mk("T3")],
            vec![mk("M1"), mk("M2")],
        ]);
        let titles: Vec<&str> = mixed.iter().map(|i| i.title.as_str()).collect();
        assert_eq!(titles, vec!["T1", "M1", "T2", "M2", "T3"]);
    }

    #[tokio::test]
    async fn test_user_auth_and_api_key_management() {
        let temp_dir = env::temp_dir().join(format!("stb-auth-test-{}", std::process::id()));
        let _ = fs::create_dir_all(&temp_dir).await;
        let data_path = temp_dir.join("config.json");
        let _ = fs::remove_file(&data_path).await;

        let state = AppState {
            admin_user: Some("alice".to_string()),
            admin_password: Some("s3cret-pass".to_string()),
            ui_auth_required: true,
            env_api_key: Some("env-static-key-9999".to_string()),
            require_api_key: false,
            torrents_only: true,
            addon_tag_in_title: true,
            data_path: data_path.clone(),
            allow_private_networks: false,
            cinemeta_base: DEFAULT_CINEMETA_BASE.to_string(),
            config: Arc::new(RwLock::new(AppConfig::default())),
            cache: Arc::new(RwLock::new(HashMap::new())),
            plugin_jobs: Arc::new(RwLock::new(Vec::new())),
            http: Client::new(),
            stream_http: Client::new(),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, build_app(state)).await;
        });

        let base = format!("http://{addr}");
        let client = Client::new();

        // 1. /ui/status reflects username_required & api_key_required
        let status: serde_json::Value = client
            .get(format!("{base}/ui/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["username_required"], true);
        assert_eq!(status["password_configured"], true);
        assert_eq!(status["ui_auth_required"], true);
        assert_eq!(status["api_key_required"], true);

        // 2. UI endpoints require BOTH matching X-Admin-User and X-Admin-Password
        assert_eq!(
            client
                .get(format!("{base}/ui/keys"))
                .header("x-admin-password", "s3cret-pass")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .get(format!("{base}/ui/keys"))
                .header("x-admin-user", "bob")
                .header("x-admin-password", "s3cret-pass")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        let keys_init: serde_json::Value = client
            .get(format!("{base}/ui/keys"))
            .header("x-admin-user", "alice")
            .header("x-admin-password", "s3cret-pass")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(keys_init["env_key_configured"], true);
        assert_eq!(keys_init["env_key_preview"], "••••••••9999");

        // 3. Create managed API key
        let created_res = client
            .post(format!("{base}/ui/keys"))
            .header("x-admin-user", "alice")
            .header("x-admin-password", "s3cret-pass")
            .json(&serde_json::json!({ "name": "HolyArrs" }))
            .send()
            .await
            .unwrap();
        assert_eq!(created_res.status(), StatusCode::CREATED);
        let created_json: serde_json::Value = created_res.json().await.unwrap();
        let key_id = created_json["created"]["id"].as_str().unwrap().to_string();
        let key_val = created_json["created"]["key"].as_str().unwrap().to_string();
        assert!(key_val.starts_with("strem_"));
        assert_eq!(created_json["created"]["name"], "HolyArrs");

        // 4. /api enforces API keys (query param, X-Api-Key, Bearer, and env key)
        let unauth_api = client
            .get(format!("{base}/api?t=caps"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_api.status(), StatusCode::UNAUTHORIZED);
        assert!(unauth_api.text().await.unwrap().contains(r#"code="100""#));

        assert_eq!(
            client
                .get(format!("{base}/api?t=caps&apikey={key_val}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("{base}/api?t=caps"))
                .header("x-api-key", &key_val)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("{base}/api?t=caps"))
                .header("authorization", format!("Bearer {key_val}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("{base}/api?t=caps&apikey=env-static-key-9999"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // 5. Disabling the managed key blocks its /api access cleanly
        let toggled = client
            .patch(format!("{base}/ui/keys"))
            .header("x-admin-user", "alice")
            .header("x-admin-password", "s3cret-pass")
            .json(&serde_json::json!({ "id": key_id, "enabled": false }))
            .send()
            .await
            .unwrap();
        assert_eq!(toggled.status(), StatusCode::OK);
        assert_eq!(
            client
                .get(format!("{base}/api?t=caps&apikey={key_val}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        // 6. Delete key and verify persistence
        let deleted: serde_json::Value = client
            .delete(format!("{base}/ui/keys"))
            .header("x-admin-user", "alice")
            .header("x-admin-password", "s3cret-pass")
            .json(&serde_json::json!({ "id": key_id }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(deleted["keys"].as_array().unwrap().len(), 0);

        handle.abort();
        let _ = fs::remove_dir_all(&temp_dir).await;
    }

    #[tokio::test]
    async fn test_logo_and_favicon_routes() {
        let state = AppState {
            admin_user: None,
            admin_password: None,
            ui_auth_required: false,
            env_api_key: None,
            require_api_key: false,
            torrents_only: true,
            addon_tag_in_title: true,
            data_path: env::temp_dir().join("stb-logo-unused.json"),
            allow_private_networks: false,
            cinemeta_base: DEFAULT_CINEMETA_BASE.to_string(),
            config: Arc::new(RwLock::new(AppConfig::default())),
            cache: Arc::new(RwLock::new(HashMap::new())),
            plugin_jobs: Arc::new(RwLock::new(Vec::new())),
            http: Client::new(),
            stream_http: Client::new(),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, build_app(state)).await;
        });

        let client = Client::new();
        let ico = client
            .get(format!("http://{addr}/favicon.ico"))
            .send()
            .await
            .unwrap();
        assert_eq!(ico.status(), StatusCode::OK);
        assert_eq!(ico.headers()[header::CONTENT_TYPE], "image/x-icon");
        let ico_bytes = ico.bytes().await.unwrap();
        assert!(ico_bytes.starts_with(&[0x00, 0x00, 0x01, 0x00]));

        for path in ["/favicon.svg", "/logo.svg"] {
            let svg = client
                .get(format!("http://{addr}{path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(svg.status(), StatusCode::OK);
            assert_eq!(
                svg.headers()[header::CONTENT_TYPE],
                "image/svg+xml; charset=utf-8"
            );
            assert!(svg.text().await.unwrap().contains("<svg"));
        }

        srv.abort();
    }
}
