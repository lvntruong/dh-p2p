use std::{
    collections::HashSet,
    env, fs,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use argon2::{
    password_hash::{rand_core::OsRng, SaltString},
    Argon2, PasswordHash, PasswordHasher, PasswordVerifier,
};
use axum::{
    body::Body,
    extract::{Path, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use db::{Channel, Db, Device};
use tunnel::{Status, Tunnels};

mod db;
mod live;
mod rtsp;
mod tunnel;

const PASSWORD_HASH: &str = "password_hash";
const COOKIE: &str = "session";
const MIN_PASSWORD: usize = 8;
const FAILED_LOGIN_DELAY: Duration = Duration::from_secs(1);

struct App {
    db: Arc<Db>,
    tunnels: Tunnels,
    sessions: Mutex<HashSet<String>>,
    /// Held while checking a password, so guesses cannot be made in parallel
    login: tokio::sync::Mutex<()>,
}

type AppState = State<Arc<App>>;

/// An error for the user (4xx), or an internal one that is only logged.
struct Error(StatusCode, String);

impl<E: Into<Box<dyn std::error::Error + Send + Sync>>> From<E> for Error {
    fn from(e: E) -> Error {
        Error(StatusCode::INTERNAL_SERVER_ERROR, e.into().to_string())
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let Error(status, mut message) = self;
        if status.is_server_error() {
            println!("Error: {message}");
            message = "internal".to_string();
        }
        (status, Json(json!({ "error": message }))).into_response()
    }
}

fn bad_request(code: &str) -> Error {
    Error(StatusCode::BAD_REQUEST, code.to_string())
}

fn not_found() -> Error {
    Error(StatusCode::NOT_FOUND, "not_found".to_string())
}

impl App {
    fn sessions(&self) -> MutexGuard<'_, HashSet<String>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn token<'a>(&self, headers: &'a HeaderMap) -> Option<&'a str> {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(';'))
            .filter_map(|c| c.trim().split_once('='))
            .find(|(key, value)| *key == COOKIE && self.sessions().contains(*value))
            .map(|(_, value)| value)
    }

    fn log_in(&self) -> Response {
        let token: String = rand::random::<[u8; 32]>()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        // Strict also keeps other sites from opening the video WebSocket
        let cookie =
            format!("{COOKIE}={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age=2592000");
        self.sessions().insert(token);
        ([(header::SET_COOKIE, cookie)], Json(json!({}))).into_response()
    }
}

async fn require_login(State(app): AppState, request: Request, next: Next) -> Response {
    if app.token(request.headers()).is_none() {
        return Error(StatusCode::UNAUTHORIZED, "login_required".into()).into_response();
    }
    next.run(request).await
}

async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    for (key, value) in [
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; connect-src 'self' ws: wss:; media-src 'self' blob: data:; \
             img-src 'self' data:; frame-ancestors 'none'",
        ),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CACHE_CONTROL, "no-cache"),
    ] {
        headers.insert(key, HeaderValue::from_static(value));
    }
    response
}

#[derive(Deserialize)]
struct Password {
    password: String,
}

async fn state(State(app): AppState, headers: HeaderMap) -> Result<Response, Error> {
    Ok(Json(json!({
        "setup": app.db.setting(PASSWORD_HASH)?.is_none(),
        "logged_in": app.token(&headers).is_some(),
    }))
    .into_response())
}

/// The first visitor chooses the password.
async fn setup(State(app): AppState, Json(form): Json<Password>) -> Result<Response, Error> {
    if form.password.chars().count() < MIN_PASSWORD {
        return Err(bad_request("password_too_short"));
    }
    let hash = tokio::task::spawn_blocking(move || {
        Argon2::default()
            .hash_password(form.password.as_bytes(), &SaltString::generate(&mut OsRng))
            .map(|hash| hash.to_string())
            .map_err(|e| e.to_string())
    })
    .await??;

    if !app.db.init_setting(PASSWORD_HASH, &hash)? {
        return Err(Error(StatusCode::CONFLICT, "already_set_up".into()));
    }
    Ok(app.log_in())
}

async fn login(State(app): AppState, Json(form): Json<Password>) -> Result<Response, Error> {
    let _guard = app.login.lock().await;
    let hash = app
        .db
        .setting(PASSWORD_HASH)?
        .ok_or_else(|| bad_request("not_set_up"))?;

    let valid = tokio::task::spawn_blocking(move || {
        PasswordHash::new(&hash).is_ok_and(|hash| {
            Argon2::default()
                .verify_password(form.password.as_bytes(), &hash)
                .is_ok()
        })
    })
    .await?;

    if !valid {
        tokio::time::sleep(FAILED_LOGIN_DELAY).await;
        return Err(Error(StatusCode::UNAUTHORIZED, "wrong_password".into()));
    }
    Ok(app.log_in())
}

async fn logout(State(app): AppState, headers: HeaderMap) -> Json<serde_json::Value> {
    if let Some(token) = app.token(&headers) {
        app.sessions().remove(token);
    }
    Json(json!({}))
}

#[derive(Serialize)]
struct DeviceView {
    id: i64,
    name: String,
    serial: String,
    username: String,
    relay: bool,
    status: Status,
    channels: Vec<Channel>,
}

async fn devices(State(app): AppState) -> Result<Json<Vec<DeviceView>>, Error> {
    let mut channels = app.db.channels()?;
    let devices = app.db.devices()?.into_iter().map(|device| DeviceView {
        id: device.id,
        status: app.tunnels.status(device.id),
        channels: channels
            .extract_if(.., |c| c.device_id == device.id)
            .collect(),
        name: device.name,
        serial: device.serial,
        username: device.username,
        relay: device.relay,
    });
    Ok(Json(devices.collect()))
}

#[derive(Deserialize)]
struct DeviceForm {
    name: String,
    serial: String,
    username: String,
    /// May be left empty to keep the current one
    password: String,
    relay: bool,
}

async fn save_device(
    app: &App,
    current: Option<Device>,
    form: DeviceForm,
) -> Result<Json<serde_json::Value>, Error> {
    let serial = form.serial.trim().to_uppercase();
    let username = form.username.trim().to_string();
    let mut name = form.name.trim().to_string();

    // the serial ends up on a command line, and in the path of a request
    if !(8..=32).contains(&serial.len()) || !serial.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(bad_request("invalid_serial"));
    }
    if username.is_empty() || username.contains(['"', '\r', '\n']) {
        return Err(bad_request("invalid_username"));
    }
    if name.is_empty() {
        name.clone_from(&serial);
    }

    let (id, password) = match current {
        Some(current) if form.password.is_empty() => (current.id, current.password),
        Some(current) => (current.id, form.password),
        None => (0, form.password),
    };
    if password.is_empty() {
        return Err(bad_request("password_required"));
    }
    if app
        .db
        .devices()?
        .iter()
        .any(|d| d.serial == serial && d.id != id)
    {
        return Err(Error(StatusCode::CONFLICT, "duplicate_serial".into()));
    }

    let mut device = Device {
        id,
        name,
        serial,
        username,
        password,
        relay: form.relay,
    };
    device.id = app.db.save_device(&device)?;
    app.tunnels.start(&device)?;
    app.tunnels.scan(&device);

    Ok(Json(json!({ "id": device.id })))
}

async fn add_device(
    State(app): AppState,
    Json(form): Json<DeviceForm>,
) -> Result<Json<serde_json::Value>, Error> {
    save_device(&app, None, form).await
}

async fn update_device(
    State(app): AppState,
    Path(id): Path<i64>,
    Json(form): Json<DeviceForm>,
) -> Result<Json<serde_json::Value>, Error> {
    let current = app.db.device(id)?.ok_or_else(not_found)?;
    save_device(&app, Some(current), form).await
}

async fn delete_device(State(app): AppState, Path(id): Path<i64>) -> Result<StatusCode, Error> {
    app.tunnels.stop(id);
    app.db.delete_device(id)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn scan_device(State(app): AppState, Path(id): Path<i64>) -> Result<StatusCode, Error> {
    let device = app.db.device(id)?.ok_or_else(not_found)?;
    app.tunnels.scan(&device);
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct NewChannel {
    number: u16,
}

async fn add_channel(
    State(app): AppState,
    Path(id): Path<i64>,
    Json(form): Json<NewChannel>,
) -> Result<StatusCode, Error> {
    app.db.device(id)?.ok_or_else(not_found)?;
    if !(1..=256).contains(&form.number) {
        return Err(bad_request("invalid_channel"));
    }
    app.db
        .add_channel(id, form.number, &format!("Kênh {}", form.number), "")?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct ChannelName {
    name: String,
}

async fn rename_channel(
    State(app): AppState,
    Path(id): Path<i64>,
    Json(form): Json<ChannelName>,
) -> Result<StatusCode, Error> {
    let name = form.name.trim();
    if name.is_empty() || name.chars().count() > 60 {
        return Err(bad_request("invalid_name"));
    }
    app.db.rename_channel(id, name)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_channel(State(app): AppState, Path(id): Path<i64>) -> Result<StatusCode, Error> {
    app.db.delete_channel(id)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct LiveOptions {
    #[serde(default)]
    main: bool,
    #[serde(default)]
    h264: bool,
    /// Set both to watch a recording
    start: Option<String>,
    end: Option<String>,
}

async fn live(
    State(app): AppState,
    Path(id): Path<i64>,
    Query(options): Query<LiveOptions>,
    request: Request<Body>,
) -> Result<Response, Error> {
    let recording = match (&options.start, &options.end) {
        (Some(start), Some(end)) => Some(
            rtsp::device_time(start)
                .zip(rtsp::device_time(end))
                .filter(|(start, end)| start < end)
                .ok_or_else(|| bad_request("invalid_time"))?,
        ),
        _ => None,
    };
    let channels = app.db.channels()?;
    let channel = channels.iter().find(|c| c.id == id).ok_or_else(not_found)?;
    let device = app.db.device(channel.device_id)?.ok_or_else(not_found)?;
    let port = app
        .tunnels
        .port(device.id)
        .ok_or_else(|| Error(StatusCode::CONFLICT, "device_offline".into()))?;

    let stream = live::Stream {
        device: &device,
        channel,
        port,
        main: options.main,
        transcode: options.h264,
        recording,
    };
    Ok(stream.proxy(request).await?)
}

fn asset(content_type: &'static str, body: &'static str) -> axum::routing::MethodRouter<Arc<App>> {
    get(move || async move { ([(header::CONTENT_TYPE, content_type)], body) })
}

fn router(app: Arc<App>) -> Router {
    const HTML: &str = "text/html; charset=utf-8";
    const CSS: &str = "text/css; charset=utf-8";
    const JS: &str = "text/javascript; charset=utf-8";
    const SVG: &str = "image/svg+xml";

    Router::new()
        .route("/api/devices", get(devices).post(add_device))
        .route("/api/devices/{id}", put(update_device).delete(delete_device))
        .route("/api/devices/{id}/scan", post(scan_device))
        .route("/api/devices/{id}/channels", post(add_channel))
        .route("/api/channels/{id}", put(rename_channel).delete(delete_channel))
        .route("/live/{id}", get(live))
        .route_layer(middleware::from_fn_with_state(app.clone(), require_login))
        .route("/api/state", get(state))
        .route("/api/setup", post(setup))
        .route("/api/login", post(login))
        .route("/api/logout", post(logout))
        .route("/", asset(HTML, include_str!("../static/index.html")))
        .route("/style.css", asset(CSS, include_str!("../static/style.css")))
        .route("/app.js", asset(JS, include_str!("../static/app.js")))
        .route("/icon.svg", asset(SVG, include_str!("../static/icon.svg")))
        .route(
            "/video-rtc.js",
            asset(JS, include_str!("../static/video-rtc.js")),
        )
        .layer(middleware::from_fn(security_headers))
        .with_state(app)
}

fn variable(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let data = PathBuf::from(variable("DATA_DIR", "data"));
    let secret = PathBuf::from(variable("SECRET_DIR", "secret"));
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&secret)?;

    let key = db::load_key(&secret.join("key"))?;
    let connection = rusqlite::Connection::open(data.join("cameras.db"))?;
    let db = Arc::new(Db::open(connection, &key)?);

    let app = Arc::new(App {
        tunnels: Tunnels::new(variable("DH_P2P", "dh-p2p"), db.clone()),
        db,
        sessions: Mutex::default(),
        login: tokio::sync::Mutex::default(),
    });
    for device in app.db.devices()? {
        app.tunnels.start(&device)?;
    }
    tokio::spawn(live::keep_running(variable("GO2RTC", "go2rtc")));

    let listener = tokio::net::TcpListener::bind(variable("LISTEN", "127.0.0.1:8080")).await?;
    println!("Listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router(app)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn app() -> Router {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        let db = Arc::new(Db::open(connection, &[1; 32]).unwrap());
        router(Arc::new(App {
            tunnels: Tunnels::new("/no/such/program".into(), db.clone()),
            db,
            sessions: Mutex::default(),
            login: tokio::sync::Mutex::default(),
        }))
    }

    async fn call(
        app: &Router,
        method: &str,
        path: &str,
        cookie: &str,
        body: serde_json::Value,
    ) -> (StatusCode, HeaderMap, String) {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("Cookie", cookie)
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        let body = String::from_utf8_lossy(&body).to_string();
        (parts.status, parts.headers, body)
    }

    async fn set_up(app: &Router) -> String {
        let password = json!({ "password": "correct horse" });
        let (status, headers, _) = call(app, "POST", "/api/setup", "", password).await;
        assert_eq!(status, 200);
        let cookie = headers["set-cookie"].to_str().unwrap();
        cookie.split(';').next().unwrap().to_string()
    }

    fn device(serial: &str) -> serde_json::Value {
        json!({ "name": "Home", "serial": serial, "username": "admin",
                "password": "hunter22", "relay": true })
    }

    #[tokio::test]
    async fn everything_requires_a_login() {
        let app = app();
        for (method, path) in [
            ("GET", "/api/devices"),
            ("POST", "/api/devices"),
            ("DELETE", "/api/devices/1"),
            ("POST", "/api/devices/1/scan"),
            ("PUT", "/api/channels/1"),
            ("GET", "/live/1"),
        ] {
            let (status, ..) = call(&app, method, path, "session=guess", json!({})).await;
            assert_eq!(status, 401, "{method} {path}");
        }
    }

    #[tokio::test]
    async fn password_can_only_be_chosen_once() {
        let app = app();
        set_up(&app).await;
        let other = json!({ "password": "something else" });
        let (status, ..) = call(&app, "POST", "/api/setup", "", other.clone()).await;
        assert_eq!(status, 409);
        let (status, ..) = call(&app, "POST", "/api/login", "", other).await;
        assert_eq!(status, 401);
        let right = json!({ "password": "correct horse" });
        let (status, ..) = call(&app, "POST", "/api/login", "", right).await;
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn logging_out_ends_the_session() {
        let app = app();
        let cookie = set_up(&app).await;
        call(&app, "POST", "/api/logout", &cookie, json!({})).await;
        let (status, ..) = call(&app, "GET", "/api/devices", &cookie, json!({})).await;
        assert_eq!(status, 401);
    }

    #[tokio::test]
    async fn device_password_is_never_returned() {
        let app = app();
        let cookie = set_up(&app).await;
        let (status, ..) = call(
            &app,
            "POST",
            "/api/devices",
            &cookie,
            device("abc123def456789"),
        )
        .await;
        assert_eq!(status, 200);
        let (_, _, body) = call(&app, "GET", "/api/devices", &cookie, json!({})).await;
        assert!(body.contains("ABC123DEF456789"));
        assert!(!body.contains("hunter22"));
    }

    #[tokio::test]
    async fn bad_recording_times_are_rejected() {
        let app = app();
        let cookie = set_up(&app).await;
        let day = "2026-12-30T";
        for (start, end, expected) in [
            ("10:00:00", "11:00:00", 404), // valid, but there is no such channel
            ("11:00:00", "10:00:00", 400),
            ("10:00:00", "11:00:0x", 400),
        ] {
            let path = format!("/live/1?start={day}{start}&end={day}{end}");
            let (status, ..) = call(&app, "GET", &path, &cookie, json!({})).await;
            assert_eq!(status, expected, "{path}");
        }
    }

    #[tokio::test]
    async fn bad_devices_are_rejected() {
        let app = app();
        let cookie = set_up(&app).await;
        for serial in ["", "--help--", "ABC/../DEF", "SHORT"] {
            let (status, ..) =
                call(&app, "POST", "/api/devices", &cookie, device(serial)).await;
            assert_eq!(status, 400, "{serial}");
        }
        call(&app, "POST", "/api/devices", &cookie, device("SERIAL123")).await;
        let (status, ..) =
            call(&app, "POST", "/api/devices", &cookie, device("SERIAL123")).await;
        assert_eq!(status, 409);
    }
}
