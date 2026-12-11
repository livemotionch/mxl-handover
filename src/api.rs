//! The handover API under [`API`] and the control guard.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{Handover, NEVER};

/// Where the routes are (the catalog's default `handover.api`).
pub const API: &str = "/api/v1/handover";

/// How long a freeze holds without a release (the orchestrator went away).
const FREEZE_DEFAULT: Duration = Duration::from_secs(60);

/// An `at` must leave the engines this many grains to see it coming.
const MIN_LEAD: u64 = 2;

/// Something moves (a transition, a fade): no snapshot now. The text says
/// what, for the log.
#[derive(Debug)]
pub struct Busy(pub String);

/// What a function supplies to the handover.
pub trait Function: Send + Sync + 'static {
    /// Its version, for the status and the log.
    fn version(&self) -> String;

    /// The grain its engine is at.
    fn grain_index(&self) -> u64;

    /// Its grain rate (numerator, denominator).
    fn grain_rate(&self) -> (u32, u32);

    /// Something moves: a freeze waits until it ended (shown in the status).
    fn busy(&self) -> bool;

    /// The state the new version needs to write the same grains: taken
    /// atomically with the freeze. Take the lock that guards control, check
    /// that nothing moves (else `Err(Busy)`), call `freeze()` while still
    /// holding it, then build the snapshot.
    fn snapshot(&self, freeze: &dyn Fn()) -> Result<Value, Busy>;

    /// A standby takes over a snapshot; answers its warnings. It may take
    /// a while (reading files): it runs before the grain is picked.
    fn load(&self, snapshot: Value) -> impl Future<Output = Result<Vec<String>, String>> + Send;

    /// Register in NMOS now (the old version deregistered: the same ids).
    fn register(&self);
}

struct Ctx<F> {
    h: Arc<Handover>,
    f: Arc<F>,
}

impl<F> Clone for Ctx<F> {
    fn clone(&self) -> Self {
        Ctx {
            h: self.h.clone(),
            f: self.f.clone(),
        }
    }
}

/// The routes under [`API`], to merge into the function's router (any
/// state type).
pub fn router<F: Function, S: Clone + Send + Sync + 'static>(
    h: Arc<Handover>,
    f: Arc<F>,
) -> Router<S> {
    Router::new()
        .route(API, get(status::<F>))
        .route(&format!("{API}/freeze"), post(freeze::<F>))
        .route(&format!("{API}/load"), post(load::<F>))
        .route(&format!("{API}/release"), post(release::<F>))
        .route(&format!("{API}/activate"), post(activate::<F>))
        .route(&format!("{API}/register"), post(register::<F>))
        .route(&format!("{API}/abort"), post(abort::<F>))
        .with_state(Ctx { h, f })
}

/// Middleware refusing control (anything but GET, HEAD and OPTIONS outside
/// [`API`]) while this function is a standby, frozen or handed over: 503,
/// `Retry-After: 1`. `router.layer(axum::middleware::from_fn_with_state(h, guard))`.
pub async fn guard(State(h): State<Arc<Handover>>, req: Request, next: Next) -> Response {
    let read = matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    if !read && !req.uri().path().starts_with(API) {
        if let Some(why) = h.refuses_control() {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [("retry-after", "1")],
                Json(json!({ "error": why })),
            )
                .into_response();
        }
    }
    next.run(req).await
}

type Answer = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn refuse(code: &str, msg: impl Into<String>) -> (StatusCode, Json<Value>) {
    (
        StatusCode::CONFLICT,
        Json(json!({ "error": msg.into(), "code": code })),
    )
}

fn not(h: &Handover, code: &str) -> (StatusCode, Json<Value>) {
    refuse(code, format!("this function is {}", h.phase()))
}

fn status_json<F: Function>(c: &Ctx<F>) -> Value {
    let h = &c.h;
    let (n, d) = c.f.grain_rate();
    let at = |v: u64| if v == NEVER { Value::Null } else { json!(v) };
    json!({
        "phase": h.phase(),
        "version": c.f.version(),
        "index": c.f.grain_index(),
        "grain_rate": { "numerator": n, "denominator": d },
        "write_from": at(h.write_from.load(Ordering::SeqCst)),
        "write_until": at(h.write_until.load(Ordering::SeqCst)),
        "last_written": h.last_written(),
        "loaded": h.is_loaded(),
        "ready": h.is_ready(),
        "frozen": h.frozen(),
        "busy": c.f.busy(),
        "registered": h.is_registered(),
    })
}

async fn status<F: Function>(State(c): State<Ctx<F>>) -> Json<Value> {
    Json(status_json(&c))
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct FreezeBody {
    timeout_ms: Option<u64>,
}

/// Running function: refuse control from now on and answer the state.
async fn freeze<F: Function>(State(c): State<Ctx<F>>, body: Option<Json<FreezeBody>>) -> Answer {
    let h = &c.h;
    if h.is_standby() || h.is_releasing() {
        return Err(not(h, "not_active"));
    }
    let timeout = body
        .and_then(|b| b.0.timeout_ms)
        .map(Duration::from_millis)
        .unwrap_or(FREEZE_DEFAULT);
    let snapshot =
        c.f.snapshot(&|| h.set_frozen(Some(timeout)))
            .map_err(|Busy(what)| refuse("busy", format!("{what}; ask again when it ended")))?;
    let index = c.f.grain_index();
    tracing::info!(
        "handover: frozen for {} s at grain {index}",
        timeout.as_secs()
    );
    Ok(Json(json!({ "snapshot": snapshot, "index": index })))
}

/// Standby: take over the frozen function's state.
async fn load<F: Function>(State(c): State<Ctx<F>>, Json(snapshot): Json<Value>) -> Answer {
    let h = &c.h;
    if !h.is_standby() {
        return Err(not(h, "not_standby"));
    }
    let warnings = c.f.load(snapshot).await.map_err(|e| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "error": e, "code": "load_failed" })),
        )
    })?;
    h.set_ready(false);
    h.loaded.store(true, Ordering::SeqCst);
    tracing::info!("handover: state loaded ({} warning(s))", warnings.len());
    for w in &warnings {
        tracing::warn!("handover: {w}");
    }
    Ok(Json(json!({ "warnings": warnings })))
}

#[derive(Deserialize)]
struct AtBody {
    at: u64,
}

fn check_at<F: Function>(c: &Ctx<F>, at: u64) -> Result<(), (StatusCode, Json<Value>)> {
    let now = c.f.grain_index();
    if at < now + MIN_LEAD {
        return Err(refuse(
            "too_late",
            format!("grain {at} is too close: the engine is at {now}"),
        ));
    }
    Ok(())
}

/// Running, frozen function: write the grains below `at`, none from there.
async fn release<F: Function>(State(c): State<Ctx<F>>, Json(b): Json<AtBody>) -> Answer {
    let h = &c.h;
    if h.is_standby() || h.is_releasing() {
        return Err(not(h, "not_active"));
    }
    if !h.frozen() {
        return Err(refuse("not_frozen", "freeze first"));
    }
    check_at(&c, b.at)?;
    h.write_until.store(b.at, Ordering::SeqCst);
    tracing::info!(
        "handover: writing up to grain {} (engine at {})",
        b.at - 1,
        c.f.grain_index()
    );
    Ok(Json(status_json(&c)))
}

/// Standby with the state loaded: write from grain `at` on.
async fn activate<F: Function>(State(c): State<Ctx<F>>, Json(b): Json<AtBody>) -> Answer {
    let h = &c.h;
    if !h.is_standby() {
        return Err(not(h, "not_standby"));
    }
    if !h.is_loaded() {
        return Err(refuse("not_loaded", "load the state first"));
    }
    check_at(&c, b.at)?;
    h.write_from.store(b.at, Ordering::SeqCst);
    tracing::info!(
        "handover: writing from grain {} (engine at {})",
        b.at,
        c.f.grain_index()
    );
    Ok(Json(status_json(&c)))
}

/// Activated function: register in NMOS, once.
async fn register<F: Function>(State(c): State<Ctx<F>>) -> Answer {
    let h = &c.h;
    if h.is_standby() {
        return Err(refuse("not_active", "activate first"));
    }
    if !h.registered.swap(true, Ordering::SeqCst) {
        c.f.register();
        tracing::info!("handover: registering in NMOS");
    }
    Ok(Json(status_json(&c)))
}

/// Undo: a running function writes again and takes control; a standby that
/// has not written yet waits again (to be loaded again).
async fn abort<F: Function>(State(c): State<Ctx<F>>) -> Answer {
    let h = &c.h;
    if h.is_releasing() {
        h.write_until.store(NEVER, Ordering::SeqCst);
        tracing::warn!("handover aborted: writing again");
    } else if !h.is_standby() && h.last_written() < h.write_from.load(Ordering::SeqCst) {
        h.write_from.store(NEVER, Ordering::SeqCst);
        tracing::warn!("handover aborted: standby again");
    }
    h.set_frozen(None);
    if h.is_standby() {
        h.loaded.store(false, Ordering::SeqCst);
    }
    Ok(Json(status_json(&c)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::sync::Mutex;

    use axum::body::Body;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// A function whose state is a number; its engine at a settable grain.
    #[derive(Default)]
    struct Fake {
        value: Mutex<u64>,
        index: AtomicU64,
        busy: AtomicBool,
        registered: AtomicBool,
    }

    impl Function for Fake {
        fn version(&self) -> String {
            "1.0.0".into()
        }
        fn grain_index(&self) -> u64 {
            self.index.load(Ordering::SeqCst)
        }
        fn grain_rate(&self) -> (u32, u32) {
            (50, 1)
        }
        fn busy(&self) -> bool {
            self.busy.load(Ordering::SeqCst)
        }
        fn snapshot(&self, freeze: &dyn Fn()) -> Result<Value, Busy> {
            let v = self.value.lock().unwrap();
            if self.busy() {
                return Err(Busy("a fade runs".into()));
            }
            freeze();
            Ok(json!({ "value": *v }))
        }
        async fn load(&self, s: Value) -> Result<Vec<String>, String> {
            *self.value.lock().unwrap() = s["value"].as_u64().ok_or("no value")?;
            Ok(vec![])
        }
        fn register(&self) {
            self.registered.store(true, Ordering::SeqCst);
        }
    }

    struct Side {
        h: Arc<Handover>,
        f: Arc<Fake>,
        app: Router,
    }

    fn side(h: Handover, value: u64) -> Side {
        let (h, f) = (Arc::new(h), Arc::new(Fake::default()));
        *f.value.lock().unwrap() = value;
        f.index.store(1000, Ordering::SeqCst);
        let app = Router::new()
            .route("/api/v1/cut", post(|| async { "cut" }))
            .route("/api/v1/state", get(|| async { "state" }))
            .merge(router(h.clone(), f.clone()))
            .layer(axum::middleware::from_fn_with_state(h.clone(), guard));
        Side { h, f, app }
    }

    async fn call(s: &Side, method: &str, path: &str, body: Value) -> (u16, Value) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let r = s.app.clone().oneshot(req).await.unwrap();
        let status = r.status().as_u16();
        let bytes = r.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    #[tokio::test]
    async fn a_whole_handover_over_http() {
        let old = side(Handover::active(), 7);
        let new = side(Handover::standby(), 0);
        assert_eq!(
            call(&new, "POST", "/api/v1/cut", json!({})).await.0,
            503,
            "a standby refuses control"
        );
        assert_eq!(
            call(&new, "GET", "/api/v1/state", Value::Null).await.0,
            200,
            "but answers reads"
        );
        assert_eq!(call(&old, "POST", "/api/v1/cut", json!({})).await.0, 200);

        old.f.busy.store(true, Ordering::SeqCst);
        let (st, v) = call(&old, "POST", "/api/v1/handover/freeze", json!({})).await;
        assert_eq!((st, v["code"].as_str()), (409, Some("busy")));
        assert_eq!(
            call(&old, "POST", "/api/v1/cut", json!({})).await.0,
            200,
            "not frozen by a refused freeze"
        );
        old.f.busy.store(false, Ordering::SeqCst);

        let (st, v) = call(
            &old,
            "POST",
            "/api/v1/handover/freeze",
            json!({ "timeout_ms": 30000 }),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(
            call(&old, "POST", "/api/v1/cut", json!({})).await.0,
            503,
            "frozen"
        );
        let (st, _) = call(
            &new,
            "POST",
            "/api/v1/handover/activate",
            json!({ "at": 1100 }),
        )
        .await;
        assert_eq!(st, 409, "not loaded yet");
        assert_eq!(
            call(&new, "POST", "/api/v1/handover/load", v["snapshot"].clone())
                .await
                .0,
            200
        );
        assert_eq!(*new.f.value.lock().unwrap(), 7);
        let (_, s) = call(&new, "GET", API, Value::Null).await;
        assert_eq!(
            (s["loaded"].as_bool(), s["ready"].as_bool()),
            (Some(true), Some(false))
        );
        new.h.set_ready(true);
        assert_eq!(call(&new, "GET", API, Value::Null).await.1["ready"], true);

        assert_eq!(
            call(
                &old,
                "POST",
                "/api/v1/handover/release",
                json!({ "at": 1001 })
            )
            .await
            .1["code"],
            "too_late"
        );
        assert_eq!(
            call(
                &old,
                "POST",
                "/api/v1/handover/release",
                json!({ "at": 1050 })
            )
            .await
            .0,
            200
        );
        assert_eq!(
            call(
                &new,
                "POST",
                "/api/v1/handover/activate",
                json!({ "at": 1050 })
            )
            .await
            .0,
            200
        );
        for n in 1000..1100 {
            assert!(old.h.writes(n) ^ new.h.writes(n), "grain {n}");
        }
        assert_eq!(
            call(&new, "POST", "/api/v1/cut", json!({})).await.0,
            200,
            "the new one takes control"
        );
        assert!(!old.h.owns_state() && new.h.owns_state());

        assert!(!new.f.registered.load(Ordering::SeqCst));
        assert_eq!(
            call(&new, "POST", "/api/v1/handover/register", json!({}))
                .await
                .0,
            200
        );
        assert!(new.f.registered.load(Ordering::SeqCst) && new.h.is_registered());
    }

    #[tokio::test]
    async fn abort_puts_the_old_side_back() {
        let old = side(Handover::active(), 1);
        call(&old, "POST", "/api/v1/handover/freeze", json!({})).await;
        call(
            &old,
            "POST",
            "/api/v1/handover/release",
            json!({ "at": 1050 }),
        )
        .await;
        assert!(!old.h.writes(1060));
        let (st, v) = call(&old, "POST", "/api/v1/handover/abort", json!({})).await;
        assert_eq!((st, v["phase"].as_str()), (200, Some("active")));
        assert!(old.h.writes(1060) && old.h.owns_state());
        assert_eq!(
            call(&old, "POST", "/api/v1/cut", json!({})).await.0,
            200,
            "control again"
        );

        let new = side(Handover::standby(), 0);
        call(&new, "POST", "/api/v1/handover/load", json!({ "value": 1 })).await;
        call(
            &new,
            "POST",
            "/api/v1/handover/activate",
            json!({ "at": 1050 }),
        )
        .await;
        let (_, v) = call(&new, "POST", "/api/v1/handover/abort", json!({})).await;
        assert_eq!(
            (v["phase"].as_str(), v["loaded"].as_bool()),
            (Some("standby"), Some(false))
        );
        assert!(!new.h.writes(1060));
    }
}
