//! HTTP transport shared by chain-specific and generic routes.
use app::shutdown::ShutdownHandle;
use axum::{
    body::Bytes,
    extract::{ConnectInfo, DefaultBodyLimit, Query, Request},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use sys::{errf, Rerr, Ret};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub enable: bool,
    pub debug_routes: bool,
    pub listen_ip: IpAddr,
    pub listen_port: u16,
    pub max_size: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            enable: false,
            debug_routes: false,
            listen_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            listen_port: 8082,
            max_size: 10 * 1024 * 1024,
        }
    }
}
pub use axum::body::Bytes as Body;
pub type Params = HashMap<String, String>;
pub enum Output {
    Html(String),
    Json(Value),
    Data {
        bytes: Vec<u8>,
        binary: bool,
        next: Option<u64>,
    },
}
impl IntoResponse for Output {
    fn into_response(self) -> Response {
        match self {
            Self::Html(page) => axum::response::Html(page).into_response(),
            Self::Json(mut v) => {
                if v.get("ret").is_none() {
                    v["ret"] = json!(0);
                }
                Json(v).into_response()
            }
            Self::Data {
                bytes,
                binary,
                next,
            } => {
                let mut r = (
                    [(
                        "content-type",
                        if binary {
                            "application/octet-stream"
                        } else {
                            "text/plain"
                        },
                    )],
                    bytes,
                )
                    .into_response();
                if let Some(h) = next {
                    r.headers_mut().insert("x-next-height", h.into());
                }
                r
            }
        }
    }
}
pub fn retry(message: impl ToString) -> Output {
    Output::Json(json!({"ret":2,"retry":true,"err":message.to_string()}))
}

fn failure(e: sys::Error, retry_if: fn(&sys::Error) -> bool) -> Response {
    let mut v = json!({"ret":1,"err":e.to_string()});
    if let Some(code) = e.class() {
        v["code"] = json!(code);
    }
    if retry_if(&e) {
        v["ret"] = json!(2);
        v["retry"] = json!(true);
    }
    Json(v).into_response()
}

fn error(msg: impl ToString) -> Response {
    Json(json!({"ret":1,"err":msg.to_string()})).into_response()
}

// A timed-out blocking call keeps its slot until the actual trial exits.
#[derive(Default)]
struct Sandbox(Mutex<Vec<IpAddr>>);
struct Permit {
    sandbox: Arc<Sandbox>,
    ip: IpAddr,
}
impl Sandbox {
    fn acquire(self: &Arc<Self>, ip: IpAddr) -> Option<Permit> {
        let mut active = self.0.lock().unwrap();
        if active.len() >= 8 || active.iter().filter(|&&a| a == ip).count() >= 2 {
            return None;
        }
        active.push(ip);
        Some(Permit {
            sandbox: self.clone(),
            ip,
        })
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        let mut active = self.sandbox.0.lock().unwrap();
        if let Some(i) = active.iter().position(|&a| a == self.ip) {
            active.swap_remove(i);
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Query,
    Sandbox,
    Submit,
}

pub struct Routes {
    retry_if: fn(&sys::Error) -> bool,
    submissions: Router,
    router: Router,
    polls: Router,
    sandbox: Arc<Sandbox>,
}
impl Default for Routes {
    fn default() -> Self {
        Self::new(|_| false)
    }
}
impl Routes {
    pub fn new(retry_if: fn(&sys::Error) -> bool) -> Self {
        Self {
            router: Router::new(),
            polls: Router::new(),
            submissions: Router::new(),
            sandbox: Arc::default(),
            retry_if,
        }
    }

    /// Once admitted, a submission can outlive the client. Report an unknown
    /// outcome on timeout so callers can query by hash before resubmitting.
    pub fn submit(
        &mut self,
        path: &'static str,
        post: bool,
        handler: impl Fn(Params, Bytes) -> Ret<Output> + Send + Sync + 'static,
    ) {
        self.route(path, post, Mode::Submit, move |p, b, _| handler(p, b))
    }

    pub fn register(
        &mut self,
        path: &'static str,
        write: bool,
        handler: impl Fn(Params, Bytes) -> Ret<Output> + Send + Sync + 'static,
    ) {
        self.route(path, write, Mode::Query, move |params, body, _| {
            handler(params, body)
        })
    }

    /// Long polls sleep asynchronously outside the ordinary request budget.
    /// Only the short state checks use a blocking thread. The final check
    /// receives true to let the route return its current state on timeout.
    /// The returned function counts active requests for this route.
    pub fn long_poll<F>(
        &mut self,
        path: &'static str,
        start: impl Fn(Params) -> Ret<(Duration, F)> + Send + Sync + 'static,
    ) -> impl Fn() -> usize + Send + Sync + 'static
    where
        F: FnMut(bool) -> Ret<Option<Output>> + Send + 'static,
    {
        const LIMIT: usize = 128;
        let retry_if = self.retry_if;
        let start = Arc::new(start);
        let slots = Arc::new(Semaphore::new(LIMIT));
        let counter = slots.clone();
        let dispatch =
            move |Query(params): Query<Params>,
                  axum::Extension(stop): axum::Extension<ShutdownHandle>| {
                let permit = slots.clone().try_acquire_owned();
                let start = start.clone();
                async move {
                    let Ok(_permit) = permit else {
                        return Json(
                            json!({"ret":2,"retry":true,"err":"too many waiting requests"}),
                        )
                        .into_response();
                    };
                    let (wait, mut poll) = match start(params) {
                        Ok(pair) => pair,
                        Err(e) => return failure(e, retry_if),
                    };
                    let deadline = Instant::now() + wait;
                    loop {
                        let Some(hold) = stop.try_hold() else {
                            return retry("server stopping").into_response();
                        };
                        let expired = Instant::now() >= deadline;
                        let task = tokio::task::spawn_blocking(move || {
                            let _hold = hold;
                            (poll(expired), poll)
                        });
                        match task.await {
                            Ok((Ok(Some(out)), _)) => return out.into_response(),
                            Ok((Ok(None), next)) if !expired => poll = next,
                            Ok((Ok(None), _)) => return error("request timeout"),
                            Ok((Err(e), _)) => return failure(e, retry_if),
                            Err(_) => return error("request task failed"),
                        }
                        let delay = deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_millis(250));
                        tokio::select! {
                            _ = stop.cancelled() => return retry("server stopping").into_response(),
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                }
            };
        self.polls = std::mem::take(&mut self.polls).route(path, get(dispatch));
        move || LIMIT - counter.available_permits()
    }

    pub fn sandbox_get(
        &mut self,
        path: &'static str,
        handler: impl Fn(Params, Bytes, Instant) -> Ret<Output> + Send + Sync + 'static,
    ) {
        self.route(path, false, Mode::Sandbox, handler)
    }

    pub fn sandbox_post(
        &mut self,
        path: &'static str,
        handler: impl Fn(Params, Bytes, Instant) -> Ret<Output> + Send + Sync + 'static,
    ) {
        self.route(path, true, Mode::Sandbox, handler)
    }

    fn route(
        &mut self,
        path: &'static str,
        write: bool,
        mode: Mode,
        handler: impl Fn(Params, Bytes, Instant) -> Ret<Output> + Send + Sync + 'static,
    ) {
        let limited = mode == Mode::Sandbox;
        let retry_if = self.retry_if;
        let sandbox = self.sandbox.clone();
        let handler = Arc::new(handler);
        let dispatch = move |Query(params): Query<Params>,
                             shutdown: axum::Extension<ShutdownHandle>,
                             slots: axum::Extension<Arc<Semaphore>>,
                             ConnectInfo(peer): ConnectInfo<SocketAddr>,
                             body: Bytes| {
            let sandbox = sandbox.clone();
            let f = handler.clone();
            async move {
                let busy = || {
                    if limited {
                        Json(json!({"ret":2,"retry":true,"err":"sandbox busy"})).into_response()
                    } else {
                        retry("server busy").into_response()
                    }
                };
                let Some(hold) = shutdown.try_hold() else {
                    return retry("server stopping").into_response();
                };
                let Ok(permit) = slots.0.try_acquire_owned() else {
                    return busy();
                };
                let guard = if limited {
                    let Some(g) = sandbox.acquire(peer.ip()) else {
                        return busy();
                    };
                    Some(g)
                } else {
                    None
                };
                let deadline = Instant::now() + Duration::from_secs(if limited { 5 } else { 30 });
                let task = tokio::task::spawn_blocking(move || {
                    let _guards = (hold, permit, guard);
                    f(params, body, deadline).map(IntoResponse::into_response)
                });
                let result = if limited {
                    match tokio::time::timeout_at(deadline.into(), task).await {
                        Ok(result) => result,
                        Err(_) => return error("sandbox_wall_clock_timeout"),
                    }
                } else {
                    task.await
                };
                match result {
                    Ok(Ok(r)) => r,
                    Ok(Err(e)) => failure(e, retry_if),
                    Err(_) => error("request task failed"),
                }
            }
        };
        let router = if mode == Mode::Submit {
            &mut self.submissions
        } else {
            &mut self.router
        };
        *router =
            std::mem::take(router).route(path, if write { post(dispatch) } else { get(dispatch) });
    }
    pub fn serve(
        self,
        config: Config,
        max_body: usize,
        stop: ShutdownHandle,
    ) -> Ret<impl std::future::Future<Output = Rerr> + Send + 'static> {
        let socket =
            std::net::TcpListener::bind(SocketAddr::new(config.listen_ip, config.listen_port))
                .map_err(|e| errf!("bind API: {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| errf!("API socket: {e}"))?;
        let listener =
            tokio::net::TcpListener::from_std(socket).map_err(|e| errf!("API listener: {e}"))?;
        let router = self
            .router
            .layer(middleware::from_fn(|req: Request, next: Next| async move {
                tokio::time::timeout(Duration::from_secs(30), next.run(req))
                    .await
                    .unwrap_or_else(|_| retry("request timeout").into_response())
            }))
            .merge(self.submissions.layer(middleware::from_fn(|req: Request, next: Next| async move {
                tokio::time::timeout(Duration::from_secs(30), next.run(req)).await.unwrap_or_else(|_| {
                    Json(json!({"ret":2,"status":"unknown","retry":false,"err":"submission timed out; check by hash"})).into_response()
                })
            })))
            .merge(self.polls)
            .layer(DefaultBodyLimit::max(max_body))
            .layer(axum::Extension(stop.clone()))
            .layer(axum::Extension(Arc::new(Semaphore::new(32))))
            .layer(middleware::from_fn(|req: Request, next: Next| async move {
                let mut r = next.run(req).await;
                r.headers_mut().insert("cache-control", axum::http::HeaderValue::from_static("no-store"));
                if r.status().is_success() {
                    r
                } else {
                    error(r.status())
                }
            }));
        Ok(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move { stop.cancelled().await })
            .await
            .map_err(|e| errf!("serve API: {e}"))
        })
    }
}
