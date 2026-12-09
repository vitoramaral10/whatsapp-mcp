//! Tasks (SEP-2663, `io.modelcontextprotocol/tasks`) over rmcp's [`TaskManager`].
//!
//! A long `tools/call` becomes a task when the client declares the extension in that request,
//! and runs synchronously when it does not. rmcp keeps the state, makes the `taskId` (UUID v4,
//! opaque), stamps `createdAt`/`lastUpdatedAt`, applies the ttl and returns the whole result in
//! `tasks/get`; this module holds the choices: retention, poll interval, the cap on running
//! tasks, the cut on `tasks/cancel` and the panic that becomes a failure.
//!
//! Claude Code only calls `tasks/get`, `tasks/update` and `tasks/cancel` (no `tasks/result`,
//! `tasks/list` or `notifications/tasks`), wants the outcome in `tasks/get` and the result kept
//! for an hour or more.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use rmcp::model::{
    CallToolResponse, CallToolResult, CancelTaskParams, ContentBlock, CreateTaskResult, GetTaskParams, GetTaskResult,
    ProgressNotificationParam, ProgressToken, UpdateTaskParams,
};
#[allow(deprecated)]
use rmcp::model::{LoggingLevel, LoggingMessageNotificationParam};
use rmcp::service::RequestContext;
use rmcp::task_manager::{TaskContext, TaskExit, TaskManager, TaskOptions};
use rmcp::{ErrorData, Peer, RoleServer};

/// 1 h 30: a finished task's result stays for one more ttl (rmcp keeps the terminal state a ttl
/// past the end), above the hour Claude asks for. It is also the limit of a running task.
pub const TTL_MS: u64 = 5_400_000;

/// 10 s between polls: what Claude recommends for work over a minute.
pub const POLL_MS: u64 = 10_000;

/// Tasks running at once, by default.
pub const CAP: usize = 8;

/// A server's tasks. Clones share the state: keep one per process, since on 2026-07-28 each
/// request may reach a new handler and a `taskId` must hold across connections.
///
/// Over the cap, a call that would become a task is refused with `isError` (it does not run
/// synchronously: long work done synchronously would outlast the client's timeout).
#[derive(Clone)]
pub struct Tasks {
    manager: TaskManager,
    options: TaskOptions,
    cap: usize,
    running: Arc<AtomicUsize>,
}

impl Default for Tasks {
    fn default() -> Self {
        Tasks::new()
    }
}

/// Whether the client declared the tasks extension in this request. Without it, the server must
/// not answer with `resultType: "task"`.
pub fn client_accepts(context: &RequestContext<RoleServer>) -> bool {
    context.client_capabilities().is_some_and(|c| c.supports_tasks())
}

/// How the work tells how it is going: the task's status message, or `notifications/progress`
/// on a synchronous call that carries a `progressToken` (Claude Code resets its idle timer on
/// it). The spec sends no progress for a task.
#[derive(Clone)]
pub struct Progress {
    task: Option<TaskContext>,
    progress: Option<(Peer<RoleServer>, ProgressToken)>,
    /// The level the request asked for in `_meta` (MCP 2026-07-28 request-scoped logging); a task
    /// has no request stream to log on, so it never logs.
    #[allow(deprecated)]
    log: Option<(Peer<RoleServer>, LoggingLevel)>,
}

/// The `io.modelcontextprotocol/logLevel` a request carries: Ok(None) without one, Err when it is
/// not a level the spec knows (the server should refuse it with -32602).
#[allow(deprecated)]
pub fn log_level(context: &RequestContext<RoleServer>) -> Result<Option<LoggingLevel>, ErrorData> {
    if context.meta.get(LOG_LEVEL).is_none() {
        return Ok(None);
    }
    context.meta.log_level().map(Some).ok_or_else(|| ErrorData::invalid_params(format!("{LOG_LEVEL} is not a known log level"), None))
}

const LOG_LEVEL: &str = "io.modelcontextprotocol/logLevel";

/// Syslog severity, lowest first: LoggingLevel has no order of its own.
#[allow(deprecated)]
fn rank(level: LoggingLevel) -> u8 {
    use LoggingLevel::*;
    match level {
        Debug => 0,
        Info => 1,
        Notice => 2,
        Warning => 3,
        Error => 4,
        Critical => 5,
        Alert => 6,
        Emergency => 7,
    }
}

impl Progress {
    /// Sends `notifications/message` on the request's own stream when the request asked for this
    /// level or a lower one; otherwise nothing.
    #[allow(deprecated)]
    pub async fn log(&self, level: LoggingLevel, message: &str) {
        if let Some((peer, min)) = &self.log
            && rank(level) >= rank(*min)
        {
            let p = LoggingMessageNotificationParam::new(level, message.into()).with_logger("whatsapp-mcp");
            let _ = peer.notify_logging_message(p).await;
        }
    }

    /// Reports that `done` of `total` is done, with a short sentence.
    pub async fn report(&self, done: f64, total: Option<f64>, message: &str) {
        if let Some(t) = &self.task {
            t.set_status_message(message);
        } else if let Some((peer, token)) = &self.progress {
            let mut p = ProgressNotificationParam::new(token.clone(), done);
            p.total = total;
            p.message = Some(message.to_string());
            let _ = peer.notify_progress(p).await;
        }
    }
}

struct Slot(Arc<AtomicUsize>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Tasks {
    /// ttl [`TTL_MS`], a poll every [`POLL_MS`] and a cap of [`CAP`] tasks.
    pub fn new() -> Self {
        Tasks {
            manager: TaskManager::new(),
            options: TaskOptions::new().with_ttl_ms(TTL_MS).with_poll_interval_ms(POLL_MS),
            cap: CAP,
            running: Arc::default(),
        }
    }

    #[cfg(test)]
    fn with_cap(mut self, cap: usize) -> Self {
        self.cap = cap;
        self
    }

    fn reserve(&self) -> Option<Slot> {
        self.running.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| (n < self.cap).then_some(n + 1)).ok()?;
        Some(Slot(Arc::clone(&self.running)))
    }

    /// Runs `work` as a task when the client accepts one, or waits for it and returns the result
    /// directly. `tasks/cancel` drops the future (the work stops at its next `.await`) and the
    /// task is `cancelled`; a panic in the work leaves it `failed`.
    ///
    /// Settle the MRTR confirmation first: the task is created only after it.
    pub async fn maybe_task<F, Fut>(&self, context: &RequestContext<RoleServer>, work: F) -> CallToolResponse
    where
        F: FnOnce(Progress) -> Fut,
        Fut: Future<Output = CallToolResult> + Send + 'static,
    {
        if !client_accepts(context) {
            let progress = context.meta.get_progress_token().map(|t| (context.peer.clone(), t));
            let log = log_level(context).ok().flatten().map(|l| (context.peer.clone(), l));
            return work(Progress { task: None, progress, log }).await.into();
        }
        let Some(slot) = self.reserve() else {
            let msg = format!(
                "{} tasks are already running, this server's limit. Wait for one to finish (tasks/get) or cancel one (tasks/cancel).",
                self.cap
            );
            return CallToolResult::error(vec![ContentBlock::text(msg)]).into();
        };
        let task = self.manager.spawn(self.options.clone(), |ctx| {
            let future = work(Progress { task: Some(ctx.clone()), progress: None, log: None });
            Box::pin(async move {
                let _slot = slot;
                tokio::select! {
                    r = AssertUnwindSafe(future).catch_unwind() => r.map_err(|p| {
                        let why = p.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| p.downcast_ref::<String>().cloned());
                        TaskExit::Error(ErrorData::internal_error(format!("the task stopped on an internal error: {}", why.unwrap_or_default()), None))
                    }),
                    () = ctx.cancelled() => Err(TaskExit::Cancelled),
                }
            })
        });
        CallToolResponse::Task(CreateTaskResult::new(task))
    }

    /// `tasks/get`: the current state, with the result once finished; -32602 for an unknown id.
    pub fn get(&self, p: GetTaskParams) -> Result<GetTaskResult, ErrorData> {
        self.manager.get_task(&p.task_id).map(GetTaskResult::new)
    }

    /// `tasks/update`: delivers `inputResponses`; unknown keys are ignored.
    pub fn update(&self, p: UpdateTaskParams) -> Result<(), ErrorData> {
        self.manager.update_task(&p.task_id, p.input_responses)
    }

    /// `tasks/cancel`: a cooperative request, acknowledged empty.
    pub fn cancel(&self, p: CancelTaskParams) -> Result<(), ErrorData> {
        self.manager.cancel_task(&p.task_id)
    }
}

/// A minimal server over HTTP with a real rmcp client on the other end, as the gateway speaks.
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rmcp::handler::server::{router::tool::ToolRouter, wrapper::Parameters};
    use rmcp::model::*;
    use rmcp::service::{ClientLifecycleMode, ClientServiceExt, RunningService};
    use rmcp::transport::StreamableHttpClientTransport;
    use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager};
    use rmcp::{RoleClient, ServerHandler, tool, tool_handler, tool_router};
    use serde_json::{Value, json};

    use super::*;

    #[derive(serde::Deserialize, schemars::JsonSchema)]
    struct Wait {
        /// milliseconds
        ms: u64,
        /// panics instead of answering
        #[serde(default)]
        panic: bool,
    }

    #[derive(Clone)]
    struct Example {
        tasks: Tasks,
        tool_router: ToolRouter<Example>,
    }

    #[tool_router]
    impl Example {
        #[tool(description = "Waits, then answers.")]
        async fn wait(&self, Parameters(w): Parameters<Wait>, context: RequestContext<RoleServer>) -> CallToolResponse {
            self.tasks
                .maybe_task(&context, move |progress| async move {
                    progress.report(0.0, None, "waiting").await;
                    tokio::time::sleep(Duration::from_millis(w.ms)).await;
                    assert!(!w.panic, "panic asked for");
                    CallToolResult::success(vec![ContentBlock::text(format!("waited {}", w.ms))])
                })
                .await
        }
    }

    #[tool_handler(router = self.tool_router)]
    impl ServerHandler for Example {
        fn get_info(&self) -> ServerConfig {
            ServerConfig::new(ServerCapabilities::builder().enable_tools().enable_tasks().build())
        }

        async fn get_task(&self, p: GetTaskParams, _c: RequestContext<RoleServer>) -> Result<GetTaskResult, ErrorData> {
            self.tasks.get(p)
        }

        async fn cancel_task(&self, p: CancelTaskParams, _c: RequestContext<RoleServer>) -> Result<(), ErrorData> {
            self.tasks.cancel(p)
        }
    }

    /// A client that declares the tasks extension, or none.
    #[derive(Clone)]
    struct Client(bool);

    impl rmcp::ClientHandler for Client {
        fn get_info(&self) -> ClientConfig {
            let caps = if self.0 { json!({"extensions": {"io.modelcontextprotocol/tasks": {}}}) } else { json!({}) };
            ClientConfig::new(serde_json::from_value(caps).unwrap(), Implementation::new("test", "1"))
        }
    }

    async fn serve(tasks: Tasks) -> String {
        let example = Example { tasks, tool_router: Example::tool_router() };
        let service = StreamableHttpService::new(
            move || Ok(example.clone()),
            LocalSessionManager::default().into(),
            StreamableHttpServerConfig::default().disable_allowed_hosts(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, axum::Router::new().nest_service("/mcp", service)).into_future());
        url
    }

    async fn connect(url: &str, tasks: bool) -> RunningService<RoleClient, Client> {
        let lifecycle = ClientLifecycleMode::Discover { preferred_versions: vec![ProtocolVersion::V_2026_07_28] };
        Client(tasks).serve_with_lifecycle(StreamableHttpClientTransport::from_uri(url.to_string()), lifecycle).await.unwrap()
    }

    fn call(ms: u64, panic: bool) -> CallToolRequestParams {
        CallToolRequestParams::new("wait").with_arguments(json!({"ms": ms, "panic": panic}).as_object().unwrap().clone())
    }

    async fn until_done(c: &RunningService<RoleClient, impl rmcp::ClientHandler>, id: &str) -> Value {
        for _ in 0..200 {
            let g = serde_json::to_value(c.get_task(GetTaskParams::new(id)).await.unwrap()).unwrap();
            if !matches!(g["status"].as_str(), Some("working" | "input_required")) {
                return g;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("task {id} did not finish");
    }

    #[tokio::test]
    async fn a_task_only_for_a_client_that_accepts_one() {
        let url = serve(Tasks::new()).await;
        // Without the extension: synchronous.
        let plain = connect(&url, false).await;
        let CallToolResponse::Complete(r) = plain.call_tool_once(call(10, false)).await.unwrap() else { panic!("expected a result") };
        assert_eq!(r.content[0].as_text().unwrap().text, "waited 10");

        // With it: a task, polled until done, and the result comes in tasks/get.
        let c = connect(&url, true).await;
        let CallToolResponse::Task(t) = c.call_tool_once(call(50, false)).await.unwrap() else { panic!("expected a task") };
        let t = serde_json::to_value(&t).unwrap();
        assert_eq!((t["ttlMs"].as_u64(), t["pollIntervalMs"].as_u64()), (Some(TTL_MS), Some(POLL_MS)), "{t}");
        assert!(t["createdAt"].is_string() && t["lastUpdatedAt"].is_string(), "{t}");
        let done = until_done(&c, t["taskId"].as_str().unwrap()).await;
        assert_eq!(done["status"], "completed", "{done}");
        assert_eq!(done["result"]["content"][0]["text"], "waited 50", "{done}");

        // Cancelled midway: the task is cancelled without waiting for the work.
        let CallToolResponse::Task(long) = c.call_tool_once(call(60_000, false)).await.unwrap() else { panic!("expected a task") };
        c.cancel_task(CancelTaskParams::new(&long.task.task_id)).await.unwrap();
        assert_eq!(until_done(&c, &long.task.task_id).await["status"], "cancelled");

        let e = c.get_task(GetTaskParams::new("no-such-task")).await.unwrap_err().to_string();
        assert!(e.contains("-32602") || e.contains("unknown task"), "{e}");
    }

    #[tokio::test]
    async fn a_panic_fails_the_task_and_the_cap_refuses_more() {
        let url = serve(Tasks::new().with_cap(1)).await;
        let c = connect(&url, true).await;
        // A panic is failed, and the slot comes back.
        let CallToolResponse::Task(t) = c.call_tool_once(call(1, true)).await.unwrap() else { panic!("expected a task") };
        let done = until_done(&c, &t.task.task_id).await;
        assert_eq!(done["status"], "failed", "{done}");
        assert!(done["error"]["message"].as_str().is_some_and(|m| m.contains("panic asked for")), "{done}");
        // With one running, a second is refused with isError.
        let CallToolResponse::Task(long) = c.call_tool_once(call(60_000, false)).await.unwrap() else { panic!("expected a task") };
        let CallToolResponse::Complete(r) = c.call_tool_once(call(1, false)).await.unwrap() else { panic!("over the cap is no task") };
        assert_eq!(r.is_error, Some(true));
        assert!(r.content[0].as_text().unwrap().text.contains("limit"));
        c.cancel_task(CancelTaskParams::new(&long.task.task_id)).await.unwrap();
        until_done(&c, &long.task.task_id).await;
        assert!(matches!(c.call_tool_once(call(1, false)).await.unwrap(), CallToolResponse::Task(_)), "the slot came back");
    }
}
