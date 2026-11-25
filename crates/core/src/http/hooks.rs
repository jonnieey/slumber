//! Request hook execution

use crate::{
    collection::{Hook, RecipeHooks},
    database::CollectionDatabase,
    http::{Exchange, RequestError, RequestId, RequestRecord, RequestTicket},
};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::{
    io,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Maximum bytes captured per output stream before truncation
const MAX_OUTPUT_BYTES: usize = 64 * 1024;
/// Maximum request body bytes to inline in hook stdin payload
const MAX_INLINE_BODY_BYTES: usize = 16 * 1024;

/// Hook execution phase
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HookPhase {
    BeforeSend,
    AfterResponse,
    AfterComplete,
}

impl HookPhase {
    pub fn label(self) -> &'static str {
        match self {
            Self::BeforeSend => "BEFORE_SEND",
            Self::AfterResponse => "AFTER_RESPONSE",
            Self::AfterComplete => "AFTER_COMPLETE",
        }
    }
}

/// Outcome reported to `after_complete` hooks.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HookOutcome {
    /// Request completed with an HTTP response.
    Success { status: u16 },
    /// Request failed during transport/send/receive.
    RequestError { error: String },
    /// Request was cancelled by the user.
    Cancelled,
    /// A before_send hook blocked the request.
    BeforeSendFailed { error: String },
    /// An after_response hook failed or was cancelled.
    AfterResponseFailed { error: String },
}

/// Lifecycle status of a hook execution
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HookStatus {
    Running,
    Success,
    /// Hook exited non-zero or failed to start/run
    Failed {
        exit_code: Option<i32>,
        error: Option<String>,
    },
    Cancelled,
}

impl HookStatus {
    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running)
    }

    pub fn is_failure(&self) -> bool {
        matches!(self, Self::Failed { .. })
    }
}

/// Result/output of a single hook execution
#[derive(Clone, Debug)]
#[cfg_attr(any(test, feature = "test"), derive(PartialEq))]
pub struct HookExecution {
    pub phase: HookPhase,
    pub command: Vec<String>,
    pub continue_on_error: bool,
    pub status: HookStatus,
    pub start_time: DateTime<Utc>,
    pub end_time: Option<DateTime<Utc>>,
    pub stdout: Bytes,
    pub stderr: Bytes,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

impl HookExecution {
    pub fn running(phase: HookPhase, hook: &Hook) -> Self {
        Self {
            phase,
            command: hook.command.clone(),
            continue_on_error: hook.continue_on_error,
            status: HookStatus::Running,
            start_time: Utc::now(),
            end_time: None,
            stdout: Bytes::new(),
            stderr: Bytes::new(),
            stdout_truncated: false,
            stderr_truncated: false,
        }
    }

    pub fn duration(&self) -> Duration {
        let end = self.end_time.unwrap_or_else(Utc::now);
        (end - self.start_time).to_std().unwrap_or(Duration::ZERO)
    }

    fn finish(
        &mut self,
        status: HookStatus,
        stdout: CapturedOutput,
        stderr: CapturedOutput,
    ) {
        self.status = status;
        self.end_time = Some(Utc::now());
        self.stdout = stdout.bytes;
        self.stderr = stderr.bytes;
        self.stdout_truncated = stdout.truncated;
        self.stderr_truncated = stderr.truncated;
    }
}

/// All hook executions for a request, grouped by phase in execution order.
#[derive(Clone, Debug, Default)]
#[cfg_attr(any(test, feature = "test"), derive(PartialEq))]
pub struct HookRuns {
    pub executions: Vec<HookExecution>,
}

impl HookRuns {
    pub fn is_empty(&self) -> bool {
        self.executions.is_empty()
    }

    pub fn push(&mut self, execution: HookExecution) {
        self.executions.push(execution);
    }

    pub fn last_mut(&mut self) -> Option<&mut HookExecution> {
        self.executions.last_mut()
    }
}

/// Input for running hooks
pub struct HookRunContext<'a> {
    pub collection_root: &'a Path,
    pub request: &'a RequestRecord,
}

/// Result of running a hook phase
#[derive(Debug)]
pub struct HookPhaseResult {
    pub executions: Vec<HookExecution>,
    /// If set, request should be aborted with this message
    pub abort_error: Option<String>,
    pub cancelled: bool,
}

/// Run all before_send hooks for a recipe. Calls `on_update` after each hook
/// starts and after it completes.
pub async fn run_before_send_hooks(
    hooks: &RecipeHooks,
    context: HookRunContext<'_>,
    cancel: &CancellationToken,
    mut on_update: impl FnMut(HookExecution),
) -> HookPhaseResult {
    let mut executions = Vec::new();
    for hook in &hooks.before_send {
        if cancel.is_cancelled() {
            let mut exec = HookExecution::running(HookPhase::BeforeSend, hook);
            exec.finish(
                HookStatus::Cancelled,
                CapturedOutput::empty(),
                CapturedOutput::empty(),
            );
            on_update(exec.clone());
            executions.push(exec);
            return HookPhaseResult {
                executions,
                abort_error: Some("Hook execution cancelled".to_owned()),
                cancelled: true,
            };
        }

        let mut exec = HookExecution::running(HookPhase::BeforeSend, hook);
        on_update(exec.clone());

        let payload = build_before_send_payload(context.request, hook);
        let result = run_single_hook(
            hook,
            context.collection_root,
            &payload,
            cancel,
            HookPhase::BeforeSend,
            None,
        )
        .await;

        match result {
            Ok(output) => {
                let status = if output.success {
                    HookStatus::Success
                } else {
                    HookStatus::Failed {
                        exit_code: output.exit_code,
                        error: None,
                    }
                };
                let failed = status.is_failure();
                exec.finish(status, output.stdout, output.stderr);
                on_update(exec.clone());
                executions.push(exec);

                if failed && !hook.continue_on_error {
                    let abort_error =
                        format_hook_failure(executions.last().unwrap());
                    return HookPhaseResult {
                        executions,
                        abort_error: Some(abort_error),
                        cancelled: false,
                    };
                }
            }
            Err(RunHookError::Cancelled) => {
                exec.finish(
                    HookStatus::Cancelled,
                    CapturedOutput::empty(),
                    CapturedOutput::empty(),
                );
                on_update(exec.clone());
                executions.push(exec);
                return HookPhaseResult {
                    executions,
                    abort_error: Some("Hook execution cancelled".to_owned()),
                    cancelled: true,
                };
            }
            Err(RunHookError::Io(error)) => {
                let failed = !hook.continue_on_error;
                exec.finish(
                    HookStatus::Failed {
                        exit_code: None,
                        error: Some(error.to_string()),
                    },
                    CapturedOutput::empty(),
                    CapturedOutput::empty(),
                );
                on_update(exec.clone());
                executions.push(exec);
                if failed {
                    let abort_error =
                        format_hook_failure(executions.last().unwrap());
                    return HookPhaseResult {
                        executions,
                        abort_error: Some(abort_error),
                        cancelled: false,
                    };
                }
            }
        }
    }

    HookPhaseResult {
        executions,
        abort_error: None,
        cancelled: false,
    }
}

/// Run all after_response hooks for a recipe. Calls `on_update` after each hook
/// starts and after it completes. These hooks gate finalization: a failure
/// aborts the phase unless `continue_on_error` is set.
pub async fn run_after_response_hooks(
    hooks: &RecipeHooks,
    context: HookRunContext<'_>,
    outcome: &HookOutcome,
    cancel: &CancellationToken,
    mut on_update: impl FnMut(HookExecution),
) -> HookPhaseResult {
    let mut executions = Vec::new();
    for hook in &hooks.after_response {
        if cancel.is_cancelled() {
            let mut exec =
                HookExecution::running(HookPhase::AfterResponse, hook);
            exec.finish(
                HookStatus::Cancelled,
                CapturedOutput::empty(),
                CapturedOutput::empty(),
            );
            on_update(exec.clone());
            executions.push(exec);
            return HookPhaseResult {
                executions,
                abort_error: Some("Hook execution cancelled".to_owned()),
                cancelled: true,
            };
        }

        let mut exec = HookExecution::running(HookPhase::AfterResponse, hook);
        on_update(exec.clone());

        let payload = build_hook_payload(
            context.request,
            hook,
            HookPhase::AfterResponse,
            Some(outcome),
        );
        let result = run_single_hook(
            hook,
            context.collection_root,
            &payload,
            cancel,
            HookPhase::AfterResponse,
            Some(outcome),
        )
        .await;

        match result {
            Ok(output) => {
                let status = if output.success {
                    HookStatus::Success
                } else {
                    HookStatus::Failed {
                        exit_code: output.exit_code,
                        error: None,
                    }
                };
                let failed = status.is_failure();
                exec.finish(status, output.stdout, output.stderr);
                on_update(exec.clone());
                executions.push(exec);

                if failed && !hook.continue_on_error {
                    let abort_error =
                        format_hook_failure(executions.last().unwrap());
                    return HookPhaseResult {
                        executions,
                        abort_error: Some(abort_error),
                        cancelled: false,
                    };
                }
            }
            Err(RunHookError::Cancelled) => {
                exec.finish(
                    HookStatus::Cancelled,
                    CapturedOutput::empty(),
                    CapturedOutput::empty(),
                );
                on_update(exec.clone());
                executions.push(exec);
                return HookPhaseResult {
                    executions,
                    abort_error: Some("Hook execution cancelled".to_owned()),
                    cancelled: true,
                };
            }
            Err(RunHookError::Io(error)) => {
                let failed = !hook.continue_on_error;
                exec.finish(
                    HookStatus::Failed {
                        exit_code: None,
                        error: Some(error.to_string()),
                    },
                    CapturedOutput::empty(),
                    CapturedOutput::empty(),
                );
                on_update(exec.clone());
                executions.push(exec);
                if failed {
                    let abort_error =
                        format_hook_failure(executions.last().unwrap());
                    return HookPhaseResult {
                        executions,
                        abort_error: Some(abort_error),
                        cancelled: false,
                    };
                }
            }
        }
    }

    HookPhaseResult {
        executions,
        abort_error: None,
        cancelled: false,
    }
}

/// Run all after_complete hooks for a recipe. These run as "finally" hooks:
/// failures are reported but should not overwrite the original request outcome.
/// Calls `on_update` after each hook starts and after it completes.
pub async fn run_after_complete_hooks(
    hooks: &RecipeHooks,
    context: HookRunContext<'_>,
    outcome: &HookOutcome,
    cancel: &CancellationToken,
    mut on_update: impl FnMut(HookExecution),
) -> HookPhaseResult {
    let mut executions = Vec::new();
    for hook in &hooks.after_complete {
        if cancel.is_cancelled() {
            let mut exec =
                HookExecution::running(HookPhase::AfterComplete, hook);
            exec.finish(
                HookStatus::Cancelled,
                CapturedOutput::empty(),
                CapturedOutput::empty(),
            );
            on_update(exec.clone());
            executions.push(exec);
            return HookPhaseResult {
                executions,
                abort_error: Some("Hook execution cancelled".to_owned()),
                cancelled: true,
            };
        }

        let mut exec = HookExecution::running(HookPhase::AfterComplete, hook);
        on_update(exec.clone());

        let payload = build_hook_payload(
            context.request,
            hook,
            HookPhase::AfterComplete,
            Some(outcome),
        );
        let result = run_single_hook(
            hook,
            context.collection_root,
            &payload,
            cancel,
            HookPhase::AfterComplete,
            Some(outcome),
        )
        .await;

        match result {
            Ok(output) => {
                let status = if output.success {
                    HookStatus::Success
                } else {
                    HookStatus::Failed {
                        exit_code: output.exit_code,
                        error: None,
                    }
                };
                let failed = status.is_failure();
                exec.finish(status, output.stdout, output.stderr);
                on_update(exec.clone());
                executions.push(exec);

                if failed && !hook.continue_on_error {
                    let abort_error =
                        format_hook_failure(executions.last().unwrap());
                    return HookPhaseResult {
                        executions,
                        abort_error: Some(abort_error),
                        cancelled: false,
                    };
                }
            }
            Err(RunHookError::Cancelled) => {
                exec.finish(
                    HookStatus::Cancelled,
                    CapturedOutput::empty(),
                    CapturedOutput::empty(),
                );
                on_update(exec.clone());
                executions.push(exec);
                return HookPhaseResult {
                    executions,
                    abort_error: Some("Hook execution cancelled".to_owned()),
                    cancelled: true,
                };
            }
            Err(RunHookError::Io(error)) => {
                let failed = !hook.continue_on_error;
                exec.finish(
                    HookStatus::Failed {
                        exit_code: None,
                        error: Some(error.to_string()),
                    },
                    CapturedOutput::empty(),
                    CapturedOutput::empty(),
                );
                on_update(exec.clone());
                executions.push(exec);
                if failed {
                    let abort_error =
                        format_hook_failure(executions.last().unwrap());
                    return HookPhaseResult {
                        executions,
                        abort_error: Some(abort_error),
                        cancelled: false,
                    };
                }
            }
        }
    }

    HookPhaseResult {
        executions,
        abort_error: None,
        cancelled: false,
    }
}

/// Events emitted by [execute_request_with_hooks] so callers can update UI or
/// report progress. All methods have default no-op behavior except those needed
/// by the caller.
pub trait HookLifecycleReporter {
    /// Before-send hooks are starting for this request.
    fn on_before_send_running(&self, _request: &Arc<RequestRecord>) {}
    /// A hook execution started or was updated.
    fn on_hook_update(
        &self,
        _request_id: RequestId,
        _execution: HookExecution,
    ) {
    }
    /// Before-send hooks failed and the request was not sent.
    fn on_hook_failed(
        &self,
        _request_id: RequestId,
        _hooks: HookRuns,
        _error: String,
    ) {
    }
    /// The HTTP request is being sent.
    fn on_loading(&self, _request: &Arc<RequestRecord>) {}
    /// Response received; after_response hooks are holding finalization.
    fn on_after_response_running(
        &self,
        _exchange: Exchange,
        _hooks: HookRuns,
        _cancel_token: Option<CancellationToken>,
    ) {
    }
    /// After_response hooks completed successfully.
    fn on_after_response_finished(
        &self,
        _request_id: RequestId,
        _hooks: HookRuns,
    ) {
    }
    /// After_response hook failed/cancelled; response remains inspectable.
    fn on_after_response_hook_failed(
        &self,
        _request_id: RequestId,
        _hooks: HookRuns,
        _error: String,
    ) {
    }
    /// After_complete hooks are running.
    fn on_after_complete_running(
        &self,
        _request_id: RequestId,
        _hooks: HookRuns,
        _cancel_token: Option<CancellationToken>,
    ) {
    }
    /// After_complete hooks finished.
    fn on_after_complete_finished(
        &self,
        _request_id: RequestId,
        _hooks: HookRuns,
    ) {
    }
    /// Request reached a terminal transport outcome with no after_response
    /// hold phase. For successful responses with after_response hooks, callers
    /// observe `on_after_response_running`/finished/failed instead.
    fn on_complete(&self, _result: Result<Exchange, Arc<RequestError>>) {}
}

/// Outcome of [execute_request_with_hooks].
#[derive(Debug)]
pub enum HookedRequestOutcome {
    /// Request completed and no after_response hook failure occurred.
    Success(Exchange),
    /// Request failed during transport/send/receive.
    RequestError {
        error: Arc<RequestError>,
        hooks: HookRuns,
    },
    /// A before_send hook blocked the request.
    BeforeSendBlocked {
        request: Arc<RequestRecord>,
        hooks: HookRuns,
        error: String,
    },
    /// Request was cancelled before or during hook/request execution.
    Cancelled {
        request: Arc<RequestRecord>,
        hooks: HookRuns,
    },
    /// Response was received, but an after_response hook failed/cancelled.
    /// The exchange remains available for inspection/persistence.
    AfterResponseHookFailed {
        exchange: Exchange,
        hooks: HookRuns,
        error: String,
    },
}

/// Execute a built request with the full hook lifecycle.
///
/// Lifecycle: before_send -> send -> after_response (hold) -> after_complete.
/// `after_complete` always runs when any hook phase is configured, even if the
/// request or an earlier hook phase fails/cancels. Hook execution records are
/// persisted when `persist_to` is provided.
pub async fn execute_request_with_hooks(
    ticket: RequestTicket,
    hooks: &RecipeHooks,
    collection_root: &Path,
    cancel: &CancellationToken,
    persist_to: Option<CollectionDatabase>,
    reporter: &impl HookLifecycleReporter,
) -> HookedRequestOutcome {
    let request = Arc::clone(ticket.record());
    let request_id = request.id;
    let hook_lifecycle_started = !hooks.before_send.is_empty()
        || !hooks.after_response.is_empty()
        || !hooks.after_complete.is_empty();
    let mut hook_runs = HookRuns::default();

    async fn run_after_complete_phase(
        hook_runs: &mut HookRuns,
        outcome: HookOutcome,
        hooks: &RecipeHooks,
        collection_root: &Path,
        request: &Arc<RequestRecord>,
        cancel: &CancellationToken,
        persist_to: &Option<CollectionDatabase>,
        reporter: &impl HookLifecycleReporter,
    ) {
        let request_id = request.id;
        if hooks.after_complete.is_empty() {
            if let Some(db) = persist_to
                && !hook_runs.is_empty()
                && let Err(err) =
                    db.insert_hook_executions(request_id, hook_runs)
            {
                warn!(error = %err, "Failed to persist hook executions");
            }
            return;
        }

        reporter.on_after_complete_running(
            request_id,
            hook_runs.clone(),
            Some(cancel.clone()),
        );
        let result = run_after_complete_hooks(
            hooks,
            HookRunContext {
                collection_root,
                request,
            },
            &outcome,
            cancel,
            |execution| {
                reporter.on_hook_update(request_id, execution);
            },
        )
        .await;
        hook_runs.executions.extend(result.executions);
        reporter.on_after_complete_finished(request_id, hook_runs.clone());
        if let Some(db) = persist_to
            && !hook_runs.is_empty()
            && let Err(err) = db.insert_hook_executions(request_id, hook_runs)
        {
            warn!(error = %err, "Failed to persist hook executions");
        }
    }

    // before_send
    if !hooks.before_send.is_empty() {
        reporter.on_before_send_running(&request);
        let hook_result = run_before_send_hooks(
            hooks,
            HookRunContext {
                collection_root,
                request: &request,
            },
            cancel,
            |execution| {
                reporter.on_hook_update(request_id, execution);
            },
        )
        .await;
        hook_runs.executions.extend(hook_result.executions);

        if hook_result.cancelled {
            if hook_lifecycle_started {
                run_after_complete_phase(
                    &mut hook_runs,
                    HookOutcome::Cancelled,
                    hooks,
                    collection_root,
                    &request,
                    cancel,
                    &persist_to,
                    reporter,
                )
                .await;
            }
            return HookedRequestOutcome::Cancelled {
                request,
                hooks: hook_runs,
            };
        }
        if let Some(error) = hook_result.abort_error {
            let blocked_error = format!("Blocked before send: {error}");
            reporter.on_hook_failed(
                request_id,
                hook_runs.clone(),
                blocked_error.clone(),
            );
            if hook_lifecycle_started {
                run_after_complete_phase(
                    &mut hook_runs,
                    HookOutcome::BeforeSendFailed {
                        error: blocked_error.clone(),
                    },
                    hooks,
                    collection_root,
                    &request,
                    cancel,
                    &persist_to,
                    reporter,
                )
                .await;
            }
            return HookedRequestOutcome::BeforeSendBlocked {
                request,
                hooks: hook_runs,
                error: blocked_error,
            };
        }
    }

    // Send
    reporter.on_loading(&request);
    let send_result = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        result = ticket.send(persist_to.clone()) => Some(result.map_err(Arc::new)),
    };

    let Some(result) = send_result else {
        if hook_lifecycle_started {
            run_after_complete_phase(
                &mut hook_runs,
                HookOutcome::Cancelled,
                hooks,
                collection_root,
                &request,
                cancel,
                &persist_to,
                reporter,
            )
            .await;
        }
        return HookedRequestOutcome::Cancelled {
            request,
            hooks: hook_runs,
        };
    };

    match result {
        Ok(exchange) => {
            if hooks.after_response.is_empty() {
                reporter.on_complete(Ok(exchange.clone()));
                if hook_lifecycle_started {
                    run_after_complete_phase(
                        &mut hook_runs,
                        HookOutcome::Success {
                            status: exchange.response.status.as_u16(),
                        },
                        hooks,
                        collection_root,
                        &request,
                        cancel,
                        &persist_to,
                        reporter,
                    )
                    .await;
                }
                HookedRequestOutcome::Success(exchange)
            } else {
                reporter.on_after_response_running(
                    exchange.clone(),
                    hook_runs.clone(),
                    Some(cancel.clone()),
                );
                let hook_result = run_after_response_hooks(
                    hooks,
                    HookRunContext {
                        collection_root,
                        request: &request,
                    },
                    &HookOutcome::Success {
                        status: exchange.response.status.as_u16(),
                    },
                    cancel,
                    |execution| {
                        reporter.on_hook_update(request_id, execution);
                    },
                )
                .await;
                hook_runs.executions.extend(hook_result.executions);

                if hook_result.cancelled {
                    let error = "Hook execution cancelled".to_owned();
                    reporter.on_after_response_hook_failed(
                        request_id,
                        hook_runs.clone(),
                        error.clone(),
                    );
                    run_after_complete_phase(
                        &mut hook_runs,
                        HookOutcome::Cancelled,
                        hooks,
                        collection_root,
                        &request,
                        cancel,
                        &persist_to,
                        reporter,
                    )
                    .await;
                    HookedRequestOutcome::AfterResponseHookFailed {
                        exchange,
                        hooks: hook_runs,
                        error,
                    }
                } else if let Some(error) = hook_result.abort_error {
                    let error = format!("After response hook failed: {error}");
                    reporter.on_after_response_hook_failed(
                        request_id,
                        hook_runs.clone(),
                        error.clone(),
                    );
                    run_after_complete_phase(
                        &mut hook_runs,
                        HookOutcome::AfterResponseFailed {
                            error: error.clone(),
                        },
                        hooks,
                        collection_root,
                        &request,
                        cancel,
                        &persist_to,
                        reporter,
                    )
                    .await;
                    HookedRequestOutcome::AfterResponseHookFailed {
                        exchange,
                        hooks: hook_runs,
                        error,
                    }
                } else {
                    reporter.on_after_response_finished(
                        request_id,
                        hook_runs.clone(),
                    );
                    run_after_complete_phase(
                        &mut hook_runs,
                        HookOutcome::Success {
                            status: exchange.response.status.as_u16(),
                        },
                        hooks,
                        collection_root,
                        &request,
                        cancel,
                        &persist_to,
                        reporter,
                    )
                    .await;
                    HookedRequestOutcome::Success(exchange)
                }
            }
        }
        Err(error) => {
            reporter.on_complete(Err(Arc::clone(&error)));
            if hook_lifecycle_started {
                run_after_complete_phase(
                    &mut hook_runs,
                    HookOutcome::RequestError {
                        error: error.to_string(),
                    },
                    hooks,
                    collection_root,
                    &request,
                    cancel,
                    &persist_to,
                    reporter,
                )
                .await;
            }
            HookedRequestOutcome::RequestError {
                error,
                hooks: hook_runs,
            }
        }
    }
}

#[derive(Debug)]
struct HookCommandOutput {
    success: bool,
    exit_code: Option<i32>,
    stdout: CapturedOutput,
    stderr: CapturedOutput,
}

#[derive(Debug)]
struct CapturedOutput {
    bytes: Bytes,
    truncated: bool,
}

impl CapturedOutput {
    fn empty() -> Self {
        Self {
            bytes: Bytes::new(),
            truncated: false,
        }
    }
}

#[derive(Debug)]
enum RunHookError {
    Cancelled,
    Io(io::Error),
}

async fn run_single_hook(
    hook: &Hook,
    cwd: &Path,
    payload: &[u8],
    cancel: &CancellationToken,
    phase: HookPhase,
    outcome: Option<&HookOutcome>,
) -> Result<HookCommandOutput, RunHookError> {
    let (program, args) = hook.command.split_first().ok_or_else(|| {
        RunHookError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Hook command is empty",
        ))
    })?;

    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .envs(hook_env_vars(hook, phase, outcome));

    let mut child = command.spawn().map_err(RunHookError::Io)?;

    if let Some(mut stdin) = child.stdin.take() {
        // Write payload; ignore broken pipe if hook doesn't read stdin.
        let write_result = stdin.write_all(payload).await;
        let _ = stdin.shutdown().await;
        if let Err(err) = write_result
            && err.kind() != io::ErrorKind::BrokenPipe
        {
            warn!(error = %err, "Failed writing hook stdin");
        }
    }

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let stdout_task = tokio::spawn(read_capped(stdout, MAX_OUTPUT_BYTES));
    let stderr_task = tokio::spawn(read_capped(stderr, MAX_OUTPUT_BYTES));

    let status = tokio::select! {
        _ = cancel.cancelled() => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            stdout_task.abort();
            stderr_task.abort();
            return Err(RunHookError::Cancelled);
        }
        status = child.wait() => status.map_err(RunHookError::Io)?,
    };

    let stdout = stdout_task
        .await
        .unwrap_or_else(|_| CapturedOutput::empty());
    let stderr = stderr_task
        .await
        .unwrap_or_else(|_| CapturedOutput::empty());

    info!(
        ?hook.command,
        status = ?status.code(),
        "Hook completed"
    );

    Ok(HookCommandOutput {
        success: status.success(),
        exit_code: status.code(),
        stdout,
        stderr,
    })
}

async fn read_capped(
    pipe: Option<impl tokio::io::AsyncRead + Unpin>,
    max_bytes: usize,
) -> CapturedOutput {
    let Some(mut pipe) = pipe else {
        return CapturedOutput::empty();
    };

    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut truncated = false;
    loop {
        let read =
            match tokio::io::AsyncReadExt::read(&mut pipe, &mut chunk).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
        if buf.len() < max_bytes {
            let remaining = max_bytes - buf.len();
            let take = remaining.min(read);
            buf.extend_from_slice(&chunk[..take]);
            if take < read {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }

    CapturedOutput {
        bytes: Bytes::from(buf),
        truncated,
    }
}

fn hook_env_vars(
    hook: &Hook,
    phase: HookPhase,
    outcome: Option<&HookOutcome>,
) -> Vec<(String, String)> {
    let mut vars = vec![
        ("SLUMBER_HOOK_PHASE".to_owned(), phase.label().to_owned()),
        (
            "SLUMBER_HOOK_COMMAND".to_owned(),
            shell_words_join(&hook.command),
        ),
    ];
    if let Some(outcome) = outcome {
        vars.push((
            "SLUMBER_HOOK_OUTCOME_TYPE".to_owned(),
            hook_outcome_type(outcome).to_owned(),
        ));
        match outcome {
            HookOutcome::Success { status } => {
                vars.push((
                    "SLUMBER_HOOK_OUTCOME_STATUS".to_owned(),
                    status.to_string(),
                ));
            }
            HookOutcome::RequestError { error }
            | HookOutcome::BeforeSendFailed { error }
            | HookOutcome::AfterResponseFailed { error } => {
                vars.push((
                    "SLUMBER_HOOK_OUTCOME_ERROR".to_owned(),
                    error.clone(),
                ));
            }
            HookOutcome::Cancelled => {}
        }
    }
    vars
}

fn hook_outcome_type(outcome: &HookOutcome) -> &'static str {
    match outcome {
        HookOutcome::Success { .. } => "success",
        HookOutcome::RequestError { .. } => "request_error",
        HookOutcome::Cancelled => "cancelled",
        HookOutcome::BeforeSendFailed { .. } => "before_send_failed",
        HookOutcome::AfterResponseFailed { .. } => "after_response_failed",
    }
}

/// Join args for display/env purposes only (not for execution).
fn shell_words_join(args: &[String]) -> String {
    args.join(" ")
}

fn format_hook_failure(exec: &HookExecution) -> String {
    let cmd = shell_words_join(&exec.command);
    match &exec.status {
        HookStatus::Failed { exit_code, error } => {
            if let Some(error) = error {
                format!("Hook failed ({cmd}): {error}")
            } else if let Some(code) = exit_code {
                format!("Hook failed ({cmd}) with exit code {code}")
            } else {
                format!("Hook failed ({cmd})")
            }
        }
        HookStatus::Cancelled => format!("Hook cancelled ({cmd})"),
        HookStatus::Running | HookStatus::Success => {
            format!("Hook failed ({cmd})")
        }
    }
}

#[derive(Debug, Serialize)]
struct HookStdinPayload<'a> {
    version: u32,
    phase: HookPhase,
    hook: HookMetadataPayload<'a>,
    request: HookRequestPayload<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    response: Option<()>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome: Option<&'a HookOutcome>,
}

#[derive(Debug, Serialize)]
struct HookMetadataPayload<'a> {
    command: &'a [String],
    continue_on_error: bool,
}

#[derive(Debug, Serialize)]
struct HookRequestPayload<'a> {
    id: String,
    profile_id: Option<&'a str>,
    recipe_id: &'a str,
    method: String,
    url: String,
    headers: Vec<(&'a str, &'a str)>,
    body: HookBodyPayload,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum HookBodyPayload {
    None,
    InlineText {
        bytes: usize,
        text: String,
        truncated: bool,
    },
    File {
        bytes: usize,
        path: PathBuf,
        truncated: bool,
    },
    Omitted {
        bytes: Option<usize>,
        reason: String,
        truncated: bool,
    },
}

fn build_before_send_payload(request: &RequestRecord, hook: &Hook) -> Vec<u8> {
    build_hook_payload(request, hook, HookPhase::BeforeSend, None)
}

fn build_hook_payload(
    request: &RequestRecord,
    hook: &Hook,
    phase: HookPhase,
    outcome: Option<&HookOutcome>,
) -> Vec<u8> {
    let body = hook_body_payload(request);
    let headers = request
        .headers
        .iter()
        .filter_map(|(name, value)| {
            value.to_str().ok().map(|v| (name.as_str(), v))
        })
        .collect::<Vec<_>>();

    let payload = HookStdinPayload {
        version: 1,
        phase,
        hook: HookMetadataPayload {
            command: &hook.command,
            continue_on_error: hook.continue_on_error,
        },
        request: HookRequestPayload {
            id: request.id.to_string(),
            profile_id: request.profile_id.as_ref().map(|id| -> &str { id }),
            recipe_id: &request.recipe_id,
            method: request.method.to_string(),
            url: request.url.to_string(),
            headers,
            body,
        },
        response: None,
        outcome,
    };

    serde_json::to_vec(&payload).unwrap_or_default()
}

fn hook_body_payload(request: &RequestRecord) -> HookBodyPayload {
    use crate::http::RequestBody;

    match &request.body {
        RequestBody::None => HookBodyPayload::None,
        RequestBody::Stream => HookBodyPayload::Omitted {
            bytes: None,
            reason: "stream".to_owned(),
            truncated: false,
        },
        RequestBody::TooLarge => HookBodyPayload::Omitted {
            bytes: None,
            reason: "too_large".to_owned(),
            truncated: true,
        },
        RequestBody::Some(bytes) => {
            let size = bytes.len();
            let is_text = is_probably_text(bytes);
            if is_text && size <= MAX_INLINE_BODY_BYTES {
                match std::str::from_utf8(bytes) {
                    Ok(text) => HookBodyPayload::InlineText {
                        bytes: size,
                        text: text.to_owned(),
                        truncated: false,
                    },
                    Err(_) => write_body_to_temp(bytes),
                }
            } else if is_text {
                // Large text: write to temp file
                write_body_to_temp(bytes)
            } else {
                // Binary: do not inline
                HookBodyPayload::Omitted {
                    bytes: Some(size),
                    reason: "binary".to_owned(),
                    truncated: false,
                }
            }
        }
    }
}

fn write_body_to_temp(bytes: &Bytes) -> HookBodyPayload {
    let size = bytes.len();
    let mut path = std::env::temp_dir();
    path.push(format!("slumber-hook-body-{}", uuid::Uuid::new_v4()));
    match std::fs::write(&path, bytes) {
        Ok(()) => HookBodyPayload::File {
            bytes: size,
            path,
            truncated: size > MAX_INLINE_BODY_BYTES,
        },
        Err(_) => HookBodyPayload::Omitted {
            bytes: Some(size),
            reason: "write_failed".to_owned(),
            truncated: true,
        },
    }
}

fn is_probably_text(bytes: &[u8]) -> bool {
    // Heuristic: valid UTF-8 and no NUL bytes in prefix
    if bytes.contains(&0) {
        return false;
    }
    std::str::from_utf8(bytes).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collection::Hook;
    use rstest::rstest;
    use slumber_util::{Factory, TempDir, temp_dir};
    use tokio_util::sync::CancellationToken;

    fn request_record() -> RequestRecord {
        RequestRecord::factory((Some("profile1".into()), "recipe1".into()))
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_before_send_captures_stdout_stderr(temp_dir: TempDir) {
        let hooks = RecipeHooks {
            before_send: vec![Hook {
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf out; printf err >&2".into(),
                ],
                continue_on_error: false,
            }],
            after_response: vec![],
            after_complete: vec![],
        };
        let request = request_record();
        let result = run_before_send_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_none());
        assert_eq!(result.executions.len(), 1);
        let exec = &result.executions[0];
        assert_eq!(exec.status, HookStatus::Success);
        assert_eq!(exec.stdout.as_ref(), b"out");
        assert_eq!(exec.stderr.as_ref(), b"err");
        assert!(!exec.stdout_truncated);
        assert!(!exec.stderr_truncated);
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_before_send_failure_aborts(temp_dir: TempDir) {
        let hooks = RecipeHooks {
            before_send: vec![Hook {
                command: vec!["sh".into(), "-c".into(), "exit 7".into()],
                continue_on_error: false,
            }],
            after_response: vec![],
            after_complete: vec![],
        };
        let request = request_record();
        let result = run_before_send_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_some());
        assert_eq!(result.executions.len(), 1);
        assert_eq!(
            result.executions[0].status,
            HookStatus::Failed {
                exit_code: Some(7),
                error: None
            }
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_before_send_continue_on_error(temp_dir: TempDir) {
        let hooks = RecipeHooks {
            before_send: vec![
                Hook {
                    command: vec!["sh".into(), "-c".into(), "exit 1".into()],
                    continue_on_error: true,
                },
                Hook {
                    command: vec!["sh".into(), "-c".into(), "printf ok".into()],
                    continue_on_error: false,
                },
            ],
            after_response: vec![],
            after_complete: vec![],
        };
        let request = request_record();
        let result = run_before_send_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_none());
        assert_eq!(result.executions.len(), 2);
        assert!(matches!(
            result.executions[0].status,
            HookStatus::Failed { .. }
        ));
        assert_eq!(result.executions[1].status, HookStatus::Success);
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_after_complete_receives_outcome_context(
        temp_dir: TempDir,
    ) {
        let hooks = RecipeHooks {
            before_send: vec![],
            after_response: vec![],
            after_complete: vec![Hook {
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "cat; printf '%s' \"$SLUMBER_HOOK_PHASE|$SLUMBER_HOOK_OUTCOME_TYPE|$SLUMBER_HOOK_OUTCOME_STATUS\" >&2".into(),
                ],
                continue_on_error: false,
            }],
        };
        let request = request_record();
        let outcome = HookOutcome::Success { status: 201 };
        let result = run_after_complete_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &outcome,
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_none());
        assert_eq!(result.executions.len(), 1);
        let exec = &result.executions[0];
        assert_eq!(exec.phase, HookPhase::AfterComplete);
        assert_eq!(exec.status, HookStatus::Success);
        assert_eq!(exec.stderr.as_ref(), b"AFTER_COMPLETE|success|201");

        let payload: serde_json::Value =
            serde_json::from_slice(&exec.stdout).unwrap();
        assert_eq!(payload["phase"], "after_complete");
        assert_eq!(payload["outcome"]["type"], "success");
        assert_eq!(payload["outcome"]["status"], 201);
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_after_complete_runs_on_failure_outcome(
        temp_dir: TempDir,
    ) {
        let hooks = RecipeHooks {
            before_send: vec![],
            after_response: vec![],
            after_complete: vec![Hook {
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf '%s' \"$SLUMBER_HOOK_OUTCOME_TYPE|$SLUMBER_HOOK_OUTCOME_ERROR\"".into(),
                ],
                continue_on_error: false,
            }],
        };
        let request = request_record();
        let outcome = HookOutcome::BeforeSendFailed {
            error: "boom".to_owned(),
        };
        let result = run_after_complete_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &outcome,
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_none());
        let exec = &result.executions[0];
        assert_eq!(exec.status, HookStatus::Success);
        assert_eq!(exec.stdout.as_ref(), b"before_send_failed|boom");
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_after_complete_continue_on_error(temp_dir: TempDir) {
        let hooks = RecipeHooks {
            before_send: vec![],
            after_response: vec![],
            after_complete: vec![
                Hook {
                    command: vec!["sh".into(), "-c".into(), "exit 2".into()],
                    continue_on_error: true,
                },
                Hook {
                    command: vec!["sh".into(), "-c".into(), "printf ok".into()],
                    continue_on_error: false,
                },
            ],
        };
        let request = request_record();
        let outcome = HookOutcome::Cancelled;
        let result = run_after_complete_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &outcome,
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        // after_complete failure is reported but should not overwrite the
        // original request outcome; caller decides. The phase itself continues.
        assert!(result.abort_error.is_none());
        assert_eq!(result.executions.len(), 2);
        assert!(matches!(
            result.executions[0].status,
            HookStatus::Failed { .. }
        ));
        assert_eq!(result.executions[1].status, HookStatus::Success);
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_after_complete_failure_gates_phase(temp_dir: TempDir) {
        let hooks = RecipeHooks {
            before_send: vec![],
            after_response: vec![],
            after_complete: vec![
                Hook {
                    command: vec!["sh".into(), "-c".into(), "exit 3".into()],
                    continue_on_error: false,
                },
                Hook {
                    command: vec![
                        "sh".into(),
                        "-c".into(),
                        "printf never".into(),
                    ],
                    continue_on_error: false,
                },
            ],
        };
        let request = request_record();
        let outcome = HookOutcome::RequestError {
            error: "network".to_owned(),
        };
        let result = run_after_complete_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &outcome,
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_some());
        assert_eq!(result.executions.len(), 1);
        assert_eq!(
            result.executions[0].status,
            HookStatus::Failed {
                exit_code: Some(3),
                error: None
            }
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_run_after_response_success(temp_dir: TempDir) {
        let hooks = RecipeHooks {
            before_send: vec![],
            after_response: vec![Hook {
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf '%s' \"$SLUMBER_HOOK_PHASE|$SLUMBER_HOOK_OUTCOME_TYPE|$SLUMBER_HOOK_OUTCOME_STATUS\"".into(),
                ],
                continue_on_error: false,
            }],
            after_complete: vec![],
        };
        let request = request_record();
        let outcome = HookOutcome::Success { status: 200 };
        let result = run_after_response_hooks(
            &hooks,
            HookRunContext {
                collection_root: &temp_dir,
                request: &request,
            },
            &outcome,
            &CancellationToken::new(),
            |_| {},
        )
        .await;

        assert!(result.abort_error.is_none());
        assert!(!result.cancelled);
        assert_eq!(result.executions.len(), 1);
        let exec = &result.executions[0];
        assert_eq!(exec.phase, HookPhase::AfterResponse);
        assert_eq!(exec.status, HookStatus::Success);
        assert_eq!(exec.stdout.as_ref(), b"AFTER_RESPONSE|success|200");
    }
}
