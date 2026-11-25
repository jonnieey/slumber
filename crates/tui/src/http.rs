//! Types for managing HTTP state in the TUI

#[cfg(test)]
mod tests;

use crate::message::{HttpMessage, Message, MessageSender};
use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use itertools::Itertools;
use reqwest::StatusCode;
use slumber_core::{
    collection::{ProfileId, RecipeId},
    database::{CollectionDatabase, DatabaseError, ProfileFilter},
    http::{
        BuildOptions, Exchange, ExchangeSummary, HookExecution,
        HookLifecycleReporter, HookRuns, HookedRequestOutcome, HttpEngine,
        RequestBuildError, RequestError, RequestId, RequestRecord, RequestSeed,
        StoredRequestError, TriggeredRequestError, execute_request_with_hooks,
    },
    render::{HttpProvider, TemplateContext},
};
use std::{
    collections::{HashMap, hash_map::Entry},
    fmt::Debug,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// Configuration that defines how to render a request
#[derive(Debug)]
#[cfg_attr(test, derive(PartialEq))]
pub struct RequestConfig {
    pub profile_id: Option<ProfileId>,
    pub recipe_id: RecipeId,
    pub options: BuildOptions,
}

impl RequestConfig {
    /// Generate a Slumber CLI command that will execute this request
    pub fn to_cli(&self, collection_path: &Path) -> String {
        let mut command: Vec<String> = vec![
            "slumber".into(),
            "--file".into(),
            collection_path.display().to_string(),
            "request".into(),
            self.recipe_id.to_string(),
        ];

        if let Some(profile_id) = &self.profile_id {
            command.extend(["--profile".into(), profile_id.to_string()]);
        }

        // It'd be great to include overrides here but the CLI doesn't support
        // that (yet)

        command.join(" ")
    }

    /// Generate Python code that will execute this request
    pub fn to_python(&self, collection_path: &Path) -> String {
        fn format_kwarg(arg: &str, value: &str) -> String {
            // Values are all strings so wrap with single quotes, escaping
            // internal quotes
            format!(
                "{arg}='{escaped_value}'",
                escaped_value = value.replace('\'', "\\'")
            )
        }

        let mut kwargs = vec![("recipe", self.recipe_id.to_string())];
        if let Some(profile_id) = &self.profile_id {
            kwargs.push(("profile", profile_id.to_string()));
        }

        format!(
            "import asyncio
from slumber import Collection

collection = Collection('{file}')
response = asyncio.run(collection.request({kwargs}))
",
            file = collection_path.display(),
            kwargs = kwargs
                .iter()
                .map(|(arg, value)| format_kwarg(arg, value))
                .join(", ")
        )
    }
}

/// Simple in-memory "database" for request state. This serves a few purposes:
///
/// - Save all incomplete requests (in-progress or failed) from the current app
///   session. These do *not* get persisted in the database
/// - Cache historical requests from the database. If we're accessing them
///   repeatedly, we don't want to keep going back to the DB.
/// - Provide a simple unified interface over both the in-memory cache and the
///   persistent DB, so callers can simply ask for requests and we only go to
///   the DB when necessary.
///
/// These operations are generally fallible only when the underlying DB
/// operation fails.
#[derive(Debug)]
pub struct RequestStore {
    database: CollectionDatabase,
    requests: HashMap<RequestId, RequestState>,
}

impl RequestStore {
    pub fn new(database: CollectionDatabase) -> Self {
        Self {
            database,
            requests: Default::default(),
        }
    }

    /// Get request state by ID
    pub fn get(&self, id: RequestId) -> Option<&RequestState> {
        self.requests.get(&id)
    }

    /// Insert a new request. This will construct a [RequestState::Building]
    ///
    /// `cancel_token` is the handle that can be used to cancel the request.
    /// `None` for triggered requests. Triggered requests run in the same task
    /// as their parent, so they can't be aborted directly.
    pub fn start(
        &mut self,
        id: RequestId,
        profile_id: Option<ProfileId>,
        recipe_id: RecipeId,
        cancel_token: Option<CancellationToken>,
    ) -> &RequestState {
        let state = RequestState::Building {
            id,
            start_time: Utc::now(),
            profile_id,
            recipe_id,
            cancel_token,
        };
        match self.requests.entry(id) {
            Entry::Vacant(entry) => entry.insert(state),
            Entry::Occupied(_) => panic!("Request {id} started twice"),
        }
    }

    /// Mark a request as loading. Return the updated state.
    pub fn loading(&mut self, request: Arc<RequestRecord>) -> &RequestState {
        self.replace(request.id, |state| match state {
            RequestState::Building { cancel_token, .. } => {
                RequestState::Loading {
                    request,
                    start_time: Utc::now(),
                    hooks: HookRuns::default(),
                    cancel_token,
                }
            }
            RequestState::HookRunning {
                cancel_token, hooks, ..
            } => RequestState::Loading {
                request,
                start_time: Utc::now(),
                hooks,
                cancel_token,
            },
            state => {
                warn!(
                    request = ?state,
                    "Cannot mark request as loading: not in building/hook-running state",
                );
                state
            }
        })
    }

    /// Mark a request as running before-send hooks.
    pub fn hook_running(
        &mut self,
        request: Arc<RequestRecord>,
    ) -> &RequestState {
        self.replace(request.id, |state| match state {
            RequestState::Building { cancel_token, .. } => {
                RequestState::HookRunning {
                    request,
                    start_time: Utc::now(),
                    hooks: HookRuns::default(),
                    cancel_token,
                }
            }
            state => {
                warn!(
                    request = ?state,
                    "Cannot mark request as hook-running: not in building state",
                );
                state
            }
        })
    }

    /// Update the latest hook execution for a hook-running request.
    pub fn update_hook(
        &mut self,
        id: RequestId,
        execution: HookExecution,
    ) -> &RequestState {
        self.replace(id, |state| match state {
            RequestState::HookRunning {
                request,
                start_time,
                mut hooks,
                cancel_token,
            } => {
                if let Some(last) = hooks.executions.last_mut() {
                    if last.start_time == execution.start_time
                        && last.command == execution.command
                    {
                        *last = execution;
                    } else {
                        hooks.executions.push(execution);
                    }
                } else {
                    hooks.executions.push(execution);
                }
                RequestState::HookRunning {
                    request,
                    start_time,
                    hooks,
                    cancel_token,
                }
            }
            RequestState::AfterCompleteRunning {
                request,
                start_time,
                mut hooks,
                outcome,
                cancel_token,
            } => {
                if let Some(last) = hooks.executions.last_mut() {
                    if last.start_time == execution.start_time
                        && last.command == execution.command
                    {
                        *last = execution;
                    } else {
                        hooks.executions.push(execution);
                    }
                } else {
                    hooks.executions.push(execution);
                }
                RequestState::AfterCompleteRunning {
                    request,
                    start_time,
                    hooks,
                    outcome,
                    cancel_token,
                }
            }
            RequestState::AfterResponseRunning {
                exchange,
                mut hooks,
                cancel_token,
            } => {
                if let Some(last) = hooks.executions.last_mut() {
                    if last.start_time == execution.start_time
                        && last.command == execution.command
                    {
                        *last = execution;
                    } else {
                        hooks.executions.push(execution);
                    }
                } else {
                    hooks.executions.push(execution);
                }
                RequestState::AfterResponseRunning {
                    exchange,
                    hooks,
                    cancel_token,
                }
            }
            state => {
                warn!(
                    request = ?state,
                    "Cannot update hook: not in hook-running state",
                );
                state
            }
        })
    }

    /// Mark hook execution as failed/aborted before send.
    pub fn hook_failed(
        &mut self,
        id: RequestId,
        hooks: HookRuns,
        error: String,
    ) -> &RequestState {
        let end_time = Utc::now();
        self.replace(id, |state| match state {
            RequestState::HookRunning {
                request,
                start_time,
                ..
            } => RequestState::HookFailed {
                request,
                start_time,
                end_time,
                hooks,
                error,
            },
            state => {
                warn!(
                    request = ?state,
                    "Cannot mark hook failed: not in hook-running state",
                );
                state
            }
        })
    }

    /// Transition a terminal state into after_complete hook execution. The
    /// original outcome is preserved and restored when after_complete finishes.
    pub fn start_after_complete(
        &mut self,
        id: RequestId,
        hooks: HookRuns,
        cancel_token: Option<CancellationToken>,
    ) -> &RequestState {
        self.replace(id, |state| {
            let info = match &state {
                RequestState::HookFailed {
                    request,
                    start_time,
                    ..
                }
                | RequestState::LoadingCancelled {
                    request,
                    start_time,
                    ..
                }
                | RequestState::HookCancelled {
                    request,
                    start_time,
                    ..
                } => Some((Arc::clone(request), *start_time)),
                RequestState::AfterResponseHookFailed { exchange, .. }
                | RequestState::Response { exchange, .. } => {
                    Some((Arc::clone(&exchange.request), exchange.start_time))
                }
                RequestState::RequestError { error, .. } => {
                    Some((Arc::clone(&error.request), error.start_time))
                }
                _ => None,
            };

            if let Some((request, start_time)) = info {
                RequestState::AfterCompleteRunning {
                    request,
                    start_time,
                    hooks,
                    outcome: Box::new(state),
                    cancel_token,
                }
            } else {
                warn!(
                    request = ?state,
                    "Cannot start after_complete: not in terminal state",
                );
                state
            }
        })
    }

    /// Finish after_complete hook execution and restore the original terminal
    /// outcome with updated hooks.
    pub fn finish_after_complete(
        &mut self,
        id: RequestId,
        hooks: HookRuns,
    ) -> &RequestState {
        self.replace(id, |state| match state {
            RequestState::AfterCompleteRunning { mut outcome, .. } => {
                outcome.set_hooks(hooks);
                *outcome
            }
            mut state => {
                // Race: cancel handler may have already restored the outcome.
                if state.hooks().is_some() {
                    state.set_hooks(hooks);
                }
                state
            }
        })
    }

    /// Mark a request as having received a response, now waiting for
    /// after_response hooks to complete before finalization.
    pub fn start_after_response(
        &mut self,
        id: RequestId,
        exchange: Exchange,
        hooks: HookRuns,
        cancel_token: Option<CancellationToken>,
    ) -> &RequestState {
        self.replace(id, |state| match state {
            RequestState::Loading { .. } => {
                RequestState::AfterResponseRunning {
                    exchange,
                    hooks,
                    cancel_token,
                }
            }
            state => {
                warn!(
                    request = ?state,
                    "Cannot start after_response: not in loading state",
                );
                state
            }
        })
    }

    /// After_response hooks succeeded; finalize the response.
    pub fn finish_after_response(
        &mut self,
        id: RequestId,
        hooks: HookRuns,
    ) -> &RequestState {
        self.replace(id, |state| match state {
            RequestState::AfterResponseRunning { exchange, .. } => {
                RequestState::Response { exchange, hooks }
            }
            mut state => {
                if state.hooks().is_some() {
                    state.set_hooks(hooks);
                }
                state
            }
        })
    }

    /// After_response hook failed or was cancelled; keep response inspectable.
    pub fn after_response_hook_failed(
        &mut self,
        id: RequestId,
        hooks: HookRuns,
        error: String,
    ) -> &RequestState {
        let end_time = Utc::now();
        self.replace(id, |state| match state {
            RequestState::AfterResponseRunning { exchange, .. } => {
                RequestState::AfterResponseHookFailed {
                    exchange,
                    end_time,
                    hooks,
                    error,
                }
            }
            state => {
                warn!(
                    request = ?state,
                    "Cannot mark after_response hook failed: not in after_response state",
                );
                state
            }
        })
    }

    /// Mark a request as failed because of a build error. Return the updated
    /// state.
    pub fn build_error(
        &mut self,
        error: Arc<RequestBuildError>,
    ) -> &RequestState {
        // Use replace just to help catch bugs
        self.replace(error.id, |state| {
            // This indicates a bug or race condition (e.g. build cancelled as
            // it finished). Error should always take precedence
            if !matches!(state, RequestState::Building { .. }) {
                warn!(
                    request = ?state,
                    "Unexpected prior state for request build error",
                );
            }

            RequestState::BuildError { error }
        })
    }

    /// Mark a request as successful, i.e. we received a response. Return the
    /// updated state. Caller is responsible for persisting the exchange in the
    /// DB.
    pub fn response(&mut self, exchange: Exchange) -> &RequestState {
        let id = exchange.id;
        self.replace(id, |state| {
            if !matches!(state, RequestState::Loading { .. }) {
                warn!(
                    request = ?state,
                    "Unexpected prior state for request response",
                );
            }
            let hooks = state.hooks().cloned().unwrap_or_default();
            RequestState::Response { exchange, hooks }
        })
    }

    /// Mark a request as failed because of an HTTP error. Return the updated
    /// state.
    pub fn request_error(&mut self, error: Arc<RequestError>) -> &RequestState {
        self.replace(error.request.id, |state| {
            if !matches!(state, RequestState::Loading { .. }) {
                warn!(
                    request = ?state,
                    "Unexpected prior state for request error",
                );
            }
            let hooks = state.hooks().cloned().unwrap_or_default();
            RequestState::RequestError { error, hooks }
        })
    }

    /// Cancel a request that is building, running hooks, or loading. If it's
    /// in any other state, it will be left alone. Return the updated state.
    pub fn cancel(&mut self, id: RequestId) -> &RequestState {
        let end_time = Utc::now();
        self.replace(id, |state| match state {
            RequestState::Building {
                id,
                start_time,
                profile_id,
                recipe_id,
                cancel_token: Some(cancel_token),
            } => {
                cancel_token.cancel();
                RequestState::BuildCancelled {
                    id,
                    recipe_id,
                    profile_id,
                    start_time,
                    end_time,
                }
            }
            RequestState::HookRunning {
                request,
                start_time,
                hooks,
                cancel_token: Some(cancel_token),
            } => {
                cancel_token.cancel();
                RequestState::HookCancelled {
                    request,
                    start_time,
                    end_time,
                    hooks,
                }
            }
            RequestState::AfterCompleteRunning {
                mut hooks,
                outcome,
                cancel_token: Some(cancel_token),
                ..
            } => {
                cancel_token.cancel();
                for exec in &mut hooks.executions {
                    if exec.status.is_running() {
                        exec.status = slumber_core::http::HookStatus::Cancelled;
                        exec.end_time = Some(end_time);
                    }
                }
                let mut outcome = *outcome;
                outcome.set_hooks(hooks);
                outcome
            }
            RequestState::AfterResponseRunning {
                exchange,
                mut hooks,
                cancel_token: Some(cancel_token),
            } => {
                cancel_token.cancel();
                for exec in &mut hooks.executions {
                    if exec.status.is_running() {
                        exec.status = slumber_core::http::HookStatus::Cancelled;
                        exec.end_time = Some(end_time);
                    }
                }
                RequestState::AfterResponseHookFailed {
                    exchange,
                    end_time,
                    hooks,
                    error: "Hook execution cancelled".to_owned(),
                }
            }
            RequestState::Loading {
                request,
                start_time,
                hooks,
                cancel_token: Some(cancel_token),
            } => {
                cancel_token.cancel();
                RequestState::LoadingCancelled {
                    request,
                    start_time,
                    end_time,
                    hooks,
                }
            }
            state => {
                warn!(request = ?state, "Cannot cancel request");
                state
            }
        })
    }

    /// Load a request from the database by ID. If already present in the store,
    /// do *not* update it. Only go to the DB if it's missing. Return the loaded
    /// request. Return `None` only if the ID is not present in the store *or*
    /// the DB.
    pub fn load(
        &mut self,
        id: RequestId,
    ) -> anyhow::Result<Option<&RequestState>> {
        let request = match self.requests.entry(id) {
            Entry::Occupied(entry) => Some(entry.into_mut()),
            Entry::Vacant(entry) => {
                self.database.get_exchange(id)?.map(|exchange| {
                    entry.insert(RequestState::new_response(exchange))
                })
            }
        };
        Ok(request.map(|r| &*r))
    }

    /// Load the latest (by start time) _completed_ request for a specific
    /// profile+recipe combo
    pub fn load_latest_exchange(
        &mut self,
        profile_id: Option<&ProfileId>,
        recipe_id: &RecipeId,
    ) -> anyhow::Result<Option<&Exchange>> {
        self.cache_latest_exchange(profile_id, recipe_id)?;

        // Now that the know the most recent _persisted_ exchange is cached,
        // find the most recent in the store. This will include unpersisted
        // exchanges as well

        Ok(self
            .requests
            .values()
            .filter_map(|state| match state {
                RequestState::Response { exchange, .. }
                    if profile_id == state.profile_id()
                        && state.recipe_id() == recipe_id =>
                {
                    Some(exchange)
                }
                _ => None,
            })
            .max_by_key(|exchange| exchange.start_time))
    }

    /// Load the most recent matching exchange from the DB and cache it here
    fn cache_latest_exchange(
        &mut self,
        profile_id: Option<&ProfileId>,
        recipe_id: &RecipeId,
    ) -> anyhow::Result<()> {
        let exchange = self
            .database
            .get_latest_request(profile_id.into(), recipe_id)?;
        if let Some(exchange) = exchange {
            // Cache this record if it isn't already
            self.requests
                .entry(exchange.id)
                .or_insert(RequestState::new_response(exchange));
        }
        Ok(())
    }

    /// Load all historical requests for a recipe+profile, then return the
    /// *entire* set of requests, including in-progress ones. Returned requests
    /// are just summaries, not the full request. This is intended for list
    /// views, so we don't need to load the entire request/response for each
    /// one. Results are sorted by request *start* time, descending.
    pub fn load_summaries<'a>(
        &'a self,
        profile_id: Option<&'a ProfileId>,
        recipe_id: &'a RecipeId,
    ) -> anyhow::Result<impl 'a + Iterator<Item = RequestStateSummary>> {
        // Load summaries from the DB. We do *not* want to insert these into the
        // store, because they don't include request/response data
        let loaded = self
            .database
            .get_recipe_exchange_summaries(profile_id.into(), recipe_id)?;

        // Find what we have in memory already
        let iter = self
            .requests
            .values()
            .filter(move |state| {
                state.profile_id() == profile_id
                    && state.recipe_id() == recipe_id
            })
            .map(RequestStateSummary::from)
            // Add what we loaded from the DB
            .chain(loaded.into_iter().map(RequestStateSummary::Response))
            // Sort descending
            .sorted_by_key(RequestStateSummary::start_time)
            .rev()
            // De-duplicate double-loaded requests
            .unique_by(RequestStateSummary::id);
        Ok(iter)
    }

    /// Is the given request building, running hooks, or loading, and does it
    /// have an abort handle? Triggered requests (nested within another
    /// request's render) cannot be cancelled independently.
    pub fn can_cancel(&self, id: RequestId) -> bool {
        matches!(
            self.get(id),
            Some(
                RequestState::Building {
                    cancel_token: Some(_),
                    ..
                } | RequestState::HookRunning {
                    cancel_token: Some(_),
                    ..
                } | RequestState::AfterCompleteRunning {
                    cancel_token: Some(_),
                    ..
                } | RequestState::Loading {
                    cancel_token: Some(_),
                    ..
                } | RequestState::AfterResponseRunning {
                    cancel_token: Some(_),
                    ..
                }
            )
        )
    }

    /// Delete all requests for a specific recipe+profile combo. Return the
    /// IDs of the deleted requests
    pub fn delete_recipe_requests(
        &mut self,
        profile_filter: ProfileFilter,
        recipe_id: &RecipeId,
    ) -> Result<Vec<RequestId>, DatabaseError> {
        self.requests.retain(|_, state| {
            // Keep items that _don't_ match
            !(state.recipe_id() == recipe_id
                && profile_filter.matches(state.profile_id()))
        });
        self.database
            .delete_recipe_requests(profile_filter, recipe_id)
    }

    /// Delete a single request from the store _and_ the database
    pub fn delete_request(&mut self, id: RequestId) -> anyhow::Result<()> {
        self.requests.remove(&id);
        self.database.delete_request(id)?;
        Ok(())
    }

    /// Replace a request state in the store with new state, by mapping it
    /// through a function. This assumes the request state is supposed to be in
    /// the state, so it logs a message if it isn't (panics in debug mode). This
    /// should be used for all state updates whether or not you need the
    /// previous state. This will help catch bugs in debug mode.
    fn replace(
        &mut self,
        id: RequestId,
        f: impl FnOnce(RequestState) -> RequestState,
    ) -> &RequestState {
        // Remove the existing value, map it, then reinsert. We need to remove
        // the value first so we can pass ownership to the fn
        if let Some(state) = self.requests.remove(&id) {
            self.requests.insert(id, f(state));
            &self.requests[&id]
        } else {
            // This indicates a logic error somewhere. Ideally we could just log
            // it instead of crashing, but we need to return a value
            panic!("Cannot replace request {id}: not in store");
        }
    }
}

/// An [HttpProvider] that uses the request store (and by extension the
/// database) to access and persist HTTP requests. This defers operations on the
/// request store through the message pipeline, because we can't have direct
/// access to the request store from a template rendering task. We could solve
/// this with `Rc<RefCell>` instead, but that ends up polluting the request
/// store type signatures a lot. This is self-contained with minimal perf impact
#[derive(Debug)]
pub struct TuiHttpProvider {
    /// For to making more requests with
    http_engine: HttpEngine,
    messages_tx: MessageSender,
    /// Database to persist triggered requests to. `None` if persistence is
    /// disabled globally.
    persist_to: Option<CollectionDatabase>,
    /// Are we rendering request previews, or the real deal? This controls
    /// whether we'll send triggered requests or not
    preview: bool,
    collection_root: PathBuf,
}

impl TuiHttpProvider {
    pub fn new(
        http_engine: HttpEngine,
        messages_tx: MessageSender,
        persist_to: Option<CollectionDatabase>,
        preview: bool,
        collection_root: PathBuf,
    ) -> Self {
        Self {
            http_engine,
            messages_tx,
            persist_to,
            preview,
            collection_root,
        }
    }
}

#[async_trait(?Send)]
impl HttpProvider for TuiHttpProvider {
    async fn get_latest_request(
        &self,
        profile_id: Option<&ProfileId>,
        recipe_id: &RecipeId,
    ) -> Result<Option<Exchange>, StoredRequestError> {
        // Defer the fetch into a message because we can't access the request
        // store from another task
        let (tx, rx) = oneshot::channel();
        self.messages_tx.send(Message::HttpGetLatest {
            profile_id: profile_id.cloned(),
            recipe_id: recipe_id.clone(),
            channel: tx.into(),
        });
        rx.await.map_err(StoredRequestError::new)
    }

    async fn send_request(
        &self,
        seed: RequestSeed,
        template_context: &TemplateContext,
    ) -> Result<Exchange, TriggeredRequestError> {
        if self.preview {
            // Previews shouldn't have side effects
            return Err(TriggeredRequestError::NotAllowed);
        }

        // We'll report start updates back to the main loop as we go, so the
        // chained request is visible in the UI. This isn't strictly
        // necessary, but it's easy and keeps the UI in sync with the
        // underlying state
        let request_id = seed.id;
        let profile_id = template_context.selected_profile.clone();
        let recipe_id = seed.recipe_id.clone();
        let hooks = template_context
            .collection
            .recipes
            .get_recipe(&recipe_id)
            .map(|recipe| recipe.hooks.clone())
            .unwrap_or_default();
        // Check if persistence is enabled for the triggered recipe
        let persist_recipe = template_context
            .collection
            .recipes
            .get_recipe(&recipe_id)
            .is_some_and(|recipe| recipe.persist);
        let persist_to = if persist_recipe {
            self.persist_to.clone()
        } else {
            None
        };

        self.messages_tx.send(HttpMessage::Triggered {
            request_id,
            profile_id,
            recipe_id,
        });

        let ticket = self
            .http_engine
            .build(seed, template_context)
            .await
            .map_err(Arc::new)
            .inspect_err(|error| {
                // Report error to the TUI
                self.messages_tx
                    .send(HttpMessage::BuildError(Arc::clone(error)));
            })?;

        struct TuiHookReporter {
            messages_tx: MessageSender,
        }
        impl HookLifecycleReporter for TuiHookReporter {
            fn on_before_send_running(&self, request: &Arc<RequestRecord>) {
                self.messages_tx
                    .send(HttpMessage::HookRunning(Arc::clone(request)));
            }
            fn on_hook_update(
                &self,
                request_id: RequestId,
                execution: HookExecution,
            ) {
                self.messages_tx.send(HttpMessage::HookUpdate {
                    request_id,
                    execution,
                });
            }
            fn on_hook_failed(
                &self,
                request_id: RequestId,
                hooks: HookRuns,
                error: String,
            ) {
                self.messages_tx.send(HttpMessage::HookFailed {
                    request_id,
                    hooks,
                    error,
                });
            }
            fn on_loading(&self, request: &Arc<RequestRecord>) {
                self.messages_tx
                    .send(HttpMessage::Loading(Arc::clone(request)));
            }
            fn on_after_response_running(
                &self,
                exchange: Exchange,
                hooks: HookRuns,
                cancel_token: Option<CancellationToken>,
            ) {
                self.messages_tx.send(HttpMessage::AfterResponseRunning {
                    exchange,
                    hooks,
                    cancel_token,
                });
            }
            fn on_after_response_finished(
                &self,
                request_id: RequestId,
                hooks: HookRuns,
            ) {
                self.messages_tx.send(HttpMessage::AfterResponseFinished {
                    request_id,
                    hooks,
                });
            }
            fn on_after_response_hook_failed(
                &self,
                request_id: RequestId,
                hooks: HookRuns,
                error: String,
            ) {
                self.messages_tx.send(HttpMessage::AfterResponseHookFailed {
                    request_id,
                    hooks,
                    error,
                });
            }
            fn on_after_complete_running(
                &self,
                request_id: RequestId,
                hooks: HookRuns,
                cancel_token: Option<CancellationToken>,
            ) {
                self.messages_tx.send(HttpMessage::AfterCompleteRunning {
                    request_id,
                    hooks,
                    cancel_token,
                });
            }
            fn on_after_complete_finished(
                &self,
                request_id: RequestId,
                hooks: HookRuns,
            ) {
                self.messages_tx.send(HttpMessage::AfterCompleteFinished {
                    request_id,
                    hooks,
                });
            }
            fn on_complete(&self, result: Result<Exchange, Arc<RequestError>>) {
                self.messages_tx.send(HttpMessage::Complete(result));
            }
        }

        let reporter = TuiHookReporter {
            messages_tx: self.messages_tx.clone(),
        };
        let cancel = CancellationToken::new();
        let outcome = execute_request_with_hooks(
            ticket,
            &hooks,
            &self.collection_root,
            &cancel,
            persist_to,
            &reporter,
        )
        .await;

        match outcome {
            HookedRequestOutcome::Success(exchange) => Ok(exchange),
            HookedRequestOutcome::RequestError { error, .. } => {
                Err(TriggeredRequestError::Send(error))
            }
            HookedRequestOutcome::BeforeSendBlocked { error, .. } => {
                Err(TriggeredRequestError::Hook(error))
            }
            HookedRequestOutcome::Cancelled { .. } => Err(
                TriggeredRequestError::Hook("Hook execution cancelled".into()),
            ),
            HookedRequestOutcome::AfterResponseHookFailed {
                exchange, ..
            } => {
                // The HTTP response was received; treat as success for the
                // caller but the hook failure is visible in UI/history.
                Ok(exchange)
            }
        }
    }
}

/// State of an HTTP response, which can be in various states of
/// completion/failure. Each request *recipe* should have one request state
/// stored in the view at a time.
#[derive(Debug)]
#[cfg_attr(test, derive(derive_more::PartialEq))]
pub enum RequestState {
    /// The request is being built. Typically this is very fast, but can be
    /// slow if a chain source takes a while.
    Building {
        id: RequestId,
        start_time: DateTime<Utc>,
        profile_id: Option<ProfileId>,
        recipe_id: RecipeId,
        /// A token to cancel the task running the request.`None` for triggered
        /// requests, because they don't run at the root of a task and
        /// therefore can't be cancelled independently.
        #[cfg_attr(test, partial_eq(skip))]
        cancel_token: Option<CancellationToken>,
    },

    /// User cancelled the request mid-build. We don't have the request here
    /// because the build never finished.
    BuildCancelled {
        id: RequestId,
        recipe_id: RecipeId,
        profile_id: Option<ProfileId>,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },

    /// Something went wrong during the build :(
    BuildError { error: Arc<RequestBuildError> },

    /// Built request is executing before-send hooks
    HookRunning {
        request: Arc<RequestRecord>,
        start_time: DateTime<Utc>,
        hooks: HookRuns,
        #[cfg_attr(test, partial_eq(skip))]
        cancel_token: Option<CancellationToken>,
    },

    /// User cancelled the request while hooks were running
    HookCancelled {
        request: Arc<RequestRecord>,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
        hooks: HookRuns,
    },

    /// A before-send hook failed and aborted the request
    HookFailed {
        request: Arc<RequestRecord>,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
        hooks: HookRuns,
        error: String,
    },

    /// After-complete hooks are running. The original terminal outcome is
    /// preserved and must not be overwritten by after_complete hook failures.
    AfterCompleteRunning {
        request: Arc<RequestRecord>,
        start_time: DateTime<Utc>,
        hooks: HookRuns,
        outcome: Box<RequestState>,
        #[cfg_attr(test, partial_eq(skip))]
        cancel_token: Option<CancellationToken>,
    },

    /// Request is in flight, or is *about* to be sent.
    Loading {
        /// This needs an Arc so the success/failure state can maintain a
        /// pointer to the request as well
        request: Arc<RequestRecord>,
        start_time: DateTime<Utc>,
        hooks: HookRuns,
        /// A handle to abort the task running the request. Used to cancel the
        /// request. `None` for triggered requests, because they don't run at
        /// the root of a task and therefore can't be aborted independently.
        #[cfg_attr(test, partial_eq(skip))]
        cancel_token: Option<CancellationToken>,
    },

    /// User cancelled the request mid-flight. The request was successfully
    /// built and sent, but cancelled before we got a response.
    LoadingCancelled {
        request: Arc<RequestRecord>,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
        hooks: HookRuns,
    },

    /// Response received; after_response hooks are holding finalization while
    /// the user can inspect the response.
    AfterResponseRunning {
        exchange: Exchange,
        hooks: HookRuns,
        #[cfg_attr(test, partial_eq(skip))]
        cancel_token: Option<CancellationToken>,
    },

    /// An after_response hook failed or was cancelled. The response remains
    /// inspectable/persisted, but the exchange is not a clean success.
    AfterResponseHookFailed {
        exchange: Exchange,
        end_time: DateTime<Utc>,
        hooks: HookRuns,
        error: String,
    },

    /// A resolved HTTP response, with all content loaded and ready to be
    /// displayed. This does *not necessarily* have a 2xx/3xx status code, any
    /// received response is considered a "success".
    Response { exchange: Exchange, hooks: HookRuns },

    /// Error occurred sending the request or receiving the response.
    RequestError {
        /// This needs an `Arc` so it can be shared with the template engine in
        /// the case of triggered chained requests
        error: Arc<RequestError>,
        hooks: HookRuns,
    },
}

impl RequestState {
    /// Unique ID for this request, which will be retained throughout its life
    /// cycle
    pub fn id(&self) -> RequestId {
        match self {
            Self::Building { id, .. } | Self::BuildCancelled { id, .. } => *id,
            Self::BuildError { error, .. } => error.id,
            Self::HookRunning { request, .. }
            | Self::HookCancelled { request, .. }
            | Self::HookFailed { request, .. }
            | Self::AfterCompleteRunning { request, .. }
            | Self::Loading { request, .. }
            | Self::LoadingCancelled { request, .. } => request.id,
            Self::RequestError { error, .. } => error.request.id,
            Self::AfterResponseRunning { exchange, .. }
            | Self::AfterResponseHookFailed { exchange, .. }
            | Self::Response { exchange, .. } => exchange.id,
        }
    }

    /// The profile that the request was rendered from
    pub fn profile_id(&self) -> Option<&ProfileId> {
        match self {
            Self::Building { profile_id, .. }
            | Self::BuildCancelled { profile_id, .. } => profile_id.as_ref(),
            Self::BuildError { error } => error.profile_id.as_ref(),
            Self::HookRunning { request, .. }
            | Self::HookCancelled { request, .. }
            | Self::HookFailed { request, .. }
            | Self::AfterCompleteRunning { request, .. }
            | Self::Loading { request, .. }
            | Self::LoadingCancelled { request, .. } => {
                request.profile_id.as_ref()
            }
            Self::RequestError { error, .. } => {
                error.request.profile_id.as_ref()
            }
            Self::AfterResponseRunning { exchange, .. }
            | Self::AfterResponseHookFailed { exchange, .. }
            | Self::Response { exchange, .. } => {
                exchange.request.profile_id.as_ref()
            }
        }
    }

    /// The recipe that the request was rendered from
    pub fn recipe_id(&self) -> &RecipeId {
        match self {
            Self::Building { recipe_id, .. }
            | Self::BuildCancelled { recipe_id, .. } => recipe_id,
            Self::BuildError { error } => &error.recipe_id,
            Self::HookRunning { request, .. }
            | Self::HookCancelled { request, .. }
            | Self::HookFailed { request, .. }
            | Self::AfterCompleteRunning { request, .. }
            | Self::Loading { request, .. }
            | Self::LoadingCancelled { request, .. } => &request.recipe_id,
            Self::RequestError { error, .. } => &error.request.recipe_id,
            Self::AfterResponseRunning { exchange, .. }
            | Self::AfterResponseHookFailed { exchange, .. }
            | Self::Response { exchange, .. } => &exchange.request.recipe_id,
        }
    }

    /// Get the built request. Return `None` if the record doesn't have a
    /// request because the build is in progress, failed, or cancelled
    pub fn request(&self) -> Option<&Arc<RequestRecord>> {
        match self {
            RequestState::Building { .. }
            | RequestState::BuildCancelled { .. }
            | RequestState::BuildError { .. } => None,
            RequestState::HookRunning { request, .. }
            | RequestState::HookCancelled { request, .. }
            | RequestState::HookFailed { request, .. }
            | RequestState::AfterCompleteRunning { request, .. }
            | RequestState::Loading { request, .. }
            | RequestState::LoadingCancelled { request, .. } => Some(request),
            RequestState::AfterResponseRunning { exchange, .. }
            | RequestState::AfterResponseHookFailed { exchange, .. }
            | RequestState::Response { exchange, .. } => {
                Some(&exchange.request)
            }
            RequestState::RequestError { error, .. } => Some(&error.request),
        }
    }

    /// Get hook executions for this request, if any hooks have run or are
    /// running.
    pub fn hooks(&self) -> Option<&HookRuns> {
        match self {
            Self::HookRunning { hooks, .. }
            | Self::HookCancelled { hooks, .. }
            | Self::HookFailed { hooks, .. }
            | Self::AfterCompleteRunning { hooks, .. }
            | Self::Loading { hooks, .. }
            | Self::LoadingCancelled { hooks, .. }
            | Self::AfterResponseRunning { hooks, .. }
            | Self::AfterResponseHookFailed { hooks, .. }
            | Self::Response { hooks, .. }
            | Self::RequestError { hooks, .. } => Some(hooks),
            Self::Building { .. }
            | Self::BuildCancelled { .. }
            | Self::BuildError { .. } => None,
        }
    }

    /// Replace hook executions on states that carry them.
    pub fn set_hooks(&mut self, new_hooks: HookRuns) {
        match self {
            Self::HookRunning { hooks, .. }
            | Self::HookCancelled { hooks, .. }
            | Self::HookFailed { hooks, .. }
            | Self::AfterCompleteRunning { hooks, .. }
            | Self::Loading { hooks, .. }
            | Self::LoadingCancelled { hooks, .. }
            | Self::AfterResponseRunning { hooks, .. }
            | Self::AfterResponseHookFailed { hooks, .. }
            | Self::Response { hooks, .. }
            | Self::RequestError { hooks, .. } => *hooks = new_hooks,
            Self::Building { .. }
            | Self::BuildCancelled { .. }
            | Self::BuildError { .. } => {}
        }
    }

    /// Get metadata about a request.
    pub fn request_metadata(&self) -> RequestMetadata {
        match self {
            // In-progress states
            Self::Building { start_time, .. }
            | Self::HookRunning { start_time, .. }
            | Self::AfterCompleteRunning { start_time, .. }
            | Self::Loading { start_time, .. } => RequestMetadata {
                start_time: *start_time,
                end_time: None,
            },
            Self::AfterResponseRunning { exchange, .. } => RequestMetadata {
                start_time: exchange.start_time,
                end_time: None,
            },

            // Error states
            Self::BuildCancelled {
                start_time,
                end_time,
                ..
            }
            | Self::HookCancelled {
                start_time,
                end_time,
                ..
            }
            | Self::HookFailed {
                start_time,
                end_time,
                ..
            }
            | Self::LoadingCancelled {
                start_time,
                end_time,
                ..
            } => RequestMetadata {
                start_time: *start_time,
                end_time: Some(*end_time),
            },
            Self::AfterResponseHookFailed {
                exchange, end_time, ..
            } => RequestMetadata {
                start_time: exchange.start_time,
                end_time: Some(*end_time),
            },
            Self::BuildError { error } => RequestMetadata {
                start_time: error.start_time,
                end_time: Some(error.end_time),
            },
            Self::RequestError { error, .. } => RequestMetadata {
                start_time: error.start_time,
                end_time: Some(error.end_time),
            },

            // Completed
            Self::Response { exchange, .. } => RequestMetadata {
                start_time: exchange.start_time,
                end_time: Some(exchange.end_time),
            },
        }
    }

    /// Get metadata about the response. Return `None` if the response hasn't
    /// been received, or the request failed.
    pub fn response_metadata(&self) -> Option<ResponseMetadata> {
        match self {
            RequestState::AfterResponseRunning { exchange, .. }
            | RequestState::AfterResponseHookFailed { exchange, .. }
            | RequestState::Response { exchange, .. } => {
                Some(ResponseMetadata {
                    status: exchange.response.status,
                    size: exchange.response.body.size(),
                })
            }
            RequestState::AfterCompleteRunning { outcome, .. } => {
                outcome.response_metadata()
            }
            _ => None,
        }
    }

    /// Create a request state from a completed response
    fn new_response(exchange: Exchange) -> Self {
        Self::Response {
            hooks: exchange.hooks.clone(),
            exchange,
        }
    }
}

/// Metadata derived from a request. The request can be in progress, completed,
/// or failed.
#[derive(Debug)]
pub struct RequestMetadata {
    /// When was the request launched?
    pub start_time: DateTime<Utc>,
    /// When did the request end? This could be when the response came back, or
    /// the request failed/was cancelled. `None` if still loading.
    pub end_time: Option<DateTime<Utc>>,
}

impl RequestMetadata {
    /// Elapsed time for this request. If pending, this is a running total.
    /// Otherwise end time - start time.
    pub fn duration(&self) -> TimeDelta {
        let end_time = self.end_time.unwrap_or_else(Utc::now);
        end_time - self.start_time
    }
}

/// Metadata derived from a response. This is only available for requests that
/// have completed successfully.
#[derive(Copy, Clone, Debug)]
pub struct ResponseMetadata {
    pub status: StatusCode,
    /// Size of the response *body*
    pub size: usize,
}

/// A simplified version of [RequestState], which only stores metadata. This is
/// useful when you want to show a list of requests and don't need the entire
/// request/response data for each one.
#[derive(Debug, PartialEq)]
pub enum RequestStateSummary {
    Building {
        id: RequestId,
        start_time: DateTime<Utc>,
    },
    BuildCancelled {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
    BuildError {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
    HookRunning {
        id: RequestId,
        start_time: DateTime<Utc>,
    },
    HookCancelled {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
    HookFailed {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
    AfterCompleteRunning {
        id: RequestId,
        start_time: DateTime<Utc>,
    },
    Loading {
        id: RequestId,
        start_time: DateTime<Utc>,
    },
    LoadingCancelled {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
    AfterResponseRunning {
        id: RequestId,
        start_time: DateTime<Utc>,
    },
    AfterResponseHookFailed {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
    Response(ExchangeSummary),
    RequestError {
        id: RequestId,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
    },
}

impl RequestStateSummary {
    pub fn id(&self) -> RequestId {
        match self {
            Self::Building { id, .. }
            | Self::BuildCancelled { id, .. }
            | Self::BuildError { id, .. }
            | Self::HookRunning { id, .. }
            | Self::HookCancelled { id, .. }
            | Self::HookFailed { id, .. }
            | Self::AfterCompleteRunning { id, .. }
            | Self::Loading { id, .. }
            | Self::LoadingCancelled { id, .. }
            | Self::AfterResponseRunning { id, .. }
            | Self::AfterResponseHookFailed { id, .. }
            | Self::RequestError { id, .. } => *id,
            Self::Response(exchange) => exchange.id,
        }
    }

    /// Get the start time of the request state. For in-flight or completed
    /// requests, this is when it *started*.
    pub fn start_time(&self) -> DateTime<Utc> {
        match self {
            Self::Building { start_time, .. }
            | Self::BuildCancelled { start_time, .. }
            | Self::BuildError { start_time, .. }
            | Self::HookRunning { start_time, .. }
            | Self::HookCancelled { start_time, .. }
            | Self::HookFailed { start_time, .. }
            | Self::AfterCompleteRunning { start_time, .. }
            | Self::Loading { start_time, .. }
            | Self::LoadingCancelled { start_time, .. }
            | Self::AfterResponseRunning { start_time, .. }
            | Self::AfterResponseHookFailed { start_time, .. }
            | Self::RequestError { start_time, .. } => *start_time,
            Self::Response(exchange) => exchange.start_time,
        }
    }

    /// Elapsed time for the active request. If pending, this is a running
    /// total. Otherwise end time - start time.
    pub fn duration(&self) -> TimeDelta {
        match self {
            // In-progress states
            Self::Building { start_time, .. }
            | Self::HookRunning { start_time, .. }
            | Self::AfterCompleteRunning { start_time, .. }
            | Self::Loading { start_time, .. }
            | Self::AfterResponseRunning { start_time, .. } => {
                Utc::now() - start_time
            }

            // Error states
            Self::BuildCancelled {
                start_time,
                end_time,
                ..
            }
            | Self::BuildError {
                start_time,
                end_time,
                ..
            }
            | Self::HookCancelled {
                start_time,
                end_time,
                ..
            }
            | Self::HookFailed {
                start_time,
                end_time,
                ..
            }
            | Self::LoadingCancelled {
                start_time,
                end_time,
                ..
            }
            | Self::AfterResponseHookFailed {
                start_time,
                end_time,
                ..
            }
            | Self::RequestError {
                start_time,
                end_time,
                ..
            } => *end_time - *start_time,

            // Completed
            Self::Response(exchange) => exchange.end_time - exchange.start_time,
        }
    }
}

impl From<&RequestState> for RequestStateSummary {
    fn from(state: &RequestState) -> Self {
        match state {
            RequestState::Building { id, start_time, .. } => Self::Building {
                id: *id,
                start_time: *start_time,
            },
            RequestState::BuildCancelled {
                id,
                start_time,
                end_time,
                ..
            } => Self::BuildCancelled {
                id: *id,
                start_time: *start_time,
                end_time: *end_time,
            },
            RequestState::BuildError { error } => Self::BuildError {
                id: error.id,
                start_time: error.start_time,
                end_time: error.end_time,
            },
            RequestState::HookRunning {
                request,
                start_time,
                ..
            } => Self::HookRunning {
                id: request.id,
                start_time: *start_time,
            },
            RequestState::HookCancelled {
                request,
                start_time,
                end_time,
                ..
            } => Self::HookCancelled {
                id: request.id,
                start_time: *start_time,
                end_time: *end_time,
            },
            RequestState::HookFailed {
                request,
                start_time,
                end_time,
                ..
            } => Self::HookFailed {
                id: request.id,
                start_time: *start_time,
                end_time: *end_time,
            },
            RequestState::AfterCompleteRunning {
                request,
                start_time,
                ..
            } => Self::AfterCompleteRunning {
                id: request.id,
                start_time: *start_time,
            },
            RequestState::Loading {
                request,
                start_time,
                ..
            } => Self::Loading {
                id: request.id,
                start_time: *start_time,
            },
            RequestState::LoadingCancelled {
                request,
                start_time,
                end_time,
                ..
            } => Self::LoadingCancelled {
                id: request.id,
                start_time: *start_time,
                end_time: *end_time,
            },
            RequestState::AfterResponseRunning { exchange, .. } => {
                Self::AfterResponseRunning {
                    id: exchange.id,
                    start_time: exchange.start_time,
                }
            }
            RequestState::AfterResponseHookFailed {
                exchange,
                end_time,
                ..
            } => Self::AfterResponseHookFailed {
                id: exchange.id,
                start_time: exchange.start_time,
                end_time: *end_time,
            },
            RequestState::Response { exchange, .. } => {
                Self::Response(exchange.summary())
            }
            RequestState::RequestError { error, .. } => Self::RequestError {
                id: error.request.id,
                start_time: error.start_time,
                end_time: error.end_time,
            },
        }
    }
}
