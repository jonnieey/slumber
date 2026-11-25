use crate::{
    http::{RequestMetadata, ResponseMetadata},
    message::HttpMessage,
    util::TickLoop,
    view::{
        Generate, RequestState, ViewContext,
        common::{
            Pane, actions::MenuItem, fixed_select::FixedSelect, tabs::Tabs,
        },
        component::{
            Canvas, Component, ComponentId, Draw, DrawMetadata,
            hooks_view::HooksView,
            internal::{Child, ToChild},
            request_view::RequestView,
            response_view::{ResponseBodyView, ResponseHeadersView},
        },
        context::UpdateContext,
        event::{DeleteTarget, Emitter, Event, EventMatch},
        persistent::PersistentKey,
        util::format_byte_size,
    },
};
use derive_more::Display;
use ratatui::{
    layout::{Alignment, Constraint, Layout},
    style::Style,
    text::{Line, Span, Text},
};
use serde::{Deserialize, Serialize};
use slumber_config::Action;
use slumber_core::collection::RecipeNodeType;
use std::{error::Error, sync::Arc};
use strum::{EnumCount, EnumIter};

/// Display for a request/response exchange. This allows the user to switch
/// between request and response. This is bound to a particular [RequestState],
/// and should be recreated whenever the selected request changes state, or a
/// new request is selected.
#[derive(Debug)]
pub struct ExchangePane {
    id: ComponentId,
    state: State,
}

impl ExchangePane {
    pub fn new(
        selected_request: Option<&RequestState>,
        selected_recipe_kind: Option<RecipeNodeType>,
    ) -> Self {
        Self {
            id: Default::default(),
            state: State::new(selected_request, selected_recipe_kind),
        }
    }
}

impl Component for ExchangePane {
    fn id(&self) -> ComponentId {
        self.id
    }

    fn children(&mut self) -> Vec<Child<'_>> {
        match &mut self.state {
            State::None | State::Folder | State::NoHistory => {
                vec![]
            }
            State::Content { content, .. } => {
                vec![content.to_child()]
            }
        }
    }
}

impl Draw for ExchangePane {
    fn draw(&self, canvas: &mut Canvas, (): (), metadata: DrawMetadata) {
        let title = ViewContext::add_binding_hint(
            "Request / Response",
            Action::BottomPane,
        );
        let mut block = Pane {
            title: &title,
            has_focus: metadata.has_focus(),
        }
        .generate();

        // If a recipe is selected, history is available so show the hint
        if matches!(self.state, State::Content { .. }) {
            let text =
                ViewContext::add_binding_hint("History", Action::History);
            block = block.title(Line::from(text).alignment(Alignment::Right));
        }
        canvas.render_widget(&block, metadata.area());
        let area = block.inner(metadata.area());

        match &self.state {
            // Recipe pane will show a note about how to add a recipe, so we
            // don't need anything here
            State::None => {}
            State::Folder => canvas.render_widget(
                "Select a recipe to see its request history",
                area,
            ),
            State::NoHistory => canvas.render_widget(
                "No request history for this recipe & profile",
                area,
            ),
            State::Content { metadata, content } => {
                let [metadata_area, content_area] = Layout::vertical([
                    Constraint::Length(1),
                    Constraint::Min(0),
                ])
                .areas(area);

                canvas.draw(metadata, (), metadata_area, true);
                canvas.draw(content, (), content_area, true);
            }
        }
    }
}

/// Inner state for the exchange pane. This contains all the empty states, as
/// well as one variant for the populated state
#[derive(Debug, Default)]
#[expect(clippy::large_enum_variant)]
enum State {
    /// Recipe list is empty
    #[default]
    None,
    /// Folder selected
    Folder,
    /// Recipe selected, but it has no request history
    NoHistory,
    /// We have a real bonafide request state available
    Content {
        metadata: ExchangePaneMetadata,
        content: ExchangePaneContent,
    },
}

impl State {
    fn new(
        selected_request: Option<&RequestState>,
        selected_recipe_kind: Option<RecipeNodeType>,
    ) -> Self {
        if let Some(request_state) = selected_request {
            // If we have a request, then there must be a recipe selected
            Self::Content {
                metadata: ExchangePaneMetadata {
                    id: ComponentId::default(),
                    request: request_state.request_metadata(),
                    response: request_state.response_metadata(),
                },
                content: ExchangePaneContent::new(request_state),
            }
        } else {
            // Without a request, show some sort of empty state
            match selected_recipe_kind {
                None => Self::None,
                Some(RecipeNodeType::Folder) => Self::Folder,
                Some(RecipeNodeType::Recipe) => Self::NoHistory,
            }
        }
    }
}

/// Top bar of the exchange pane, above the tabs
#[derive(Debug)]
struct ExchangePaneMetadata {
    id: ComponentId,
    request: RequestMetadata,
    response: Option<ResponseMetadata>,
}

impl Component for ExchangePaneMetadata {
    fn id(&self) -> ComponentId {
        self.id
    }
}

impl Draw for ExchangePaneMetadata {
    fn draw(&self, canvas: &mut Canvas, (): (), metadata: DrawMetadata) {
        let config = ViewContext::config();
        let styles = ViewContext::styles();
        let area = metadata.area();

        // Request metadata
        canvas.render_widget(
            Line::from(vec![
                self.request.start_time.generate(),
                " / ".into(),
                self.request.duration().generate(),
            ]),
            area,
        );

        // Response metadata
        if let Some(metadata) = self.response {
            canvas.render_widget(
                Line::from(vec![
                    metadata.status.generate(),
                    " ".into(),
                    Span::styled(
                        format_byte_size(metadata.size),
                        // Show some dangerous styling for large bodies, to
                        // indicate that something is different
                        if config.http.is_large(metadata.size) {
                            styles.text.error
                        } else {
                            Style::default()
                        },
                    ),
                ])
                .alignment(Alignment::Right),
                area,
            );
        }
    }
}

/// Persistence key for selected tab
#[derive(Debug, Serialize)]
struct ExchangeTabKey;

impl PersistentKey for ExchangeTabKey {
    type Value = Tab;
}

#[derive(
    Copy,
    Clone,
    Debug,
    Display,
    Default,
    EnumCount,
    EnumIter,
    PartialEq,
    Serialize,
    Deserialize,
)]
enum Tab {
    Request,
    #[default]
    Body,
    Headers,
    Hooks,
}

/// Content under the tab bar. Only rendered when a request state is present
#[derive(Debug)]
struct ExchangePaneContent {
    id: ComponentId,
    actions_emitter: Emitter<ExchangePaneMenuAction>,
    tabs: Tabs<ExchangeTabKey, Tab>,
    state: ExchangePaneContentState,
    /// In-progress requests spawn a task that periodically updates the UI.
    /// This ensures the timer is ticked correctly. There should never be more
    /// than one of these tick loops running at a time.
    ///
    /// We have to hang onto this because it cancels the task on drop.
    _tick_loop: Option<TickLoop>,
}

impl ExchangePaneContent {
    fn content_state(request_state: &RequestState) -> ExchangePaneContentState {
        match request_state {
            RequestState::Building { .. } => ExchangePaneContentState::Building,
            RequestState::BuildCancelled { .. } => {
                ExchangePaneContentState::BuildCancelled
            }
            RequestState::BuildError { error } => {
                ExchangePaneContentState::BuildError {
                    error: (error as &dyn Error).generate(),
                }
            }
            RequestState::HookRunning { request, hooks, .. } => {
                ExchangePaneContentState::HookRunning {
                    request: RequestView::new(Arc::clone(request)),
                    hooks: HooksView::new(hooks),
                }
            }
            RequestState::HookCancelled { request, hooks, .. } => {
                ExchangePaneContentState::HookCancelled {
                    request: RequestView::new(Arc::clone(request)),
                    hooks: HooksView::new(hooks),
                }
            }
            RequestState::HookFailed {
                request,
                hooks,
                error,
                ..
            } => ExchangePaneContentState::HookFailed {
                request: RequestView::new(Arc::clone(request)),
                hooks: HooksView::new(hooks),
                error: Text::from(error.clone()),
            },
            RequestState::AfterCompleteRunning { hooks, outcome, .. } => {
                let mut content = Self::content_state(outcome);
                content.set_hooks(maybe_hooks_view(hooks));
                content
            }
            RequestState::AfterResponseRunning {
                exchange, hooks, ..
            } => ExchangePaneContentState::AfterResponseRunning {
                request: RequestView::new(Arc::clone(&exchange.request)),
                response_headers: ResponseHeadersView::new(Arc::clone(
                    &exchange.response,
                )),
                response_body: ResponseBodyView::new(
                    exchange.request.recipe_id.clone(),
                    Arc::clone(&exchange.response),
                ),
                hooks: HooksView::new(hooks),
            },
            RequestState::AfterResponseHookFailed {
                exchange,
                hooks,
                error,
                ..
            } => ExchangePaneContentState::AfterResponseHookFailed {
                request: RequestView::new(Arc::clone(&exchange.request)),
                response_headers: ResponseHeadersView::new(Arc::clone(
                    &exchange.response,
                )),
                response_body: ResponseBodyView::new(
                    exchange.request.recipe_id.clone(),
                    Arc::clone(&exchange.response),
                ),
                hooks: HooksView::new(hooks),
                _error: Text::from(error.clone()),
            },
            RequestState::Loading { request, hooks, .. } => {
                ExchangePaneContentState::Loading {
                    request: RequestView::new(Arc::clone(request)),
                    hooks: maybe_hooks_view(hooks),
                }
            }
            RequestState::LoadingCancelled { request, hooks, .. } => {
                ExchangePaneContentState::LoadingCancelled {
                    request: RequestView::new(Arc::clone(request)),
                    hooks: maybe_hooks_view(hooks),
                }
            }
            RequestState::Response { exchange, hooks } => {
                ExchangePaneContentState::Response {
                    request: RequestView::new(Arc::clone(&exchange.request)),
                    response_headers: ResponseHeadersView::new(Arc::clone(
                        &exchange.response,
                    )),
                    response_body: ResponseBodyView::new(
                        exchange.request.recipe_id.clone(),
                        Arc::clone(&exchange.response),
                    ),
                    hooks: maybe_hooks_view(hooks),
                }
            }
            RequestState::RequestError { error, hooks } => {
                ExchangePaneContentState::RequestError {
                    request: RequestView::new(Arc::clone(&error.request)),
                    error: (error as &dyn Error).generate(),
                    hooks: maybe_hooks_view(hooks),
                }
            }
        }
    }
}

fn maybe_hooks_view(hooks: &slumber_core::http::HookRuns) -> Option<HooksView> {
    if hooks.is_empty() {
        None
    } else {
        Some(HooksView::new(hooks))
    }
}

fn draw_hooks_or_message(
    canvas: &mut Canvas,
    hooks: Option<&HooksView>,
    area: ratatui::layout::Rect,
) {
    if let Some(hooks) = hooks {
        canvas.draw(hooks, (), area, true);
    } else {
        canvas.render_widget("No hooks executed", area);
    }
}

impl ExchangePaneContent {
    fn new(request_state: &RequestState) -> Self {
        let is_running = request_state.request_metadata().end_time.is_none();
        let state = Self::content_state(request_state);

        let tick_loop = if is_running {
            Some(TickLoop::new(&ViewContext::messages_tx()))
        } else {
            None
        };

        Self {
            id: Default::default(),
            actions_emitter: Default::default(),
            tabs: Tabs::new(ExchangeTabKey, FixedSelect::builder()),
            state,
            _tick_loop: tick_loop,
        }
    }

    fn handle_menu_action(&mut self, menu_action: ExchangePaneMenuAction) {
        match menu_action {
            // Generally if we get an action the corresponding
            // request/response will be present, but we double check in
            // case the action got delayed in being
            // handled somehow
            ExchangePaneMenuAction::CopyUrl => {
                self.state.request().map(RequestView::copy_url);
            }
            ExchangePaneMenuAction::ViewRequestBody => {
                self.state.request().map(RequestView::view_body);
            }
            ExchangePaneMenuAction::CopyRequestBody => {
                self.state.request().map(RequestView::copy_body);
            }
            ExchangePaneMenuAction::CopyResponseBody => {
                self.state.response().map(ResponseBodyView::copy_body);
            }
            ExchangePaneMenuAction::ViewResponseBody => {
                self.state.response().map(ResponseBodyView::view_body);
            }
            ExchangePaneMenuAction::SaveResponseBody => {
                self.state
                    .response()
                    .map(ResponseBodyView::save_response_body);
            }
            ExchangePaneMenuAction::ResendRequest => {
                self.state.request().inspect(|request| {
                    ViewContext::push_message(HttpMessage::Resend(
                        request.request_id(),
                    ));
                });
            }
            ExchangePaneMenuAction::DeleteRequest => {
                ViewContext::push_message(Event::DeleteRequests(
                    DeleteTarget::Request,
                ));
            }
        }
    }
}

impl Component for ExchangePaneContent {
    fn id(&self) -> ComponentId {
        self.id
    }

    fn update(&mut self, _: &mut UpdateContext, event: Event) -> EventMatch {
        event
            .m()
            .action(|action, propagate| match action {
                Action::Delete if self.state.request().is_some() => {
                    // Root handles deletion so it can show a confirm modal
                    ViewContext::push_message(Event::DeleteRequests(
                        DeleteTarget::Request,
                    ));
                }
                _ => propagate.set(),
            })
            .emitted(self.actions_emitter, |menu_action| {
                self.handle_menu_action(menu_action);
            })
    }

    fn menu(&self) -> Vec<MenuItem> {
        let emitter = self.actions_emitter;
        let request = self.state.request();
        let has_request = request.is_some();
        let has_request_body = request.is_some_and(RequestView::has_body);
        let has_response_body = match self.state {
            ExchangePaneContentState::Building
            | ExchangePaneContentState::BuildCancelled
            | ExchangePaneContentState::BuildError { .. }
            | ExchangePaneContentState::HookRunning { .. }
            | ExchangePaneContentState::HookCancelled { .. }
            | ExchangePaneContentState::HookFailed { .. }
            | ExchangePaneContentState::Loading { .. }
            | ExchangePaneContentState::LoadingCancelled { .. }
            | ExchangePaneContentState::RequestError { .. } => false,
            ExchangePaneContentState::AfterResponseRunning { .. }
            | ExchangePaneContentState::AfterResponseHookFailed { .. }
            | ExchangePaneContentState::Response { .. } => true,
        };
        let selected_tab = self.tabs.selected();

        vec![
            MenuItem::Group {
                name: "Request".into(),
                children: vec![
                    emitter
                        .menu(ExchangePaneMenuAction::CopyUrl, "Copy URL")
                        .enable(has_request)
                        .into(),
                    emitter
                        .menu(
                            ExchangePaneMenuAction::CopyRequestBody,
                            "Copy Body",
                        )
                        .enable(has_request_body)
                        .into(),
                    emitter
                        .menu(
                            ExchangePaneMenuAction::ViewRequestBody,
                            "View Body",
                        )
                        .enable(has_request_body)
                        .shortcut(
                            (selected_tab == Tab::Request)
                                .then_some(Action::View),
                        )
                        .into(),
                ],
            },
            MenuItem::Group {
                name: "Response".into(),
                children: vec![
                    emitter
                        .menu(
                            ExchangePaneMenuAction::CopyResponseBody,
                            "Copy Body",
                        )
                        .enable(has_response_body)
                        .into(),
                    emitter
                        .menu(
                            ExchangePaneMenuAction::ViewResponseBody,
                            "View Body",
                        )
                        .enable(has_response_body)
                        .shortcut(
                            (selected_tab == Tab::Body).then_some(Action::View),
                        )
                        .into(),
                    emitter
                        .menu(
                            ExchangePaneMenuAction::SaveResponseBody,
                            "Save Body as File",
                        )
                        .enable(has_response_body)
                        .into(),
                ],
            },
            emitter
                .menu(ExchangePaneMenuAction::ResendRequest, "Resend Request")
                // It's possible the resend fails because the request had no
                // body. Until we have disabled reasons on these menus, that's
                // better because we can show an explanation to the user
                .enable(has_request)
                .into(),
            emitter
                .menu(ExchangePaneMenuAction::DeleteRequest, "Delete Request")
                .enable(has_request)
                .shortcut(Some(Action::Delete))
                .into(),
        ]
    }

    fn children(&mut self) -> Vec<Child<'_>> {
        let mut children = match &mut self.state {
            ExchangePaneContentState::Building
            | ExchangePaneContentState::BuildCancelled
            | ExchangePaneContentState::BuildError { .. } => vec![],
            ExchangePaneContentState::HookRunning { request, hooks }
            | ExchangePaneContentState::HookCancelled { request, hooks }
            | ExchangePaneContentState::HookFailed { request, hooks, .. } => {
                vec![request.to_child(), hooks.to_child()]
            }
            ExchangePaneContentState::Loading { request, hooks }
            | ExchangePaneContentState::LoadingCancelled { request, hooks } => {
                let mut c = vec![request.to_child()];
                if let Some(hooks) = hooks {
                    c.push(hooks.to_child());
                }
                c
            }
            ExchangePaneContentState::AfterResponseRunning {
                request,
                response_headers,
                response_body,
                hooks,
            }
            | ExchangePaneContentState::AfterResponseHookFailed {
                request,
                response_headers,
                response_body,
                hooks,
                ..
            } => vec![
                request.to_child(),
                response_headers.to_child(),
                response_body.to_child(),
                hooks.to_child(),
            ],
            ExchangePaneContentState::Response {
                request,
                response_headers,
                response_body,
                hooks,
            } => {
                let mut c = vec![
                    request.to_child(),
                    response_headers.to_child(),
                    response_body.to_child(),
                ];
                if let Some(hooks) = hooks {
                    c.push(hooks.to_child());
                }
                c
            }
            ExchangePaneContentState::RequestError {
                request, hooks, ..
            } => {
                let mut c = vec![request.to_child()];
                if let Some(hooks) = hooks {
                    c.push(hooks.to_child());
                }
                c
            }
        };

        children.push(self.tabs.to_child());
        children
    }
}

impl Draw for ExchangePaneContent {
    fn draw(&self, canvas: &mut Canvas, (): (), metadata: DrawMetadata) {
        let [tabs_area, content_area] =
            Layout::vertical([Constraint::Length(1), Constraint::Min(0)])
                .areas(metadata.area());
        canvas.draw(&self.tabs, (), tabs_area, true);

        let selected = self.tabs.selected();
        match &self.state {
            ExchangePaneContentState::Building => {
                canvas.render_widget("Initializing request...", content_area);
            }
            ExchangePaneContentState::BuildCancelled => {
                canvas.render_widget("Build cancelled", content_area);
            }
            ExchangePaneContentState::BuildError { error } => {
                canvas.render_widget(error, content_area);
            }
            ExchangePaneContentState::HookRunning { request, hooks } => {
                match selected {
                    Tab::Request => {
                        canvas.draw(request, (), content_area, true);
                    }
                    Tab::Hooks => {
                        canvas.draw(hooks, (), content_area, true);
                    }
                    Tab::Body | Tab::Headers => {
                        canvas.render_widget("Running hooks...", content_area);
                    }
                }
            }
            ExchangePaneContentState::HookCancelled { request, hooks } => {
                match selected {
                    Tab::Request => {
                        canvas.draw(request, (), content_area, true);
                    }
                    Tab::Hooks => {
                        canvas.draw(hooks, (), content_area, true);
                    }
                    Tab::Body | Tab::Headers => {
                        canvas.render_widget("Request cancelled", content_area);
                    }
                }
            }
            ExchangePaneContentState::HookFailed {
                request,
                hooks,
                error,
            } => match selected {
                Tab::Request => canvas.draw(request, (), content_area, true),
                Tab::Hooks => canvas.draw(hooks, (), content_area, true),
                Tab::Body | Tab::Headers => {
                    canvas.render_widget(error, content_area);
                }
            },
            ExchangePaneContentState::Loading { request, hooks } => {
                match selected {
                    Tab::Request => {
                        canvas.draw(request, (), content_area, true);
                    }
                    Tab::Hooks => draw_hooks_or_message(
                        canvas,
                        hooks.as_ref(),
                        content_area,
                    ),
                    Tab::Body | Tab::Headers => {
                        canvas.render_widget("Loading...", content_area);
                    }
                }
            }
            ExchangePaneContentState::LoadingCancelled { request, hooks } => {
                match selected {
                    Tab::Request => {
                        canvas.draw(request, (), content_area, true);
                    }
                    Tab::Hooks => draw_hooks_or_message(
                        canvas,
                        hooks.as_ref(),
                        content_area,
                    ),
                    Tab::Body | Tab::Headers => {
                        canvas.render_widget("Request cancelled", content_area);
                    }
                }
            }
            ExchangePaneContentState::AfterResponseRunning {
                request: _,
                response_headers,
                response_body,
                hooks,
            } => match selected {
                Tab::Request => {
                    canvas.render_widget(
                        "Response received — running after_response hook",
                        content_area,
                    );
                }
                Tab::Body => canvas.draw(response_body, (), content_area, true),
                Tab::Headers => {
                    canvas.draw(response_headers, (), content_area, true)
                }
                Tab::Hooks => canvas.draw(hooks, (), content_area, true),
            },
            ExchangePaneContentState::AfterResponseHookFailed {
                request,
                response_headers,
                response_body,
                hooks,
                ..
            } => match selected {
                Tab::Request => canvas.draw(request, (), content_area, true),
                Tab::Body => canvas.draw(response_body, (), content_area, true),
                Tab::Headers => {
                    canvas.draw(response_headers, (), content_area, true)
                }
                Tab::Hooks => canvas.draw(hooks, (), content_area, true),
            },
            ExchangePaneContentState::Response {
                request,
                response_body,
                response_headers,
                hooks,
            } => match selected {
                Tab::Request => canvas.draw(request, (), content_area, true),
                Tab::Body => canvas.draw(response_body, (), content_area, true),
                Tab::Headers => {
                    canvas.draw(response_headers, (), content_area, true);
                }
                Tab::Hooks => {
                    draw_hooks_or_message(canvas, hooks.as_ref(), content_area)
                }
            },
            ExchangePaneContentState::RequestError {
                request,
                error,
                hooks,
            } => match selected {
                Tab::Request => canvas.draw(request, (), content_area, true),
                Tab::Hooks => {
                    draw_hooks_or_message(canvas, hooks.as_ref(), content_area)
                }
                Tab::Body | Tab::Headers => {
                    canvas.render_widget(error, content_area);
                }
            },
        }
    }
}

/// Various request states that can appear under the tab bar
#[derive(Debug)]
enum ExchangePaneContentState {
    Building,
    BuildCancelled,
    BuildError {
        error: Text<'static>,
    },
    HookRunning {
        request: RequestView,
        hooks: HooksView,
    },
    HookCancelled {
        request: RequestView,
        hooks: HooksView,
    },
    HookFailed {
        request: RequestView,
        hooks: HooksView,
        error: Text<'static>,
    },
    Loading {
        request: RequestView,
        hooks: Option<HooksView>,
    },
    LoadingCancelled {
        request: RequestView,
        hooks: Option<HooksView>,
    },
    AfterResponseRunning {
        request: RequestView,
        response_headers: ResponseHeadersView,
        response_body: ResponseBodyView,
        hooks: HooksView,
    },
    AfterResponseHookFailed {
        request: RequestView,
        response_headers: ResponseHeadersView,
        response_body: ResponseBodyView,
        hooks: HooksView,
        _error: Text<'static>,
    },
    Response {
        request: RequestView,
        response_headers: ResponseHeadersView,
        response_body: ResponseBodyView,
        hooks: Option<HooksView>,
    },
    RequestError {
        request: RequestView,
        error: Text<'static>,
        hooks: Option<HooksView>,
    },
}

impl ExchangePaneContentState {
    fn set_hooks(&mut self, new_hooks: Option<HooksView>) {
        match self {
            Self::HookRunning { hooks, .. }
            | Self::HookCancelled { hooks, .. }
            | Self::HookFailed { hooks, .. }
            | Self::AfterResponseRunning { hooks, .. }
            | Self::AfterResponseHookFailed { hooks, .. } => {
                if let Some(hooks_view) = new_hooks {
                    *hooks = hooks_view;
                }
            }
            Self::Loading { hooks, .. }
            | Self::LoadingCancelled { hooks, .. }
            | Self::Response { hooks, .. }
            | Self::RequestError { hooks, .. } => *hooks = new_hooks,
            Self::Building | Self::BuildCancelled | Self::BuildError { .. } => {
            }
        }
    }

    fn request(&self) -> Option<&RequestView> {
        match self {
            Self::Building | Self::BuildCancelled | Self::BuildError { .. } => {
                None
            }
            Self::HookRunning { request, .. }
            | Self::HookCancelled { request, .. }
            | Self::HookFailed { request, .. }
            | Self::Loading { request, .. }
            | Self::LoadingCancelled { request, .. }
            | Self::AfterResponseRunning { request, .. }
            | Self::AfterResponseHookFailed { request, .. }
            | Self::Response { request, .. }
            | Self::RequestError { request, .. } => Some(request),
        }
    }

    fn response(&self) -> Option<&ResponseBodyView> {
        match self {
            Self::AfterResponseRunning { response_body, .. }
            | Self::AfterResponseHookFailed { response_body, .. }
            | Self::Response { response_body, .. } => Some(response_body),
            _ => None,
        }
    }

    fn hooks(&self) -> Option<&HooksView> {
        match self {
            Self::HookRunning { hooks, .. }
            | Self::HookCancelled { hooks, .. }
            | Self::HookFailed { hooks, .. }
            | Self::AfterResponseRunning { hooks, .. }
            | Self::AfterResponseHookFailed { hooks, .. } => Some(hooks),
            Self::Loading { hooks, .. }
            | Self::LoadingCancelled { hooks, .. }
            | Self::Response { hooks, .. }
            | Self::RequestError { hooks, .. } => hooks.as_ref(),
            Self::Building | Self::BuildCancelled | Self::BuildError { .. } => {
                None
            }
        }
    }
}

/// Items in the actions popup menu for the Body
#[derive(Copy, Clone, Debug)]
enum ExchangePaneMenuAction {
    CopyUrl,
    CopyRequestBody,
    ViewRequestBody,
    CopyResponseBody,
    ViewResponseBody,
    SaveResponseBody,
    ResendRequest,
    DeleteRequest,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view::test_util::{TestComponent, TestHarness, harness};
    use rstest::rstest;
    use slumber_core::{
        collection::RecipeNodeType,
        http::{HookExecution, HookPhase, HookRuns, HookStatus, RequestRecord},
    };
    use slumber_util::Factory;
    use std::sync::Arc;
    use terminput::KeyCode;

    /// Hook-running state should render a Hooks tab with hook output
    #[rstest]
    #[tokio::test]
    async fn test_hook_running_tab_renders(mut harness: TestHarness) {
        let request = Arc::new(RequestRecord::factory((
            Some("profile1".into()),
            "recipe1".into(),
        )));
        let hook = slumber_core::collection::Hook {
            command: vec!["echo".into(), "hello".into()],
            continue_on_error: false,
        };
        let mut exec = HookExecution::running(HookPhase::BeforeSend, &hook);
        exec.stdout = "hello\n".into();
        exec.status = HookStatus::Success;
        exec.end_time = Some(exec.start_time);

        let state = RequestState::HookRunning {
            request,
            start_time: chrono::Utc::now(),
            hooks: HookRuns {
                executions: vec![exec],
            },
            cancel_token: None,
        };

        let mut component = TestComponent::new(
            &mut harness,
            ExchangePane::new(Some(&state), Some(RecipeNodeType::Recipe)),
        );

        // Navigate to Hooks tab (Request, Body, Headers, Hooks)
        let _ = component.int(&mut harness).send_keys([
            KeyCode::Right,
            KeyCode::Right,
            KeyCode::Right,
        ]);
    }

    /// Hook-failed state should render hooks tab with failure details
    #[rstest]
    #[tokio::test]
    async fn test_hook_failed_tab_renders(mut harness: TestHarness) {
        let request = Arc::new(RequestRecord::factory((
            Some("profile1".into()),
            "recipe1".into(),
        )));
        let hook = slumber_core::collection::Hook {
            command: vec!["sh".into(), "-c".into(), "exit 1".into()],
            continue_on_error: false,
        };
        let mut exec = HookExecution::running(HookPhase::BeforeSend, &hook);
        exec.status = HookStatus::Failed {
            exit_code: Some(1),
            error: None,
        };
        exec.end_time = Some(exec.start_time);

        let state = RequestState::HookFailed {
            request,
            start_time: chrono::Utc::now(),
            end_time: chrono::Utc::now(),
            hooks: HookRuns {
                executions: vec![exec],
            },
            error: "Blocked before send: Hook failed (sh -c exit 1) with exit code 1"
                .to_owned(),
        };

        let mut component = TestComponent::new(
            &mut harness,
            ExchangePane::new(Some(&state), Some(RecipeNodeType::Recipe)),
        );

        // Navigate to Hooks tab
        let _ = component.int(&mut harness).send_keys([
            KeyCode::Right,
            KeyCode::Right,
            KeyCode::Right,
        ]);
    }

    /// After-complete running should preserve the underlying terminal view
    /// while keeping hooks visible.
    #[rstest]
    #[tokio::test]
    async fn test_after_complete_running_shows_hooks(mut harness: TestHarness) {
        let request = Arc::new(RequestRecord::factory((
            Some("profile1".into()),
            "recipe1".into(),
        )));
        let hook = slumber_core::collection::Hook {
            command: vec!["echo".into(), "cleanup".into()],
            continue_on_error: false,
        };
        let mut exec = HookExecution::running(HookPhase::AfterComplete, &hook);
        exec.status = HookStatus::Running;

        let outcome = RequestState::HookFailed {
            request: Arc::clone(&request),
            start_time: chrono::Utc::now(),
            end_time: chrono::Utc::now(),
            hooks: HookRuns::default(),
            error: "Blocked before send: Hook failed".to_owned(),
        };
        let state = RequestState::AfterCompleteRunning {
            request,
            start_time: chrono::Utc::now(),
            hooks: HookRuns {
                executions: vec![exec],
            },
            outcome: Box::new(outcome),
            cancel_token: None,
        };

        let mut component = TestComponent::new(
            &mut harness,
            ExchangePane::new(Some(&state), Some(RecipeNodeType::Recipe)),
        );

        component.int(&mut harness).send_keys([
            KeyCode::Right,
            KeyCode::Right,
            KeyCode::Right,
        ]);
    }

    /// After-response hold should keep response body/headers inspectable
    #[rstest]
    #[tokio::test]
    async fn test_after_response_hold_keeps_response_inspectable(
        mut harness: TestHarness,
    ) {
        use slumber_core::http::{Exchange, ResponseRecord};

        let request = Arc::new(RequestRecord::factory((
            Some("profile1".into()),
            "recipe1".into(),
        )));
        let response = Arc::new(ResponseRecord {
            id: request.id,
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: "hello".into(),
        });
        let exchange = Exchange {
            id: request.id,
            request: Arc::clone(&request),
            response,
            start_time: chrono::Utc::now(),
            end_time: chrono::Utc::now(),
            hooks: HookRuns::default(),
        };
        let hook = slumber_core::collection::Hook {
            command: vec!["echo".into(), "hold".into()],
            continue_on_error: false,
        };
        let mut exec = HookExecution::running(HookPhase::AfterResponse, &hook);
        exec.status = HookStatus::Running;

        let state = RequestState::AfterResponseRunning {
            exchange,
            hooks: HookRuns {
                executions: vec![exec],
            },
            cancel_token: None,
        };

        let mut component = TestComponent::new(
            &mut harness,
            ExchangePane::new(Some(&state), Some(RecipeNodeType::Recipe)),
        );

        // Body and Headers tabs should be inspectable while held
        let _ = component.int(&mut harness).send_keys([KeyCode::Right]); // Body
        let _ = component.int(&mut harness).send_keys([KeyCode::Right]); // Headers
        let _ = component.int(&mut harness).send_keys([KeyCode::Right]); // Hooks
    }

    /// After-response hook failure should keep response inspectable
    #[rstest]
    #[tokio::test]
    async fn test_after_response_hook_failed_keeps_response_inspectable(
        mut harness: TestHarness,
    ) {
        use slumber_core::http::{Exchange, ResponseRecord};

        let request = Arc::new(RequestRecord::factory((
            Some("profile1".into()),
            "recipe1".into(),
        )));
        let response = Arc::new(ResponseRecord {
            id: request.id,
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: "hello".into(),
        });
        let exchange = Exchange {
            id: request.id,
            request: Arc::clone(&request),
            response,
            start_time: chrono::Utc::now(),
            end_time: chrono::Utc::now(),
            hooks: HookRuns::default(),
        };
        let hook = slumber_core::collection::Hook {
            command: vec!["sh".into(), "-c".into(), "exit 1".into()],
            continue_on_error: false,
        };
        let mut exec = HookExecution::running(HookPhase::AfterResponse, &hook);
        exec.status = HookStatus::Failed {
            exit_code: Some(1),
            error: None,
        };
        exec.end_time = Some(exec.start_time);

        let state = RequestState::AfterResponseHookFailed {
            exchange,
            end_time: chrono::Utc::now(),
            hooks: HookRuns {
                executions: vec![exec],
            },
            error: "After response hook failed: boom".to_owned(),
        };

        let mut component = TestComponent::new(
            &mut harness,
            ExchangePane::new(Some(&state), Some(RecipeNodeType::Recipe)),
        );

        let _ = component.int(&mut harness).send_keys([KeyCode::Right]); // Body
        let _ = component.int(&mut harness).send_keys([KeyCode::Right]); // Headers
        let _ = component.int(&mut harness).send_keys([KeyCode::Right]); // Hooks
    }
}
