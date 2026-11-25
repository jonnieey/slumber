//! View for hook executions

use crate::view::{
    common::text_window::{TextWindow, TextWindowProps},
    component::{
        Canvas, Child, Component, ComponentId, Draw, DrawMetadata, ToChild,
    },
    context::ViewContext,
};
use ratatui::text::{Line, Span, Text};
use slumber_core::http::{HookExecution, HookPhase, HookRuns, HookStatus};
use std::time::Duration;

/// Display hook executions for a request
#[derive(Debug)]
pub struct HooksView {
    id: ComponentId,
    text_window: TextWindow,
}

impl HooksView {
    pub fn new(hooks: &HookRuns) -> Self {
        let text = build_hooks_text(hooks);
        Self {
            id: ComponentId::default(),
            text_window: TextWindow::new(text),
        }
    }
}

impl Component for HooksView {
    fn id(&self) -> ComponentId {
        self.id
    }

    fn children(&mut self) -> Vec<Child<'_>> {
        vec![self.text_window.to_child()]
    }
}

impl Draw for HooksView {
    fn draw(&self, canvas: &mut Canvas, (): (), metadata: DrawMetadata) {
        canvas.draw(
            &self.text_window,
            TextWindowProps::default(),
            metadata.area(),
            true,
        );
    }
}

fn build_hooks_text(hooks: &HookRuns) -> Text<'static> {
    let styles = ViewContext::styles();
    if hooks.executions.is_empty() {
        return Text::from("No hooks executed");
    }

    let mut lines: Vec<Line<'static>> = Vec::new();
    let mut current_phase: Option<HookPhase> = None;

    for exec in &hooks.executions {
        if current_phase != Some(exec.phase) {
            if !lines.is_empty() {
                lines.push(Line::default());
            }
            lines.push(Line::from(Span::styled(
                exec.phase.label().to_string(),
                styles.text.title,
            )));
            current_phase = Some(exec.phase);
        }

        push_execution(lines.as_mut(), exec);
    }

    Text::from(lines)
}

fn push_execution(lines: &mut Vec<Line<'static>>, exec: &HookExecution) {
    let styles = ViewContext::styles();

    // Command + status
    let cmd = exec.command.join(" ");
    let (status_label, status_style) = match &exec.status {
        HookStatus::Running => ("RUNNING".to_owned(), styles.text.highlight),
        HookStatus::Success => ("SUCCESS".to_owned(), styles.text.highlight),
        HookStatus::Failed { exit_code, .. } => {
            let label = match exit_code {
                Some(code) => format!("FAILED (exit {code})"),
                None => "FAILED".to_owned(),
            };
            (label, styles.text.error)
        }
        HookStatus::Cancelled => ("CANCELLED".to_owned(), styles.text.error),
    };

    let duration = format_duration(exec.duration());
    lines.push(Line::from(vec![
        Span::styled("$ ".to_owned(), styles.text.highlight),
        Span::raw(cmd),
    ]));
    lines.push(Line::from(vec![
        Span::styled("status: ", styles.text.hint),
        Span::styled(status_label, status_style),
        Span::raw("  "),
        Span::styled("duration: ", styles.text.hint),
        Span::raw(duration),
    ]));
    if exec.continue_on_error {
        lines.push(Line::from(Span::styled(
            "continue_on_error: true",
            styles.text.hint,
        )));
    }

    if let HookStatus::Failed {
        error: Some(err), ..
    } = &exec.status
    {
        lines.push(Line::from(vec![
            Span::styled("error: ", styles.text.error),
            Span::raw(err.clone()),
        ]));
    }

    push_stream(lines, "stdout", &exec.stdout, exec.stdout_truncated);
    push_stream(lines, "stderr", &exec.stderr, exec.stderr_truncated);
}

fn push_stream(
    lines: &mut Vec<Line<'static>>,
    label: &str,
    bytes: &[u8],
    truncated: bool,
) {
    let styles = ViewContext::styles();
    lines.push(Line::from(Span::styled(
        format!("{label}:"),
        styles.text.hint,
    )));

    if bytes.is_empty() {
        lines.push(Line::from(Span::styled("  <empty>", styles.text.hint)));
    } else {
        let text = String::from_utf8_lossy(bytes);
        for line in text.lines() {
            lines.push(Line::from(format!("  {line}")));
        }
        // Preserve trailing newline hint not necessary; keep simple
    }

    if truncated {
        lines
            .push(Line::from(Span::styled("  [truncated]", styles.text.error)));
    }
}

fn format_duration(duration: Duration) -> String {
    let ms = duration.as_millis();
    if ms < 1000 {
        format!("{ms}ms")
    } else {
        format!("{:.2}s", duration.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view::test_util::{TestHarness, harness};
    use rstest::rstest;
    use slumber_core::{
        collection::Hook,
        http::{HookExecution, HookPhase, HookRuns, HookStatus},
    };

    /// Rendered hook view should include phase, command, status, duration,
    /// stdout/stderr, and truncation markers.
    #[rstest]
    #[tokio::test]
    async fn test_hooks_view_renders_metadata_and_truncation(
        _harness: TestHarness,
    ) {
        let hook = Hook {
            command: vec!["sh".into(), "-c".into(), "echo hi".into()],
            continue_on_error: false,
        };
        let mut exec = HookExecution::running(HookPhase::BeforeSend, &hook);
        exec.status = HookStatus::Failed {
            exit_code: Some(2),
            error: None,
        };
        exec.end_time = Some(exec.start_time);
        exec.stdout = b"hello\n".to_vec().into();
        exec.stderr = b"oops\n".to_vec().into();
        exec.stdout_truncated = true;

        let runs = HookRuns {
            executions: vec![exec],
        };
        let text = build_hooks_text(&runs);
        let rendered: String = text
            .lines
            .iter()
            .map(|line| line.to_string())
            .collect::<Vec<_>>()
            .join("\n");

        assert!(rendered.contains("BEFORE_SEND"));
        assert!(rendered.contains("sh -c echo hi"));
        assert!(rendered.contains("FAILED (exit 2)"));
        assert!(rendered.contains("hello"));
        assert!(rendered.contains("oops"));
        assert!(rendered.contains("[truncated]"));
    }
}
