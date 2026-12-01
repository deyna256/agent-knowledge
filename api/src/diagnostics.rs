use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    Source,
    Digest,
    DocumentLimit,
    Parser,
    InvalidOutput,
    ModelUnavailable,
    ModelRefused,
    ModelConfiguration,
    Index,
    Storage,
    Input,
    ContextMismatch,
    Interrupted,
    AllWindowsFailed,
    NoUsableFacts,
    RolledBack,
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Reason {}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexState {
    Queued,
    Processing,
    Complete,
    Partial,
    Error,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Queued,
    Source,
    Parsing,
    Graph,
    Chunks,
    Done,
    Error,
}

#[derive(Clone, Default, Debug, Deserialize, Serialize)]
pub struct WindowCounts {
    pub total: Option<u64>,
    pub completed: Option<u64>,
    pub empty: Option<u64>,
    pub skipped: Option<u64>,
}

impl WindowCounts {
    pub fn started() -> Self {
        Self {
            total: None,
            completed: Some(0),
            empty: Some(0),
            skipped: Some(0),
        }
    }
    pub fn valid(&self, terminal: bool) -> bool {
        match (self.total, self.completed, self.empty, self.skipped) {
            (Some(total), Some(completed), Some(empty), Some(skipped)) => {
                empty <= completed
                    && completed
                        .checked_add(skipped)
                        .is_some_and(|n| if terminal { n == total } else { n <= total })
            }
            (None, Some(completed), Some(empty), Some(_)) => !terminal && empty <= completed,
            (None, None, None, None) => !terminal,
            _ => false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IndexReport {
    pub state: IndexState,
    pub reason: Option<Reason>,
    pub windows: WindowCounts,
}

impl Default for IndexReport {
    fn default() -> Self {
        Self {
            state: IndexState::Queued,
            reason: None,
            windows: WindowCounts::default(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GraphReport {
    pub job: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_hash: Option<String>,
    #[serde(flatten)]
    pub result: IndexReport,
}

impl GraphReport {
    pub fn started(job: String) -> Self {
        Self {
            job,
            context_hash: None,
            result: IndexReport {
                state: IndexState::Processing,
                reason: None,
                windows: WindowCounts::started(),
            },
        }
    }
    pub fn valid(&self, job: &str) -> bool {
        self.job == job
            && self.result.windows.valid(matches!(
                self.result.state,
                IndexState::Complete | IndexState::Partial
            ))
            && match self.result.state {
                IndexState::Queued => false,
                IndexState::Processing => self.result.reason.is_none(),
                IndexState::Complete => {
                    self.result.reason.is_none() && self.result.windows.skipped == Some(0)
                }
                IndexState::Partial => {
                    self.result.reason.is_none()
                        && self.result.windows.skipped.is_some_and(|n| n > 0)
                        && self
                            .result
                            .windows
                            .completed
                            .zip(self.result.windows.empty)
                            .is_some_and(|(c, e)| c > e)
                }
                IndexState::Error => self.result.reason.is_some(),
            }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Indexes {
    pub graph: IndexReport,
    pub chunks: IndexReport,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Diagnostics {
    pub job: String,
    pub stage: Stage,
    pub reason: Option<Reason>,
    pub indexes: Indexes,
}

impl Diagnostics {
    pub fn queued(job: String) -> Self {
        Self {
            job,
            stage: Stage::Queued,
            reason: None,
            indexes: Indexes::default(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SkippedWindow {
    pub first: i32,
    pub last: i32,
    pub reason: Reason,
    pub attempts: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DiagnosticPage {
    pub job: String,
    pub report: GraphReport,
    pub items: Vec<SkippedWindow>,
    pub next_cursor: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_reports_preserve_coverage_invariants() {
        let mut report = GraphReport::started("job".into());
        assert!(report.valid("job"));
        assert!(!report.valid("old"));
        report.result.state = IndexState::Error;
        assert!(!report.valid("job"));
        report.result.reason = Some(Reason::Input);
        assert!(report.valid("job")); // fatal before EOF: total remains unknown.
        report.result.windows = WindowCounts {
            total: Some(3),
            completed: Some(1),
            empty: Some(0),
            skipped: Some(1),
        };
        assert!(report.valid("job")); // remaining in-flight work was aborted.
        report.result.state = IndexState::Partial;
        report.result.reason = None;
        assert!(!report.valid("job"));
        report.result.windows.completed = Some(2);
        assert!(report.valid("job"));
        report.result.windows.empty = Some(2);
        assert!(!report.valid("job")); // no usable facts is an error, not a partial graph.
        report.result.state = IndexState::Complete;
        assert!(!report.valid("job"));
        report.result.windows = WindowCounts {
            total: Some(3),
            completed: Some(3),
            empty: Some(3),
            skipped: Some(0),
        };
        assert!(report.valid("job"));
        report.result.state = IndexState::Queued;
        assert!(!report.valid("job"));
    }
}
