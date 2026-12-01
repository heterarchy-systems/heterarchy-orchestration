//! Bounded aggregate projection for one exact current Workspace/Activity/Goal.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{dag_node_receipt::DagNodeProgressStateWire, goal_dag::DagCurrentQueryRequest};

/// The progress route uses the established current-DAG selector without
/// inventing a second request contract.
pub type DagProgressQueryRequest = DagCurrentQueryRequest;

/// One exact current-generation DAG progress response.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagProgressQueryResponse {
    /// Exact request selectors, echoed after the normal O read authorization.
    pub workspace_id: Uuid,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
    /// Source-confirmed generation identity; absent when current source could
    /// not be established.
    pub goal_revision: Option<i64>,
    pub dag_revision: Option<i64>,
    pub revision_id: Option<String>,
    pub source_state: DagProgressSourceStateWire,
    pub nodes: Vec<DagProgressNodeWire>,
    pub counts: DagProgressCountsWire,
    pub canonical: DagProgressCanonicalWire,
}

/// Freshness of the exact source observation for this selected DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagProgressSourceStateWire {
    Current,
    Unknown,
    Stale,
}

/// Progress derived from the exact immutable node receipt for this generation.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagProgressNodeWire {
    pub node_id: Uuid,
    pub title: String,
    pub node_revision: i64,
    pub status: DagProgressNodeStatusWire,
}

/// CEO-dashboard node state vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagProgressNodeStatusWire {
    Pending,
    Running,
    Stopped,
    Verified,
    Failed,
    Unknown,
}

impl From<DagNodeProgressStateWire> for DagProgressNodeStatusWire {
    fn from(value: DagNodeProgressStateWire) -> Self {
        match value {
            DagNodeProgressStateWire::Pending => Self::Pending,
            DagNodeProgressStateWire::Running => Self::Running,
            DagNodeProgressStateWire::Stopped => Self::Stopped,
            DagNodeProgressStateWire::Verified => Self::Verified,
            DagNodeProgressStateWire::Failed => Self::Failed,
            DagNodeProgressStateWire::Unknown => Self::Unknown,
        }
    }
}

/// Bounded counts over the response's current node list.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagProgressCountsWire {
    pub pending: u32,
    pub running: u32,
    pub stopped: u32,
    pub verified: u32,
    pub failed: u32,
    pub unknown: u32,
}

impl DagProgressCountsWire {
    #[must_use]
    pub fn for_nodes(nodes: &[DagProgressNodeWire]) -> Self {
        let mut counts = Self::default();
        for node in nodes {
            match node.status {
                DagProgressNodeStatusWire::Pending => counts.pending += 1,
                DagProgressNodeStatusWire::Running => counts.running += 1,
                DagProgressNodeStatusWire::Stopped => counts.stopped += 1,
                DagProgressNodeStatusWire::Verified => counts.verified += 1,
                DagProgressNodeStatusWire::Failed => counts.failed += 1,
                DagProgressNodeStatusWire::Unknown => counts.unknown += 1,
            }
        }
        counts
    }
}

/// Canonical apply status for the exact Goal/DAG revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagProgressCanonicalStatusWire {
    Pending,
    Settled,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagProgressCanonicalWire {
    pub status: DagProgressCanonicalStatusWire,
}

#[cfg(test)]
mod tests {
    use super::{DagProgressCountsWire, DagProgressNodeStatusWire, DagProgressNodeWire};
    use uuid::Uuid;

    #[test]
    fn counts_are_derived_only_from_the_bounded_node_projection() {
        let nodes = [
            node(1, DagProgressNodeStatusWire::Pending),
            node(2, DagProgressNodeStatusWire::Running),
            node(3, DagProgressNodeStatusWire::Stopped),
            node(4, DagProgressNodeStatusWire::Verified),
            node(5, DagProgressNodeStatusWire::Failed),
            node(6, DagProgressNodeStatusWire::Unknown),
        ];
        assert_eq!(
            DagProgressCountsWire::for_nodes(&nodes),
            DagProgressCountsWire {
                pending: 1,
                running: 1,
                stopped: 1,
                verified: 1,
                failed: 1,
                unknown: 1,
            }
        );
    }

    fn node(id: u128, status: DagProgressNodeStatusWire) -> DagProgressNodeWire {
        DagProgressNodeWire {
            node_id: Uuid::from_u128(id),
            title: format!("node-{id}"),
            node_revision: 1,
            status,
        }
    }
}
