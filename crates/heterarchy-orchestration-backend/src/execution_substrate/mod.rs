//! Execution substrate re-export facade over [`heterarchy_execution_substrate`].

pub use heterarchy_execution_substrate::*;

/// Workspace-keyed serial verification gate specialized for [`forge_domain::WorkspaceId`].
pub type VerificationQueue =
    heterarchy_execution_substrate::VerificationQueue<forge_domain::WorkspaceId>;

impl From<crate::dag_run_driver::DagRunExecutionStyle>
    for heterarchy_execution_substrate::ExecutionLaunchStyle
{
    fn from(style: crate::dag_run_driver::DagRunExecutionStyle) -> Self {
        match style {
            crate::dag_run_driver::DagRunExecutionStyle::Autonomous => Self::Autonomous,
            crate::dag_run_driver::DagRunExecutionStyle::StagedDagWaves => Self::StagedDagWaves,
            crate::dag_run_driver::DagRunExecutionStyle::ManualRoster => Self::ManualRoster,
        }
    }
}
