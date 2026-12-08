//! Deterministic topological ready-wave and disjoint write-set DAG planner.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::paths::{NormalizedRelativePath, WritePathError, find_write_set_overlap};

/// How the DAG planner handles two nodes scheduled into the same concurrent wave
/// whose declared `write_paths` overlap or prefix-nest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WriteConflictPolicy {
    /// Fail closed with [`DagPlanError::OverlappingWritePaths`] on any intra-wave overlap.
    #[default]
    Reject,
    /// Deterministically split an overlapping topological wave into minimal pairwise
    /// write-disjoint sequential sub-batches ordered by `node_id`.
    SerializeSubBatches,
}

/// Declarative specification of one node in a `Graph` execution plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagNodeSpec {
    #[serde(with = "crate::uuid_serde")]
    pub node_id: Uuid,
    #[serde(default)]
    pub label: String,
    #[serde(default, with = "crate::uuid_serde::vec")]
    pub dependencies: Vec<Uuid>,
    #[serde(default)]
    pub write_paths: Vec<String>,
    #[serde(default)]
    pub max_attempts: Option<u32>,
}

/// Validated DAG node with normalized write paths and canonical sorted dependencies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedDagNode {
    pub node_id: Uuid,
    pub label: String,
    pub dependencies: Vec<Uuid>,
    pub write_paths: Vec<NormalizedRelativePath>,
    pub max_attempts: Option<u32>,
}

/// One concurrent wave (or conflict-serialized sub-batch) of pairwise write-disjoint nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedWave {
    pub wave_index: usize,
    pub node_ids: Vec<Uuid>,
}

/// Fail-closed validation errors for [`DagPlan`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DagPlanError {
    #[error("DAG plan must contain at least one node")]
    EmptyPlan,
    #[error("duplicate DAG node_id: {node_id}")]
    DuplicateNodeId { node_id: Uuid },
    #[error("node {node_id} declares invalid max_attempts={max_attempts} (must be >= 1)")]
    InvalidMaxAttempts { node_id: Uuid, max_attempts: u32 },
    #[error("node {node_id} references missing dependency {dependency_id}")]
    MissingDependency { node_id: Uuid, dependency_id: Uuid },
    #[error("node {node_id} has invalid write path: {source}")]
    InvalidWritePath {
        node_id: Uuid,
        #[source]
        source: WritePathError,
    },
    #[error("DAG contains a dependency cycle involving {} node(s)", remaining_nodes.len())]
    CycleDetected { remaining_nodes: Vec<Uuid> },
    #[error(
        "concurrent DAG nodes {first_node_id} and {second_node_id} have overlapping write paths ('{first_path}' vs '{second_path}')"
    )]
    OverlappingWritePaths {
        first_node_id: Uuid,
        second_node_id: Uuid,
        first_path: String,
        second_path: String,
    },
}

/// Validated, acyclic, deterministically wave-scheduled `Graph` execution plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagPlan {
    nodes: BTreeMap<Uuid, ValidatedDagNode>,
    topological_order: Vec<Uuid>,
    waves: Vec<PlannedWave>,
    conflict_policy: WriteConflictPolicy,
}

impl DagPlan {
    /// Validate DAG nodes for acyclicity, dependency integrity, write-path confinement,
    /// reserved-root exclusion, and intra-wave write-set disjointness, returning a
    /// deterministically wave-scheduled [`DagPlan`].
    ///
    /// # Errors
    /// Fails closed with [`DagPlanError`] on empty plans, duplicate IDs, missing dependencies,
    /// cycles, reserved/invalid write paths, or overlapping concurrent write paths under
    /// [`WriteConflictPolicy::Reject`].
    pub fn try_new(
        specs: Vec<DagNodeSpec>,
        conflict_policy: WriteConflictPolicy,
    ) -> Result<Self, DagPlanError> {
        if specs.is_empty() {
            return Err(DagPlanError::EmptyPlan);
        }

        let mut nodes = BTreeMap::new();
        for spec in specs {
            if let Some(max_attempts) = spec.max_attempts
                && max_attempts == 0
            {
                return Err(DagPlanError::InvalidMaxAttempts {
                    node_id: spec.node_id,
                    max_attempts,
                });
            }

            let mut normalized_paths = BTreeSet::new();
            for raw_path in spec.write_paths {
                let path = NormalizedRelativePath::try_new(raw_path).map_err(|source| {
                    DagPlanError::InvalidWritePath {
                        node_id: spec.node_id,
                        source,
                    }
                })?;
                normalized_paths.insert(path);
            }

            let unique_deps: BTreeSet<Uuid> = spec.dependencies.into_iter().collect();
            let validated = ValidatedDagNode {
                node_id: spec.node_id,
                label: spec.label,
                dependencies: unique_deps.into_iter().collect(),
                write_paths: normalized_paths.into_iter().collect(),
                max_attempts: spec.max_attempts,
            };

            if nodes.insert(validated.node_id, validated).is_some() {
                return Err(DagPlanError::DuplicateNodeId {
                    node_id: spec.node_id,
                });
            }
        }

        let mut in_degree: BTreeMap<Uuid, usize> = BTreeMap::new();
        let mut dependents: BTreeMap<Uuid, Vec<Uuid>> = BTreeMap::new();
        for (&node_id, node) in &nodes {
            in_degree.insert(node_id, node.dependencies.len());
            for &dep_id in &node.dependencies {
                if !nodes.contains_key(&dep_id) {
                    return Err(DagPlanError::MissingDependency {
                        node_id,
                        dependency_id: dep_id,
                    });
                }
                dependents.entry(dep_id).or_default().push(node_id);
            }
        }

        let mut ready: BTreeSet<Uuid> = in_degree
            .iter()
            .filter_map(|(&node_id, &deg)| (deg == 0).then_some(node_id))
            .collect();

        let mut topological_order = Vec::with_capacity(nodes.len());
        let mut raw_waves: Vec<Vec<Uuid>> = Vec::new();

        while !ready.is_empty() {
            let current_wave: Vec<Uuid> = ready.iter().copied().collect();
            ready.clear();

            for &node_id in &current_wave {
                topological_order.push(node_id);
                if let Some(children) = dependents.get(&node_id) {
                    for &child_id in children {
                        if let Some(deg) = in_degree.get_mut(&child_id) {
                            *deg = deg.saturating_sub(1);
                            if *deg == 0 {
                                ready.insert(child_id);
                            }
                        }
                    }
                }
            }
            raw_waves.push(current_wave);
        }

        if topological_order.len() != nodes.len() {
            let scheduled: BTreeSet<Uuid> = topological_order.iter().copied().collect();
            let remaining_nodes = nodes
                .keys()
                .copied()
                .filter(|id| !scheduled.contains(id))
                .collect();
            return Err(DagPlanError::CycleDetected { remaining_nodes });
        }

        let mut waves = Vec::new();
        for raw_wave in raw_waves {
            let partitioned = partition_wave_by_write_policy(&nodes, &raw_wave, conflict_policy)?;
            for batch in partitioned {
                waves.push(PlannedWave {
                    wave_index: waves.len(),
                    node_ids: batch,
                });
            }
        }

        Ok(Self {
            nodes,
            topological_order,
            waves,
            conflict_policy,
        })
    }

    #[must_use]
    pub fn nodes(&self) -> &BTreeMap<Uuid, ValidatedDagNode> {
        &self.nodes
    }

    #[must_use]
    pub fn node(&self, node_id: Uuid) -> Option<&ValidatedDagNode> {
        self.nodes.get(&node_id)
    }

    #[must_use]
    pub fn topological_order(&self) -> &[Uuid] {
        &self.topological_order
    }

    #[must_use]
    pub fn waves(&self) -> &[PlannedWave] {
        &self.waves
    }

    #[must_use]
    pub const fn conflict_policy(&self) -> WriteConflictPolicy {
        self.conflict_policy
    }

    /// Compute the next deterministic ready batch given already `completed` and `failed`
    /// node IDs, applying this plan's [`WriteConflictPolicy`].
    ///
    /// - Nodes in `completed` or `failed` are excluded.
    /// - Nodes with any unmet dependency are excluded.
    /// - Under [`WriteConflictPolicy::SerializeSubBatches`], returns the first conflict-free
    ///   sub-batch in deterministic `node_id` order.
    ///
    /// # Errors
    /// Returns [`DagPlanError::OverlappingWritePaths`] if two simultaneously ready nodes
    /// overlap under [`WriteConflictPolicy::Reject`].
    pub fn ready_wave(
        &self,
        completed: &BTreeSet<Uuid>,
        failed: &BTreeSet<Uuid>,
    ) -> Result<Vec<Uuid>, DagPlanError> {
        let candidates: Vec<Uuid> = self
            .nodes
            .iter()
            .filter(|(node_id, node)| {
                !completed.contains(node_id)
                    && !failed.contains(node_id)
                    && node
                        .dependencies
                        .iter()
                        .all(|dep_id| completed.contains(dep_id))
            })
            .map(|(&node_id, _)| node_id)
            .collect();

        if candidates.is_empty() {
            return Ok(Vec::new());
        }

        let mut batches =
            partition_wave_by_write_policy(&self.nodes, &candidates, self.conflict_policy)?;
        Ok(batches.drain(..1).next().unwrap_or_default())
    }
}

fn partition_wave_by_write_policy(
    nodes: &BTreeMap<Uuid, ValidatedDagNode>,
    wave_nodes: &[Uuid],
    policy: WriteConflictPolicy,
) -> Result<Vec<Vec<Uuid>>, DagPlanError> {
    match policy {
        WriteConflictPolicy::Reject => {
            for (index, &first_id) in wave_nodes.iter().enumerate() {
                let Some(first_node) = nodes.get(&first_id) else {
                    continue;
                };
                for &second_id in wave_nodes.iter().skip(index + 1) {
                    let Some(second_node) = nodes.get(&second_id) else {
                        continue;
                    };
                    if let Some((first_path, second_path)) =
                        find_write_set_overlap(&first_node.write_paths, &second_node.write_paths)
                    {
                        return Err(DagPlanError::OverlappingWritePaths {
                            first_node_id: first_id,
                            second_node_id: second_id,
                            first_path: first_path.as_str().to_owned(),
                            second_path: second_path.as_str().to_owned(),
                        });
                    }
                }
            }
            Ok(vec![wave_nodes.to_vec()])
        }
        WriteConflictPolicy::SerializeSubBatches => {
            let mut batches: Vec<Vec<Uuid>> = Vec::new();
            for &node_id in wave_nodes {
                let Some(candidate) = nodes.get(&node_id) else {
                    continue;
                };
                let mut placed = false;
                for batch in &mut batches {
                    let conflicts = batch.iter().any(|existing_id| {
                        nodes.get(existing_id).is_some_and(|existing| {
                            find_write_set_overlap(&existing.write_paths, &candidate.write_paths)
                                .is_some()
                        })
                    });
                    if !conflicts {
                        batch.push(node_id);
                        placed = true;
                        break;
                    }
                }
                if !placed {
                    batches.push(vec![node_id]);
                }
            }
            Ok(batches)
        }
    }
}
