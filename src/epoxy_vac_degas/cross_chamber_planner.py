"""Flat compatibility facade for the adaptive cross-chamber batch merge planner."""

from epoxy_vac_degas.cross_chamber_merge import (
    DECISION_MERGE,
    DECISION_SINGLE,
    DECISION_SPLIT,
    POLICY_ALWAYS_MERGE,
    POLICY_AUTO,
    POLICY_MERGE,
    POLICY_NEVER_MERGE,
    POLICY_SPLIT,
    VALID_POLICIES,
    CrossChamberBatchPlanner,
    CrossChamberMergeConfig,
    CrossChamberMergePlan,
    median_decimal,
)

# Short aliases for callers that name the component a "planner".
CrossChamberPlanner = CrossChamberBatchPlanner
BatchMergePlanner = CrossChamberBatchPlanner


def plan_cross_chamber_merge(
    bay_viscosity, policy: str = "auto", config: CrossChamberMergeConfig | None = None
) -> CrossChamberMergePlan:
    """Functional shortcut for :class:`CrossChamberBatchPlanner.plan_viscosity`."""
    return CrossChamberBatchPlanner(config).plan_viscosity(
        bay_viscosity, policy=policy
    )


__all__ = [
    "BatchMergePlanner",
    "CrossChamberBatchPlanner",
    "CrossChamberMergeConfig",
    "CrossChamberMergePlan",
    "CrossChamberPlanner",
    "DECISION_MERGE",
    "DECISION_SINGLE",
    "DECISION_SPLIT",
    "POLICY_ALWAYS_MERGE",
    "POLICY_AUTO",
    "POLICY_MERGE",
    "POLICY_NEVER_MERGE",
    "POLICY_SPLIT",
    "VALID_POLICIES",
    "median_decimal",
    "plan_cross_chamber_merge",
]
