"""Epoxy vacuum potting degassing micro-batch sharded aggregation engine."""

from epoxy_vac_degas.cavity_alignment import (
    AlignmentConfig,
    AlignmentVerdict,
    CanonicalRecordBook,
    CavityAlignmentGate,
    SingleRunReference,
)
from epoxy_vac_degas.cross_chamber_merge import (
    CrossChamberBatchPlanner,
    CrossChamberMergeConfig,
    CrossChamberMergePlan,
)
from epoxy_vac_degas.pipeline import PipelineConfig, VacuumDegasPipeline

__version__ = "1.0.0"

__all__ = [
    "AlignmentConfig",
    "AlignmentVerdict",
    "CanonicalRecordBook",
    "CavityAlignmentGate",
    "CrossChamberBatchPlanner",
    "CrossChamberMergeConfig",
    "CrossChamberMergePlan",
    "PipelineConfig",
    "SingleRunReference",
    "VacuumDegasPipeline",
    "__version__",
]
