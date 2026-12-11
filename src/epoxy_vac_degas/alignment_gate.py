"""Flat compatibility facade for the whole-cavity single-run alignment gate."""

from epoxy_vac_degas.cavity_alignment import (
    AlignmentConfig,
    AlignmentVerdict,
    CanonicalRecordBook,
    CavityAlignmentError,
    CavityAlignmentGate,
    SingleRunReference,
    weights_max_abs_diff,
)

# Short alias used by some orchestration call sites.
AlignmentGate = CavityAlignmentGate

__all__ = [
    "AlignmentConfig",
    "AlignmentGate",
    "AlignmentVerdict",
    "CanonicalRecordBook",
    "CavityAlignmentError",
    "CavityAlignmentGate",
    "SingleRunReference",
    "weights_max_abs_diff",
]
