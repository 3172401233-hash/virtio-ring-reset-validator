"""Deterministic validator for virtio ring generation and reset transitions."""

from .acceptance import AcceptanceCampaign, run_acceptance
from .bounded import MemoryBudget, MemoryLimitExceeded
from .engine import SimulationConfig, run_simulation
from .legacy import LegacyIncident, run_legacy_incident
from .models import CampaignConfig, MemoryLimits, VirtioGateError

__version__ = "1.0.0"

__all__ = [
    "AcceptanceCampaign",
    "CampaignConfig",
    "MemoryBudget",
    "MemoryLimitExceeded",
    "MemoryLimits",
    "LegacyIncident",
    "SimulationConfig",
    "VirtioGateError",
    "run_acceptance",
    "run_legacy_incident",
    "run_simulation",
]
