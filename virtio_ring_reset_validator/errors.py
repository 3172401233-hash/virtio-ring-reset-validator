"""Exception types used by the reference validator."""

from __future__ import annotations


class VirtioValidatorError(RuntimeError):
    """Base class for validator failures."""


class MemoryLimitExceeded(VirtioValidatorError):
    """A modeled container exceeded its fixed count or byte budget."""


class ProtocolViolation(VirtioValidatorError):
    """The simulated protocol state reached an impossible invariant."""


class GenerationFenced(VirtioValidatorError):
    """An event or ownership operation used a retired queue generation."""


class SwitchRollback(VirtioValidatorError):
    """A generation transition failed and the previous state was retained."""
