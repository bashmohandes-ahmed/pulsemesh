"""Errors raised by the alert rules engine.

Same split as the stream and aggregation packages: a validation
error means the rule as written can never work (fix the rule),
while a duplicate/unknown rule error means the caller's view of the
registry disagrees with the engine's (fix the caller). Neither is
ever swallowed into a silent "no alert": an alerting system that
fails quietly is worse than none, because people stop watching the
dashboard it was supposed to watch for them.
"""
from __future__ import annotations


class AlertError(Exception):
    """Base class for alert-engine failures."""


class InvalidRuleError(AlertError, ValueError):
    """A rule cannot be evaluated as written (bad field or value)."""


class DuplicateRuleError(AlertError, ValueError):
    """A rule id is already registered for the tenant.

    Rule ids are the identity alert state hangs off. Quietly
    replacing a rule under a live id would either orphan its firing
    state or retroactively change what an already-firing alert
    means, so re-registration is refused: unregister first, which
    resolves any active alert explicitly.
    """


class UnknownRuleError(AlertError, KeyError):
    """No rule with that id exists for the tenant."""
