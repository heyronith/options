"""Offline real-data activation gates. Defaults remain fail-closed."""

from optionsbeta.activation.authorization import SessionAuthorization, require_session_authorization
from optionsbeta.activation.inputs import VerifiedActivationInputs, load_verified_inputs
from optionsbeta.activation.readiness import ReadinessPacket, build_readiness_packet
from optionsbeta.activation.scope import DatedAaplScope, require_dated_scope

__all__ = [
    "DatedAaplScope",
    "ReadinessPacket",
    "SessionAuthorization",
    "VerifiedActivationInputs",
    "build_readiness_packet",
    "load_verified_inputs",
    "require_dated_scope",
    "require_session_authorization",
]
