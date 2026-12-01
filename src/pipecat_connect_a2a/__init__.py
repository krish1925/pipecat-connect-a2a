"""Pipecat integration for Amazon Connect A2A voice."""

from pipecat_connect_a2a.errors import report_fatal_errors
from pipecat_connect_a2a.handshake import (
    ConnectCall,
    HandshakeError,
    accept_connect_call,
    accept_connect_session,
)
from pipecat_connect_a2a.processor import A2ATurnProcessor
from pipecat_connect_a2a.resume import ReconnectableWebSocket, SessionRegistry
from pipecat_connect_a2a.serializer import AmazonConnectA2AFrameSerializer
from pipecat_connect_a2a.tools import ESCALATE_SCHEMA, make_finish_handlers

__all__ = [
    "ESCALATE_SCHEMA",
    "A2ATurnProcessor",
    "AmazonConnectA2AFrameSerializer",
    "ConnectCall",
    "HandshakeError",
    "ReconnectableWebSocket",
    "SessionRegistry",
    "accept_connect_call",
    "accept_connect_session",
    "make_finish_handlers",
    "report_fatal_errors",
]
