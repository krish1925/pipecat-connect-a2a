"""WebSocket handshake: auth, extension echo, INIT_SESSION, wait for READY."""

import asyncio
import json
from dataclasses import dataclass, field
from typing import Any

from fastapi import WebSocket
from fastapi.responses import PlainTextResponse
from loguru import logger

from connect_a2a import (
    CloseCode,
    ProtocolError,
    TraceContext,
    builders,
    check_bearer,
    parse_event,
)
from connect_a2a.capture import CaptureWriter
from connect_a2a.constants import EXTENSION_URI, EXTENSIONS_HEADER, SUPPORTED_SAMPLE_RATES
from connect_a2a.events import ChannelStateEvent, InitSessionEvent
from connect_a2a.models import InitSession
from pipecat_connect_a2a.resume import ReconnectableWebSocket, ResumeRejected, SessionRegistry
from pipecat_connect_a2a.serializer import AmazonConnectA2AFrameSerializer


class HandshakeError(Exception):
    pass


async def _deny(websocket: WebSocket) -> None:
    """Refuse the upgrade with HTTP 401 (Connect expects 401/403 and does not retry them).

    Falls back to closing before accept, which servers turn into HTTP 403, when
    the ASGI server lacks the WebSocket denial-response extension.
    """
    try:
        await websocket.send_denial_response(
            PlainTextResponse(
                "unauthorized", status_code=401, headers={"WWW-Authenticate": "Bearer"}
            )
        )
    except RuntimeError:
        await websocket.close(code=CloseCode.POLICY_VIOLATION)


@dataclass
class _Handshake:
    event: InitSessionEvent
    context_id: str
    trace_ctx: TraceContext
    out_rate: int


async def _handshake(
    websocket: WebSocket,
    *,
    api_key: str,
    counter_propose_output_rate: int | None,
    timeout_secs: float,
    registry: SessionRegistry | None = None,
    capture: CaptureWriter | None = None,
) -> _Handshake:
    """Auth, INIT_SESSION, INIT_SESSION_RESPONSE, READY. Raises HandshakeError."""
    if counter_propose_output_rate not in (None, *SUPPORTED_SAMPLE_RATES):
        raise ValueError(f"unsupported output rate {counter_propose_output_rate}")
    headers = dict(websocket.headers)
    if not check_bearer(headers, api_key):
        await _deny(websocket)
        raise HandshakeError("bad or missing bearer token")

    await websocket.accept(headers=[(EXTENSIONS_HEADER.lower().encode(), EXTENSION_URI.encode())])
    trace_ctx = TraceContext.from_headers(headers.get("traceparent"), headers.get("tracestate"))

    async def recv() -> Any:
        raw = await asyncio.wait_for(websocket.receive_text(), timeout_secs)
        if capture is not None:
            capture.record("in", raw)
        return parse_event(raw)

    try:
        first = await recv()
        if not isinstance(first, InitSessionEvent):
            raise HandshakeError(f"expected INIT_SESSION first, got {type(first).__name__}")
        init = first.init
        if not init.is_voice:
            raise HandshakeError("session has no audio configuration; this server is voice-only")
        assert init.audio_input_configuration is not None
        context_id = first.context_id or builders.new_id("ctx-")

        # A reconnect must keep the rate already negotiated for this call.
        live = registry.get(context_id) if registry else None
        counter = live.counter_rate if live is not None else counter_propose_output_rate

        out_cfg = init.audio_output_configuration
        out_rate = counter or (
            out_cfg.sample_rate_hertz
            if out_cfg
            else init.audio_input_configuration.sample_rate_hertz
        )
        reply = json.dumps(
            builders.init_session_response(first.request_id, context_id, output_sample_rate=counter)
        )
        if capture is not None:
            capture.record("out", reply)
        await websocket.send_text(reply)
        while True:
            ev = await recv()
            if isinstance(ev, ChannelStateEvent) and ev.ready:
                break
            logger.debug(f"a2a handshake: ignoring {type(ev).__name__} before READY")
    except (TimeoutError, ProtocolError, HandshakeError) as e:
        await websocket.close(code=CloseCode.INTERNAL_ERROR)
        raise HandshakeError(str(e)) from e
    return _Handshake(first, context_id, trace_ctx, out_rate)


def _serializer(
    hs: _Handshake,
    send: Any,
    params: AmazonConnectA2AFrameSerializer.InputParams | None,
) -> AmazonConnectA2AFrameSerializer:
    init = hs.event.init
    assert init.audio_input_configuration is not None
    params = params or AmazonConnectA2AFrameSerializer.InputParams()
    params = params.model_copy(
        update={
            "audio_in_sample_rate": init.audio_input_configuration.sample_rate_hertz,
            "audio_out_sample_rate": hs.out_rate,
        }
    )
    return AmazonConnectA2AFrameSerializer(
        context_id=hs.context_id,
        send=send,
        params=params,
        trace_context=hs.trace_ctx,
        supported_finish_types=[str(t) for t in init.supported_finish_types],
    )


async def accept_connect_session(
    websocket: WebSocket,
    *,
    api_key: str,
    params: AmazonConnectA2AFrameSerializer.InputParams | None = None,
    counter_propose_output_rate: int | None = None,
    timeout_secs: float = 10.0,
    capture: CaptureWriter | None = None,
) -> tuple[AmazonConnectA2AFrameSerializer, InitSession]:
    """Authenticate the upgrade, run the handshake and return a ready serializer.

    No reconnect support; use :func:`accept_connect_call` for that. Rejects the
    upgrade on a wrong bearer token, answers INIT_SESSION_RESPONSE (echoing the
    request id), waits for CHANNEL_STATE READY, then returns. Pass
    ``counter_propose_output_rate`` (8000, 16000 or 24000) to ask Connect to play
    the bot's audio at that rate.
    """
    hs = await _handshake(
        websocket,
        api_key=api_key,
        counter_propose_output_rate=counter_propose_output_rate,
        timeout_secs=timeout_secs,
        capture=capture,
    )
    ser = _serializer(hs, websocket.send_text, params)
    ser.capture = capture
    return ser, hs.event.init


@dataclass
class ConnectCall:
    """One voice call, possibly spanning two sockets.

    Give ``websocket`` (not the raw socket) to ``FastAPIWebsocketTransport``.
    If ``resumed`` is true this connection is a reconnect of a call whose
    pipeline is already running: don't build a pipeline, just
    ``await call.wait_released()`` and return.
    """

    serializer: AmazonConnectA2AFrameSerializer
    init: InitSession
    websocket: ReconnectableWebSocket
    counter_rate: int | None
    registry: SessionRegistry | None = None
    resumed: bool = False
    _released: asyncio.Event | None = field(default=None, repr=False)

    @property
    def context_id(self) -> str:
        return self.serializer.context_id

    async def wait_released(self) -> None:
        if self._released is not None:
            await self._released.wait()
        else:
            await self.websocket.wait_released()

    async def close(self, code: int = CloseCode.NORMAL) -> None:
        """Call when the pipeline has ended. Unregisters the call and closes the socket."""
        if self.registry is not None and self.registry.get(self.context_id) is self:
            self.registry.remove(self.context_id)
        if not self.websocket.finished:
            await self.websocket.close(code=code)


async def accept_connect_call(
    websocket: WebSocket,
    *,
    api_key: str,
    registry: SessionRegistry | None = None,
    params: AmazonConnectA2AFrameSerializer.InputParams | None = None,
    counter_propose_output_rate: int | None = None,
    timeout_secs: float = 10.0,
    resume_timeout_secs: float = 10.0,
    capture: CaptureWriter | None = None,
) -> ConnectCall:
    """Like :func:`accept_connect_session`, plus Connect's one voice reconnect.

    With a ``registry``, an INIT_SESSION for a ``contextId`` that is still live
    reattaches this socket to the running call and returns it with
    ``resumed=True``. Without one, every connection is a new call.

    Pass ``capture`` (a :class:`~connect_a2a.capture.CaptureWriter`) to record
    every frame, handshake included. On a reconnect the resumed call keeps
    writing to its original capture; this connection's handshake goes to the
    ``capture`` passed here.
    """
    hs = await _handshake(
        websocket,
        api_key=api_key,
        counter_propose_output_rate=counter_propose_output_rate,
        timeout_secs=timeout_secs,
        registry=registry,
        capture=capture,
    )
    live: ConnectCall | None = registry.get(hs.context_id) if registry else None
    if live is not None:
        try:
            released = live.websocket.attach(websocket)
        except ResumeRejected as e:
            await websocket.close(code=CloseCode.INTERNAL_ERROR)
            raise HandshakeError(f"reconnect for {hs.context_id} rejected: {e}") from e
        live.serializer.on_resume(hs.trace_ctx)
        return ConnectCall(
            serializer=live.serializer,
            init=hs.event.init,
            websocket=live.websocket,
            counter_rate=live.counter_rate,
            registry=None,  # the original handler owns cleanup
            resumed=True,
            _released=released,
        )

    proxy = ReconnectableWebSocket(
        websocket,
        max_reconnects=1 if registry is not None else 0,
        resume_timeout_secs=resume_timeout_secs,
    )
    ser = _serializer(hs, proxy.send_text, params)
    ser.capture = capture
    call = ConnectCall(
        serializer=ser,
        init=hs.event.init,
        websocket=proxy,
        counter_rate=counter_propose_output_rate,
        registry=registry,
    )
    if registry is not None:
        registry.add(hs.context_id, call)
    return call
