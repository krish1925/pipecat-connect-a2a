"""Survive Connect's one voice reconnect without losing the conversation.

Connect reconnects a voice call once when the socket drops with no close frame
or with 1005/1006/1012/1013/1014: it opens a new connection and sends a new
INIT_SESSION with the same ``contextId``. :class:`ReconnectableWebSocket` sits
between Pipecat's transport and the real socket; when the socket drops it waits
for the replacement instead of ending the pipeline, so the LLM context, the
serializer and the turn counter carry over.

State is in-process: a reconnect only resumes if it reaches the same process.
Route a call's connections to one replica (sticky by ``contextId``), or accept
that a reconnect landing elsewhere starts a fresh session.
"""

import asyncio
from collections.abc import Callable
from typing import Any

from loguru import logger
from starlette.websockets import WebSocket, WebSocketState

from connect_a2a.constants import RECONNECT_CLOSE_CODES, CloseCode


class ResumeRejected(Exception):
    """The session cannot take another socket (closed, or reconnect already used)."""


class ReconnectableWebSocket:
    """A stand-in for Starlette's ``WebSocket`` whose underlying socket can be swapped.

    Implements the subset ``FastAPIWebsocketTransport`` uses: ``receive``,
    ``send_text``, ``send_bytes``, ``close``, ``client_state``,
    ``application_state`` and ``headers``. Frames sent while no socket is
    attached are dropped (Connect discards the old socket's open turn anyway).
    """

    def __init__(
        self,
        websocket: WebSocket,
        *,
        max_reconnects: int = 1,
        resume_timeout_secs: float = 10.0,
        on_resume: Callable[[], None] | None = None,
    ) -> None:
        self._ws = websocket
        self._max = max_reconnects
        self._timeout = resume_timeout_secs
        self.on_resume = on_resume
        self.reconnects_used = 0
        self._gap = False
        self._final = False
        self._attached = asyncio.Event()
        self._released = asyncio.Event()

    # -- state ---------------------------------------------------------------
    @property
    def can_resume(self) -> bool:
        return not self._final and self.reconnects_used < self._max

    @property
    def finished(self) -> bool:
        return self._final

    @property
    def client_state(self) -> WebSocketState:
        return WebSocketState.DISCONNECTED if self._final else WebSocketState.CONNECTED

    @property
    def application_state(self) -> WebSocketState:
        return WebSocketState.DISCONNECTED if self._final else WebSocketState.CONNECTED

    @property
    def headers(self) -> Any:
        return self._ws.headers

    # -- swapping ------------------------------------------------------------
    def attach(self, websocket: WebSocket) -> asyncio.Event:
        """Use ``websocket`` from now on. Returns an event set when it is no longer used.

        The endpoint that accepted ``websocket`` must stay alive until then.
        """
        if not self.can_resume:
            raise ResumeRejected("session closed or reconnect already used")
        self._released.set()  # the old endpoint may return
        self._ws = websocket
        self.reconnects_used += 1
        self._gap = False
        self._released = asyncio.Event()
        self._attached.set()
        if self.on_resume:
            self.on_resume()
        logger.info(f"a2a: resumed on a new socket (reconnect {self.reconnects_used})")
        return self._released

    def _end(self) -> None:
        self._final = True
        self._released.set()
        self._attached.set()  # wake any waiter

    async def _wait_for_replacement(self, old: WebSocket) -> bool:
        if self._ws is not old:
            return True  # the new connection already attached
        self._gap = True
        self._attached.clear()
        try:
            await asyncio.wait_for(self._attached.wait(), self._timeout)
        except TimeoutError:
            logger.warning("a2a: socket dropped and Connect did not reconnect in time")
            return False
        return not self._final and self._ws is not old

    # -- I/O -----------------------------------------------------------------
    async def receive(self) -> dict[str, Any]:
        while True:
            ws = self._ws
            try:
                msg: dict[str, Any] = dict(await ws.receive())
            except RuntimeError:  # receive on a socket that is already gone
                msg = {"type": "websocket.disconnect", "code": CloseCode.ABNORMAL}
            if msg["type"] != "websocket.disconnect":
                return msg
            if ws is not self._ws:
                continue  # already swapped while we were reading the old one
            code = int(msg.get("code") or CloseCode.NO_STATUS)
            if self._final or code not in RECONNECT_CLOSE_CODES or not self.can_resume:
                self._end()
                return msg
            logger.info(f"a2a: socket dropped ({code}); waiting for Connect to reconnect")
            if not await self._wait_for_replacement(ws):
                self._end()
                return msg

    async def _send(self, data: str | bytes) -> None:
        if self._final:
            raise RuntimeError("websocket closed")
        if self._gap:
            return
        ws = self._ws
        try:
            if isinstance(data, bytes):
                await ws.send_bytes(data)
            else:
                await ws.send_text(data)
        except Exception:
            if ws is self._ws and self.can_resume:
                self._gap = True  # receive() will learn the close code and decide
                return
            if ws is not self._ws:
                return  # old socket; the new one is already live
            raise

    async def send_text(self, data: str) -> None:
        await self._send(data)

    async def send_bytes(self, data: bytes) -> None:
        await self._send(data)

    async def close(self, code: int = CloseCode.NORMAL, reason: str | None = None) -> None:
        """Close for good. Use 1012 (``CloseCode.SERVICE_RESTART``) on deploys."""
        ws = self._ws
        self._end()
        try:
            await ws.close(code=code, reason=reason)
        except Exception:
            pass

    async def wait_released(self) -> None:
        await self._released.wait()


class SessionRegistry:
    """Live calls by ``contextId``, so a reconnect can find its session."""

    def __init__(self) -> None:
        self._calls: dict[str, Any] = {}

    def get(self, context_id: str | None) -> Any:
        return self._calls.get(context_id) if context_id else None

    def add(self, context_id: str, call: Any) -> None:
        self._calls[context_id] = call

    def remove(self, context_id: str) -> None:
        self._calls.pop(context_id, None)

    def __len__(self) -> int:
        return len(self._calls)

    async def close_all(self, code: int = CloseCode.SERVICE_RESTART) -> None:
        """Close every live call, e.g. on SIGTERM during a deploy (Connect expects 1012)."""
        for call in list(self._calls.values()):
            await call.websocket.close(code=code)
        self._calls.clear()
