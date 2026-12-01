"""Connect's one voice reconnect: same contextId, new socket, conversation continues."""

import asyncio
from typing import Any

from connect_a2a.simulator import ConnectSimulator
from pipecat_connect_a2a import SessionRegistry
from tests.helpers import KEY, ScriptedBot, build_app, serve


def _statuses(sim: ConnectSimulator) -> list[dict[str, Any]]:
    return [f["result"]["statusUpdate"] for f in sim.rec.frames if "statusUpdate" in f["result"]]


def _completed_turns(sim: ConnectSimulator) -> int:
    return len(_statuses(sim))


async def _turn(sim: ConnectSimulator, text: str, done: int) -> None:
    await sim.send_text(text)
    assert await sim.wait_for(lambda r: _completed_turns(sim) >= done, 10), f"no reply to {text!r}"


async def test_drop_between_turns_resumes_same_bot() -> None:
    registry = SessionRegistry()
    bots: list[ScriptedBot] = []
    async with serve(build_app(registry=registry, events=bots)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await _turn(sim, "hello", 1)
        await sim.drop()  # no close frame -> 1006
        await sim.reconnect()
        await _turn(sim, "again", 2)
        await sim.send_text("bye")
        assert await sim.wait_finish()
        await sim.close()

    assert len(bots) == 1, "reconnect must not start a second bot"
    assert bots[0].heard == ["hello", "again", "bye"]
    task_ids = [s["taskId"] for s in _statuses(sim)]
    assert len(task_ids) == len(set(task_ids)), f"task ids reused: {task_ids}"
    assert not sim.rec.violations, sim.rec.violations
    assert len(registry) == 0


async def test_drop_mid_response_leaves_no_orphan_on_new_socket() -> None:
    registry = SessionRegistry()
    bots: list[ScriptedBot] = []
    async with serve(build_app(registry=registry, events=bots)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await sim.send_text("long")  # 3 s answer
        assert await sim.wait_for(lambda r: len(r.audio) > 0, 5)
        await sim.drop(1012)
        await sim.reconnect()
        await asyncio.sleep(0.5)
        await sim.send_text("bye")
        assert await sim.wait_finish(20)
        await sim.close()

    assert len(bots) == 1
    assert not sim.rec.violations, sim.rec.violations


async def test_second_drop_ends_the_call() -> None:
    registry = SessionRegistry()
    bots: list[ScriptedBot] = []
    async with serve(build_app(registry=registry, events=bots, resume_timeout_secs=1)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await _turn(sim, "hello", 1)
        await sim.drop()
        await sim.reconnect()
        await sim.drop()
        # The pipeline must end and unregister on its own.
        for _ in range(100):
            if len(registry) == 0:
                break
            await asyncio.sleep(0.05)
        assert len(registry) == 0

        # A third connection for the same contextId is a brand-new call.
        sim2 = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim2.connect()
        await _turn(sim2, "hello", 1)
        await sim2.send_text("bye")
        assert await sim2.wait_finish()
        await sim2.close()

    assert len(bots) == 2


async def test_drop_without_reconnect_times_out_and_cleans_up() -> None:
    registry = SessionRegistry()
    async with serve(build_app(registry=registry, resume_timeout_secs=0.5)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await _turn(sim, "hello", 1)
        await sim.drop()
        for _ in range(100):
            if len(registry) == 0:
                break
            await asyncio.sleep(0.05)
    assert len(registry) == 0


async def test_normal_close_does_not_wait_for_reconnect() -> None:
    registry = SessionRegistry()
    async with serve(build_app(registry=registry, resume_timeout_secs=30)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await _turn(sim, "hello", 1)
        await sim.drop(1000)
        for _ in range(40):  # well under the 30 s resume timeout
            if len(registry) == 0:
                break
            await asyncio.sleep(0.05)
    assert len(registry) == 0


async def test_no_registry_means_no_resume() -> None:
    bots: list[ScriptedBot] = []
    async with serve(build_app(events=bots)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await _turn(sim, "hello", 1)
        await sim.drop()
        await sim.reconnect()
        await _turn(sim, "hello", 2)
        await sim.close()
    assert len(bots) == 2


async def test_close_all_sends_service_restart() -> None:
    registry = SessionRegistry()
    async with serve(build_app(registry=registry)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await _turn(sim, "hello", 1)
        await registry.close_all()
        assert await sim.wait_for(lambda r: r.close_code is not None, 5)
    assert sim.rec.close_code == 1012
    assert len(registry) == 0
