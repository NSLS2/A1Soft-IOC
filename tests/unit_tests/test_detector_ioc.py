"""Unit tests for DetectorIOC acquisition control and max count safety handling."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from a1soft.ioc import DetectorIOC


class FakeDetector:
    """Answers the IOC's TCP commands from memory and records the ACTIONs sent.

    STOP puts the detector in MOVING for ``stop_time`` seconds, then STANDBY.
    """

    def __init__(self):
        self.params = {"state": "STANDBY", "deflX": 0.0}
        self.actions = []
        self.stop_time = 0.0

    async def send_command(
        self, cmd_type, *, action=None, parameter=None, value=None, get_response=True
    ):
        if cmd_type == "ACTION":
            self.actions.append(action)
            if action == "STOP":
                self.params["state"] = "MOVING"
                asyncio.get_running_loop().call_later(
                    self.stop_time, self.params.update, {"state": "STANDBY"}
                )
            return {"values": "OK"}
        return {"values": [{"name": parameter, "value": self.params[parameter]}]}


@pytest.fixture
def detector():
    return FakeDetector()


@pytest.fixture
def ioc(detector):
    """DetectorIOC (no CA server) whose TCP client talks to ``detector``."""
    ioc = DetectorIOC(prefix="TEST:")
    ioc.tcp_client.connected = True
    ioc.tcp_client.send_command = detector.send_command
    return ioc


async def wait_until(condition, timeout=2.0):
    async def poll():
        while not condition():
            await asyncio.sleep(0.001)

    await asyncio.wait_for(poll(), timeout)


async def start_live_monitoring(ioc):
    await ioc.live_monitoring.write("On")
    # Let the loop start: it drops frames queued so far, then waits for new ones
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_acquire_off_stops_acquisition_started_outside_epics(ioc, detector):
    """ACQUIRE=0 must stop the detector even though ACQUIRE is already 0, e.g. when
    the operator started the acquisition from GATE before a scan is staged."""
    detector.params["state"] = "RUNNING"

    await ioc.acquire.write(0)

    assert detector.actions == ["STOP"]
    assert ioc.acquisition_status.value == 0


@pytest.mark.asyncio
async def test_acquire_off_while_stopping_does_not_stop_again(ioc, detector):
    """A second ACQUIRE=0 while the detector is still stopping, e.g. unstage right
    after an emergency stop, must not send another STOP."""
    detector.params["state"] = "RUNNING"
    detector.stop_time = 0.1

    await asyncio.gather(ioc.acquire.write(0), ioc.acquire.write(0))

    assert detector.actions == ["STOP"]


@pytest.mark.asyncio
async def test_max_count_trip_stops_and_turns_off_detector(ioc, detector):
    """A trip must send STOP and DET_OFF even though DET:OFF is still "Yes" from the
    DET_OFF every unstage sends."""
    await ioc.det_off.write("Yes")
    await ioc.acquire.write(1)
    detector.params["state"] = "RUNNING"
    await ioc.max_count_win_size.write(1)
    await start_live_monitoring(ioc)
    detector.actions.clear()

    await ioc.tcp_client._live_queue.put({"max_count": 1000})
    await wait_until(lambda: ioc.live_monitoring.value == "Off")

    assert ioc.max_count_exceeded.value == "Yes"
    assert detector.actions == ["STOP", "DET_OFF"]


@pytest.mark.asyncio
async def test_live_monitor_ignores_frame_queued_before_it_starts(ioc):
    """A live frame queued before monitoring (re)starts, e.g. the one that tripped the
    previous emergency, must not count towards the new average."""
    client = ioc.tcp_client
    window = ioc.max_count_win_size.value
    client._live_queue.put_nowait({"max_count": 1000})

    await start_live_monitoring(ioc)
    for _ in range(window):
        await client._live_queue.put({"max_count": 10})
    await wait_until(lambda: len(ioc._count_queue) == window)

    assert ioc.max_count_exceeded.value == "No"
    await ioc.live_monitoring.write("Off")


@pytest.mark.asyncio
async def test_live_monitor_keeps_running_after_an_error(ioc):
    """An error while handling one live frame must not end max count monitoring."""
    client = ioc.tcp_client
    get_live_data = client.get_live_data
    calls = 0

    async def flaky_get_live_data():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("corrupt live frame")
        return await get_live_data()

    client.get_live_data = flaky_get_live_data
    await start_live_monitoring(ioc)
    await client._live_queue.put({"max_count": 42})

    await wait_until(lambda: ioc.live_max_count.value == 42, timeout=3.0)
    await ioc.live_monitoring.write("Off")


@pytest.mark.asyncio
async def test_missing_final_image_is_not_counted_as_captured(ioc):
    """If the final image never arrives, the acquisition must end (ACQ:STATUS 0)
    without advancing NUM_CAPTURED, so clients fail the trigger instead of recording
    a frame that was never saved."""
    ioc.tcp_client.get_image = AsyncMock(return_value=None)
    ioc.writer._image_queue = asyncio.Queue()
    await ioc.file_capture.write("On", verify_value=False)
    await ioc.acquire.write(1)
    await ioc.state.write("RUNNING")

    await ioc.state.write("STANDBY")

    assert ioc.acquisition_status.value == 0
    assert ioc.num_captured.value == 0
    assert ioc.writer._image_queue.empty()
