"""Bluesky scans with the real IOC and Ophyd device against a fake GATE server."""

import time

import pytest
from bluesky.plans import count, scan
from bluesky.utils import FailedStatus

from a1soft.ioc import DetectorTCPClient

from .conftest import epics_images, event_images, file_frames, run


def wait_for(condition, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        time.sleep(0.05)


def test_each_point_records_its_own_acquisition(gate, analyzer, RE):
    since = len(gate.acquisitions)

    events = run(RE, count([analyzer], num=3))

    expected = epics_images(gate, since, num_scans=1)
    assert len(expected) == 3
    assert event_images(events) == expected
    assert file_frames(analyzer) == expected


def test_slow_intermediate_image_does_not_shift_later_frames(gate, analyzer, RE):
    """An intermediate image slower than the IOC waits for must not be returned for
    a later request, which would shift every later point by one acquisition."""
    analyzer.num_scans.set(3).wait(5)
    gate.image_latency = 0.15  # the IOC gives up on intermediate images after 0.1 s
    since = len(gate.acquisitions)
    events = run(RE, count([analyzer], num=1))
    assert event_images(events) == epics_images(gate, since, num_scans=3)

    gate.image_latency = 0.03
    analyzer.num_scans.set(1).wait(5)
    since = len(gate.acquisitions)
    events = run(RE, count([analyzer], num=3))
    expected = epics_images(gate, since, num_scans=1)
    assert event_images(events) == expected
    assert file_frames(analyzer) == expected


def start_gate_acquisition(gate):
    """Start a long acquisition from the GATE front panel; returns its record."""
    gate.scan_time = 5.0
    gate.call(gate.start_acquisition, "GATE")
    wait_for(lambda: gate.state == "RUNNING")
    gate.scan_time = 0.3
    return gate.acquisitions[-1]


def test_stage_waits_for_gate_acquisition_to_stop(gate, analyzer):
    gate_acquisition = start_gate_acquisition(gate)
    gate.stop_time = 1.0  # longer than staging takes without waiting

    analyzer.stage()
    try:
        assert gate_acquisition["end"] == "STOPPED"
        assert gate.state == "STANDBY"
    finally:
        analyzer.unstage()


def test_scan_stops_acquisition_started_from_gate(gate, analyzer, RE):
    """Points record only the acquisitions the scan started, not the one running in
    GATE when the scan began."""
    gate_acquisition = start_gate_acquisition(gate)
    since = len(gate.acquisitions)

    events = run(RE, count([analyzer], num=2))

    assert gate_acquisition["end"] == "STOPPED"
    expected = epics_images(gate, since, num_scans=1)
    assert len(expected) == 2
    assert event_images(events) == expected
    assert file_frames(analyzer) == expected


def test_aggregate_counts_each_acquisition_once(gate, analyzer, RE):
    analyzer.num_scans.set(3).wait(5)
    analyzer.file_mode.set("Aggregate").wait(5)
    since = len(gate.acquisitions)

    run(RE, scan([analyzer], analyzer.deflX, -1, 1, 3))

    assert file_frames(analyzer) == epics_images(gate, since, num_scans=3)
    assert file_frames(analyzer, "deflector_x") == [-1.0, 0.0, 1.0]
    assert file_frames(analyzer, "num_contributions") == [1, 1, 1]


def test_max_count_trip_fails_scan_and_turns_detector_off(gate, analyzer, RE):
    gate.scan_time = 1.0
    gate.live_after_stop = 0.2  # live frames keep arriving while GATE stops
    gate.trip_aid = len(gate.acquisitions) + 2  # second point of the scan

    with pytest.raises(FailedStatus) as failure:
        run(RE, count([analyzer], num=3))

    assert "Max count safety limit exceeded" in str(failure.value.__cause__)
    assert analyzer.live_max_count_exceeded.get() == 1
    # STOP, then DET_OFF once the detector is in STANDBY
    trip = next(t for t, msg in gate.events if msg == "ACTION STOP")
    after_trip = [msg for t, msg in gate.events if t >= trip]
    assert after_trip.index(f"ACQ_STOPPED aid={gate.trip_aid}") < after_trip.index(
        "ACTION DET_OFF"
    )

    # Operator resets the flag; the next scan neither trips on a stale live frame
    # nor needs GATE to be started and stopped by hand
    gate.trip_aid = None
    analyzer.live_max_count_exceeded.set(0).wait(5)
    since = len(gate.acquisitions)
    events = run(RE, count([analyzer], num=2))
    expected = epics_images(gate, since, num_scans=1)
    assert len(expected) == 2
    assert event_images(events) == expected


def test_trigger_fails_when_ioc_rejects_acquisition(gate, analyzer, RE):
    analyzer.live_max_count_exceeded.set(1).wait(5)
    since = len(gate.acquisitions)

    with pytest.raises(FailedStatus) as failure:
        run(RE, count([analyzer], num=1), timeout=10)

    assert "did not start the acquisition" in str(failure.value.__cause__)
    assert gate.acquisitions[since:] == []


def test_trigger_completes_when_acquisition_already_active(gate, analyzer):
    """If another client started an EPICS acquisition just before the trigger, the IOC
    accepts ACQUIRE=1 without publishing ACQ:STATUS=1 again. The trigger must finish
    when that acquisition ends instead of waiting forever."""
    gate.scan_time = 1.0
    since = len(gate.acquisitions)
    analyzer.stage()
    try:
        analyzer.acquire.set(1).wait(5)  # the other client's acquisition
        status = analyzer.trigger()
        status.wait(10)
    finally:
        analyzer.unstage()

    assert len(epics_images(gate, since, num_scans=1)) == 1
    assert file_frames(analyzer) == epics_images(gate, since, num_scans=1)


def test_image_timeout_reconnects_without_mixing_up_images(gate, analyzer, RE):
    """An image request unanswered for IMAGE_TIMEOUT makes the IOC reconnect. That
    point fails because its final image could not be read; later points are right."""
    analyzer.num_scans.set(3).wait(5)
    gate.slow_image_latency = DetectorTCPClient.IMAGE_TIMEOUT + 1  # first intermediate

    with pytest.raises(FailedStatus) as failure:
        run(RE, count([analyzer], num=1), timeout=DetectorTCPClient.IMAGE_TIMEOUT + 20)

    assert "ended without the A1Soft IOC saving a frame" in str(failure.value.__cause__)
    wait_for(lambda: gate.json_connections == 2)  # the IOC reconnected
    # The late image is sent on the old connection
    wait_for(lambda: any("IMAGE dropped" in msg for _, msg in gate.events))

    analyzer.num_scans.set(1).wait(5)
    since = len(gate.acquisitions)
    events = run(RE, count([analyzer], num=2))
    expected = epics_images(gate, since, num_scans=1)
    assert len(expected) == 2
    assert event_images(events) == expected
    assert file_frames(analyzer) == expected
