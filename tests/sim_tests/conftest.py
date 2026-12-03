"""Fixtures running the real IOC and Ophyd device against a fake GATE server.

Channel Access stays on loopback on non-default ports, so no live PV is reachable.
pyepics reads these settings when Ophyd is first imported; run the simulation tests
in their own pytest process: ``pytest tests/sim_tests``.
"""

import itertools
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import epics.ca

CA_ENV = {
    "EPICS_CA_AUTO_ADDR_LIST": "NO",
    "EPICS_CA_ADDR_LIST": "127.0.0.1",
    "EPICS_CA_SERVER_PORT": "5094",
    "EPICS_CA_REPEATER_PORT": "5095",
    "EPICS_CAS_INTF_ADDR_LIST": "127.0.0.1",
    "EPICS_CAS_SERVER_PORT": "5094",
    "EPICS_CAS_AUTO_BEACON_ADDR_LIST": "NO",
    "EPICS_CAS_BEACON_ADDR_LIST": "127.0.0.1",
}
CA_ISOLATED = epics.ca.libca is None
if CA_ISOLATED:
    os.environ.update(CA_ENV)

import h5py  # noqa: E402
import hdf5plugin  # noqa: E402,F401  (Blosc filter for reading the files)
import pytest  # noqa: E402
from bluesky import RunEngine  # noqa: E402
from bluesky.utils import RunEngineInterrupted  # noqa: E402

from a1soft.device import SpectrumAnalyzerFileStore  # noqa: E402

from .fake_gate import NPIX, WIDTH, FakeGate  # noqa: E402

_prefixes = (f"A1SIM{n}:" for n in itertools.count())


@pytest.fixture(autouse=True)
def _require_isolated_ca():
    if not CA_ISOLATED:
        pytest.skip(
            "Channel Access was initialized before the simulation settings could be "
            "applied; run `pytest tests/sim_tests` on its own"
        )


@pytest.fixture
def gate():
    gate = FakeGate().start()
    yield gate
    gate.close()


@pytest.fixture
def ioc(gate, tmp_path):
    """The A1Soft IOC, connected to ``gate``. Yields its PV prefix."""
    prefix = next(_prefixes)
    with open(tmp_path / "ioc_output.log", "w") as output:
        process = subprocess.Popen(
            [sys.executable, "-m", "a1soft.ioc", "--prefix", prefix,
             "--interfaces", "127.0.0.1"],
            cwd=tmp_path, env={**os.environ, **CA_ENV},
            stdout=output, stderr=subprocess.STDOUT,
        )  # fmt: skip
        try:
            yield prefix
        finally:
            process.terminate()
            process.wait(10)


@pytest.fixture
def analyzer(ioc, tmp_path):
    """SpectrumAnalyzerFileStore named "mbs", synced and set up to write files."""
    device = SpectrumAnalyzerFileStore(ioc, name="mbs")
    device.wait_for_connection(timeout=20)
    deadline = time.monotonic() + 20
    while device.connection_status.get() != 1 or device.num_steps.get() != WIDTH:
        assert time.monotonic() < deadline, "IOC did not connect to the fake GATE"
        time.sleep(0.1)
    device.file_path.set(str(tmp_path / "data")).wait(5)
    device.file_prefix.set("sim").wait(5)
    yield device
    device.destroy()


@pytest.fixture
def RE():
    RE = RunEngine({})
    RE.docs = []
    RE.subscribe(lambda name, doc: RE.docs.append((name, doc)))
    return RE


def run(RE, plan, timeout=30.0):
    """Run ``plan``; fail the test if it is still running after ``timeout`` s.

    Returns the event documents.
    """
    timer = threading.Timer(timeout, RE.request_pause, kwargs={"defer": False})
    RE.docs.clear()
    timer.start()
    try:
        RE(plan)
    except RunEngineInterrupted:
        RE.abort("simulation test timeout")
        pytest.fail(f"plan did not finish within {timeout} s")
    finally:
        timer.cancel()
    return [doc for name, doc in RE.docs if name == "event"]


def event_images(events):
    """Channel 2 value of each event's image, from TOTAL_INTENSITY."""
    return [round(e["data"]["mbs_total_intensity"] / NPIX) for e in events]


def file_frames(analyzer, dataset="data"):
    """Per-frame values of ``dataset`` in the analyzer's last file."""
    path = Path(analyzer.file_path.get()) / analyzer.file_name.get()
    with h5py.File(path, "r") as f:
        values = f[f"entry/instrument/analyzer/{dataset}"][:]
    return [v.flat[0].item() for v in values]


def epics_images(gate, since, num_scans):
    """Expected final image of each acquisition started over EPICS since ``since``."""
    return [
        a["aid"] * 1000 + num_scans
        for a in gate.acquisitions[since:]
        if a["source"] == "EPICS"
    ]
