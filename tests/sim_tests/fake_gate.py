"""Fake GenAcqTE ("GATE") TCP server implementing the protocol in README.md.

Pixel values identify the acquisition that produced an image: channel 2 (the sum so
far) of acquisition ``aid`` after ``n`` sweeps is ``aid * 1000 + n`` in every pixel.
Channel 2 keeps the previous acquisition's image until a new acquisition completes
its first sweep, like the GATE display keeps the last spectrum.
"""

import asyncio
import json
import threading
import time

import numpy as np

WIDTH = 5  # numSteps
HEIGHT = 4  # numSlice
NPIX = WIDTH * HEIGHT


def _header(*fields: tuple[int, bool]) -> bytes:
    return b"".join(int(v).to_bytes(4, "big", signed=s) for v, s in fields)


class FakeGate:
    """GATE TCP server running on its own event loop thread."""

    def __init__(self, host: str = "127.0.0.1", ports=(1234, 1235, 1236)):
        self.host = host
        self.ports = ports
        self.state = "STANDBY"
        self.params = {
            "endX": 0, "startY": 0, "numSlice": HEIGHT, "endY": 0, "startX": 0,
            "frames": 100, "numSteps": WIDTH, "passEnergy": "PE020",
            "lensMode": "L4Ang0d8", "numScans": 1, "regNum": 1, "totSteps": WIDTH,
            "addFms": 0, "actScans": 0, "dithSteps": 0, "startKe": 10.0,
            "stepSize": 0.1, "endKe": 10.4, "spinOffs": 0.0, "width": 0.4,
            "centreKe": 10.2, "firstEnergy": 10.0, "deflX": 0.0, "deflY": 0.0,
            "dbl10": 0.0, "acqMode": "Fixed", "dateNumber": False, "locDet": False,
            "xtab": False, "spin": False, "regName": "r", "nameString": "n",
            "generatedName": "g", "comment1": "", "startTime": "", "discr": 0,
            "adcMask": 0, "adcOffset": 0, "pCntType": 0, "pcMask": 0,
            "softBinX": 1, "softBinY": 1, "EScaleMult": 1.0, "EScaleMax": 10.4,
            "EScaleMin": 10.0, "YScaleMult": 1.0, "YScaleMax": 1.0,
            "YScaleMin": 0.0, "YScaleName": "y", "XScaleMult": 1.0,
            "XScaleMax": 15.0, "XScaleMin": -15.0, "XScaleName": "x",
            "PsuMode": "M", "OverRArr": "", "OverRange": 0, "SlitNo": "1",
            "Connection": "USB",
        }  # fmt: skip
        # Timing (seconds)
        self.move_time = 0.1
        self.scan_time = 0.3  # per sweep
        self.end_move_time = 0.05
        self.stop_time = 0.1
        self.image_latency = 0.03
        self.slow_image_latency: float | None = None  # one-shot, next GET_IMAGE only
        self.live_period = 0.05
        self.live_after_stop = 0.0  # live frames keep coming while stopping
        # Live max count of normal frames, and the acquisition whose frames exceed it
        self.live_max = 10
        self.trip_aid: int | None = None
        # Acquisitions: {"aid", "source", "end"} with end None, "END" or "STOPPED"
        self.acquisitions: list[dict] = []
        self.events: list[tuple[float, str]] = []
        self.json_connections = 0

        self._ch2 = 0
        self._frame_index = 0
        self._acq_task: asyncio.Task | None = None
        self._live_task: asyncio.Task | None = None
        self._stopping = False
        self._data_writer: asyncio.StreamWriter | None = None
        self._live_writer: asyncio.StreamWriter | None = None
        self._servers: list[asyncio.Server] = []
        self._replies: set[asyncio.Task] = set()
        self._data_free_at = 0.0  # loop time when the data socket is free again
        self._t0 = time.monotonic()
        self.loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> "FakeGate":
        started = threading.Event()
        error: list[BaseException] = []

        def target():
            self.loop = asyncio.new_event_loop()
            try:
                self.loop.run_until_complete(self._start_servers())
            except BaseException as e:
                error.append(e)
                started.set()
                return
            started.set()
            self.loop.run_forever()

        self._thread = threading.Thread(target=target, daemon=True)
        self._thread.start()
        started.wait(5)
        if error:
            raise error[0]
        return self

    async def _start_servers(self):
        handlers = (self._json_client, self._data_client, self._live_client)
        for handler, port in zip(handlers, self.ports):
            self._servers.append(await asyncio.start_server(handler, self.host, port))

    def close(self):
        async def shutdown():
            for server in self._servers:
                server.close()
            tasks = [
                task
                for task in (self._acq_task, self._live_task, *self._replies)
                if task and not task.done()
            ]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for writer in (self._data_writer, self._live_writer):
                if writer:
                    writer.close()

        asyncio.run_coroutine_threadsafe(shutdown(), self.loop).result(5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(5)

    def call(self, fn, *args):
        """Run ``fn(*args)`` on the server loop (e.g. to act like the GATE front panel)."""
        self.loop.call_soon_threadsafe(fn, *args)

    def now(self) -> float:
        return time.monotonic() - self._t0

    def log(self, msg: str):
        self.events.append((self.now(), msg))

    # ------------------------------------------------------------------ sockets
    async def _json_client(self, reader, writer):
        self.json_connections += 1
        try:
            while True:
                line = await reader.readuntil(b"\r\n")
                await self._handle(json.loads(line), writer)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass

    async def _data_client(self, reader, writer):
        self._data_writer = writer
        self._data_free_at = 0.0

    async def _live_client(self, reader, writer):
        self._live_writer = writer

    async def _reply(self, writer, obj):
        writer.write((json.dumps(obj) + "\r\n").encode())
        await writer.drain()

    async def _handle(self, msg, writer):
        cmd, mid, values = msg["cmd"], msg["id"], msg["values"]
        if cmd == "GET":
            names = ["state", *self.params] if values == "*" else [values]
            params = {"state": self.state, **self.params}
            reply = [{"name": n, "value": params[n]} for n in names]
            await self._reply(writer, {"id": mid, "values": reply})
        elif cmd == "SET":
            ((name, raw),) = values.items()
            old = self.params[name]
            if isinstance(old, bool):
                value = raw.lower() in ("true", "1")
            elif isinstance(old, (int, float)):
                value = type(old)(float(raw))
            else:
                value = raw
            self.params[name] = value
            await self._reply(
                writer, {"id": mid, "values": [{"name": name, "value": value}]}
            )
        elif cmd == "ACTION":
            self.log(f"ACTION {values}")
            if values == "START":
                self.start_acquisition("EPICS")
            elif values == "STOP":
                self.stop_acquisition()
            elif values == "GET_IMAGE":
                latency = self.slow_image_latency or self.image_latency
                self.slow_image_latency = None
                # One data socket: replies leave in request order. Timers due at the
                # same time may fire in any order, so keep them 1 ms apart.
                loop = asyncio.get_running_loop()
                self._data_free_at = max(
                    loop.time() + latency, self._data_free_at + 0.001
                )
                image = (self._frame_index, self._ch2)
                reply = asyncio.ensure_future(
                    self._send_image(self._data_writer, self._data_free_at, image)
                )
                self._replies.add(reply)
                reply.add_done_callback(self._replies.discard)
            await self._reply(writer, {"id": mid, "values": "OK"})

    async def _send_image(self, writer, send_at: float, image: tuple[int, int]):
        """Send the image captured at request time on the data connection the request
        was made on, if that connection is still the current one."""
        await asyncio.sleep(send_at - asyncio.get_running_loop().time())
        if writer is not self._data_writer:
            self.log("IMAGE dropped: requested on a closed connection")
            return
        frame_index, value = image
        ch1 = np.full(NPIX, value // 1000, dtype="<u4").tobytes()
        ch2 = np.full(NPIX, value, dtype="<u4").tobytes()
        header = _header(
            (0xF0F0, False), (frame_index, True), (0, False), (0, False),
            (WIDTH, False), (HEIGHT, False), (len(ch1), False),
            (WIDTH, False), (HEIGHT, False), (len(ch2), False),
        )  # fmt: skip
        try:
            writer.write(header + ch1 + ch2)
            await writer.drain()
        except ConnectionError:
            return
        self.log(f"IMAGE ch2={value}")

    # ------------------------------------------------------------------ acquisition
    def start_acquisition(self, source: str):
        if self._acq_task and not self._acq_task.done():
            self.log(f"START from {source} ignored: already acquiring")
            return
        acquisition = {"aid": len(self.acquisitions) + 1, "source": source, "end": None}
        self.acquisitions.append(acquisition)
        self._acq_task = asyncio.ensure_future(self._acquire(acquisition))

    def stop_acquisition(self):
        if self._acq_task and not self._acq_task.done() and not self._stopping:
            self._stopping = True
            self._acq_task.cancel()

    async def _acquire(self, acquisition: dict):
        aid = acquisition["aid"]
        self.log(f"ACQ_BEGIN aid={aid} source={acquisition['source']}")
        self.params["actScans"] = 0
        self._frame_index = 0
        try:
            self.state = "MOVING"
            await asyncio.sleep(self.move_time)
            self.state = "RUNNING"
            self._live_task = asyncio.ensure_future(self._live(aid))
            for sweep in range(1, self.params["numScans"] + 1):
                await asyncio.sleep(self.scan_time)
                self._frame_index += 1
                self._ch2 = aid * 1000 + sweep
                self.params["actScans"] = sweep
            self._live_task.cancel()
            self.state = "MOVING"
            await asyncio.sleep(self.end_move_time)
            acquisition["end"] = "END"
        except asyncio.CancelledError:
            self.state = "MOVING"
            await asyncio.sleep(self.live_after_stop)
            if self._live_task:
                self._live_task.cancel()
            await asyncio.sleep(self.stop_time)
            acquisition["end"] = "STOPPED"
        finally:
            self.state = "STANDBY"
            self._stopping = False
            self.log(f"ACQ_{acquisition['end']} aid={aid}")

    async def _live(self, aid: int):
        index = 0
        while True:
            await asyncio.sleep(self.live_period)
            index += 1
            pixels = np.zeros(NPIX, dtype="<u4")
            pixels[0] = 1000 if aid == self.trip_aid else self.live_max
            payload = pixels.tobytes()
            header = _header(
                (0xF0F0, False), (index, False), (WIDTH, False), (HEIGHT, False),
                (len(payload), False),
            )  # fmt: skip
            try:
                self._live_writer.write(header + payload)
                await self._live_writer.drain()
            except ConnectionError:
                pass
