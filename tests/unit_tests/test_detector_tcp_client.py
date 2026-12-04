"""Unit tests for DetectorTCPClient reconnect and timeout behavior."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from a1soft.ioc import DetectorTCPClient


@pytest.fixture
def tcp_client():
    """Create a DetectorTCPClient without connecting to anything."""
    return DetectorTCPClient(auto_reconnect=False)


@pytest.fixture
def mock_json_writer():
    """Create a mock StreamWriter that accepts writes without error."""
    writer = MagicMock()
    writer.write = MagicMock()
    writer.drain = AsyncMock()
    writer.close = MagicMock()
    writer.wait_closed = AsyncMock()
    return writer


def _prepare_client_for_send(tcp_client, mock_json_writer):
    """Put the tcp_client into a state where send_command can write."""
    tcp_client.connected = True
    tcp_client.json_writer = mock_json_writer


@pytest.mark.asyncio
async def test_cleanup_connections_cancels_pending_responses(tcp_client):
    """_cleanup_connections must cancel all pending futures and clear the dict.

    This is the core fix: during reconnection, orphaned futures would previously
    cause send_command callers (like the sync scan) to hang forever.
    """
    future_a = asyncio.Future()
    future_b = asyncio.Future()
    tcp_client._pending_responses[1] = future_a
    tcp_client._pending_responses[2] = future_b

    await tcp_client._cleanup_connections()

    assert future_a.cancelled()
    assert future_b.cancelled()
    assert tcp_client._pending_responses == {}


@pytest.mark.asyncio
async def test_send_command_returns_none_on_timeout(tcp_client, mock_json_writer):
    """send_command must return None after RESPONSE_TIMEOUT, not hang forever.

    Uses a patched short timeout to keep the test fast.
    """
    _prepare_client_for_send(tcp_client, mock_json_writer)
    tcp_client.RESPONSE_TIMEOUT = 0.1  # Override for test speed

    result = await tcp_client.send_command("GET", parameter="*")

    assert result is None
    assert tcp_client._pending_responses == {}


@pytest.mark.asyncio
async def test_send_command_returns_none_on_cancelled_future(
    tcp_client, mock_json_writer
):
    """send_command must catch CancelledError from an externally cancelled future.

    This happens when _cleanup_connections cancels pending futures during reconnect.
    The CancelledError must NOT propagate up to the caller (e.g. the sync scan).
    """
    _prepare_client_for_send(tcp_client, mock_json_writer)

    async def cancel_pending_after_delay():
        await asyncio.sleep(0.05)
        for future in tcp_client._pending_responses.values():
            if not future.done():
                future.cancel()

    asyncio.create_task(cancel_pending_after_delay())
    result = await tcp_client.send_command("GET", parameter="*")

    assert result is None


@pytest.mark.asyncio
async def test_send_command_returns_response_on_success(tcp_client, mock_json_writer):
    """Happy path: send_command returns the response dict when delivered normally."""
    _prepare_client_for_send(tcp_client, mock_json_writer)
    expected_response = {"id": 0, "cmd": "GET", "values": [{"name": "CenterKE"}]}

    async def deliver_response():
        await asyncio.sleep(0.05)
        # The command ID starts at 0, so the pending future is keyed on 0
        future = tcp_client._pending_responses.get(0)
        if future and not future.done():
            future.set_result(expected_response)

    asyncio.create_task(deliver_response())
    result = await tcp_client.send_command("GET", parameter="CenterKE")

    assert result == expected_response


@pytest.mark.asyncio
async def test_reconnect_unblocks_pending_send_command(tcp_client, mock_json_writer):
    """End-to-end scenario: _cleanup_connections during an in-flight send_command.

    This reproduces the actual bug: the sync scan calls send_command, the TCP
    connection drops mid-flight, _reconnect_loop calls _cleanup_connections,
    and send_command must return None instead of hanging forever.
    """
    _prepare_client_for_send(tcp_client, mock_json_writer)

    async def simulate_reconnect():
        # Wait for send_command to register its pending future
        await asyncio.sleep(0.05)
        assert len(tcp_client._pending_responses) == 1
        # Simulate what _reconnect_loop does
        await tcp_client._cleanup_connections()

    asyncio.create_task(simulate_reconnect())
    result = await tcp_client.send_command("GET", parameter="*")

    assert result is None
    assert tcp_client._pending_responses == {}


@pytest.mark.asyncio
async def test_cleanup_connections_drains_data_queues(tcp_client):
    """_cleanup_connections must drain _data_queue and _live_queue so that
    consumers don't read stale data from a previous connection session."""
    tcp_client._data_queue.put_nowait({"stale": "data_frame_1"})
    tcp_client._data_queue.put_nowait({"stale": "data_frame_2"})
    tcp_client._live_queue.put_nowait({"stale": "live_frame"})

    await tcp_client._cleanup_connections()

    assert tcp_client._data_queue.empty()
    assert tcp_client._live_queue.empty()


def _serve_images(tcp_client, mock_json_writer, latencies):
    """Answer the n-th GET_IMAGE with frame {"request": n} after latencies[n - 1] s.

    Replies keep request order, like the single data socket. Returns the send times.
    """
    sends = []
    last_reply = 0.0

    def write(msg):
        nonlocal last_reply
        if b"GET_IMAGE" in msg:
            loop = asyncio.get_running_loop()
            sends.append(loop.time())
            # Timers due at the same time may fire in any order: keep them 1 ms apart
            last_reply = max(
                loop.time() + latencies[len(sends) - 1], last_reply + 0.001
            )
            loop.call_at(
                last_reply, tcp_client._data_queue.put_nowait, {"request": len(sends)}
            )

    mock_json_writer.write = MagicMock(side_effect=write)
    _prepare_client_for_send(tcp_client, mock_json_writer)
    return sends


@pytest.mark.asyncio
async def test_get_image_reply_stays_paired_after_caller_times_out(
    tcp_client, mock_json_writer
):
    """A caller giving up on a slow image must not leave it for the next request.

    The data socket replies carry no request id; a leftover image would be returned
    for every later request, shifting all saved frames by one.
    """
    _serve_images(tcp_client, mock_json_writer, latencies=[0.05, 0.01])

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(tcp_client.get_image(), timeout=0.01)

    assert await tcp_client.get_image() == {"request": 2}


@pytest.mark.asyncio
async def test_get_image_timeout_reconnects_before_next_request(mock_json_writer):
    """A reply later than IMAGE_TIMEOUT must not be returned for a later request.

    Replies arrive in request order, so a request sent before the late reply arrives
    would take it. The client reconnects instead and sends nothing until reconnected.
    """
    client = DetectorTCPClient()  # auto_reconnect, as in the IOC
    client.IMAGE_TIMEOUT = 0.02
    # Reply 1 arrives 10 ms after its request expired, while a new one would wait
    _serve_images(client, mock_json_writer, latencies=[0.03, 0.01])

    assert await client.get_image() is None
    assert await client.get_image() is None  # reconnect pending: nothing sent
    await asyncio.sleep(0.03)  # the late reply to request 1 arrives
    await client._cleanup_connections()  # first step of the reconnect loop
    _prepare_client_for_send(client, mock_json_writer)  # reconnected

    assert await client.get_image() == {"request": 2}


@pytest.mark.asyncio
async def test_get_image_caller_cancelled_before_its_turn_sends_nothing(
    tcp_client, mock_json_writer
):
    """A caller that gives up while another image request is in flight must not
    leave a request behind to delay later ones, such as the final frame."""
    sends = _serve_images(tcp_client, mock_json_writer, latencies=[0.05, 0.01])
    first = asyncio.ensure_future(tcp_client.get_image())
    await asyncio.sleep(0)  # the first request takes its turn

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(tcp_client.get_image(), timeout=0.01)
    assert await first == {"request": 1}
    await asyncio.sleep(0.03)

    assert len(sends) == 1


@pytest.mark.asyncio
async def test_send_command_propagates_caller_cancellation(
    tcp_client, mock_json_writer
):
    """Cancelling the caller, e.g. an expiring asyncio.wait_for around a state poll,
    must cancel send_command. Swallowing it kept such timeouts from ever firing."""
    _prepare_client_for_send(tcp_client, mock_json_writer)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(
            tcp_client.send_command("GET", parameter="state"), timeout=0.05
        )
    assert tcp_client._pending_responses == {}
