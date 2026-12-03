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
    """Answer the n-th GET_IMAGE with frame {"request": n} after latencies[n - 1] s."""
    sent = 0

    def write(msg):
        nonlocal sent
        if b"GET_IMAGE" in msg:
            sent += 1
            asyncio.get_running_loop().call_later(
                latencies[sent - 1],
                tcp_client._data_queue.put_nowait,
                {"request": sent},
            )

    mock_json_writer.write = MagicMock(side_effect=write)
    _prepare_client_for_send(tcp_client, mock_json_writer)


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
async def test_get_image_discards_reply_arriving_after_timeout(
    tcp_client, mock_json_writer
):
    """An image arriving after IMAGE_TIMEOUT belongs to the expired request."""
    tcp_client.IMAGE_TIMEOUT = 0.02
    _serve_images(tcp_client, mock_json_writer, latencies=[0.05, 0.01])

    assert await tcp_client.get_image() is None
    await asyncio.sleep(0.05)  # the late reply to request 1 is now queued

    assert await tcp_client.get_image() == {"request": 2}
