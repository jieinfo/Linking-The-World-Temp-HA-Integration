"""Bounded transport and independently monitored total-status regressions."""

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.exceptions import HomeAssistantError

from custom_components.linking_the_world_temp_ha import hub as hub_module
from custom_components.linking_the_world_temp_ha import protocol
from custom_components.linking_the_world_temp_ha.health import HealthTracker
from custom_components.linking_the_world_temp_ha.hub import LinkingTempHub
from custom_components.linking_the_world_temp_ha.protocol import AsyncMoorgenClient, tlv
from custom_components.linking_the_world_temp_ha.runtime import ConnectionStage
from tests.native.test_entities import _system_status, _thermostat_status


async def _stall() -> None:
    await asyncio.Event().wait()


def _stalled_client(monkeypatch):
    monkeypatch.setattr(protocol, "WRITE_TIMEOUT", 0.01, raising=False)
    monkeypatch.setattr(protocol, "CLOSE_TIMEOUT", 0.01, raising=False)
    client = AsyncMoorgenClient("127.0.0.1", 9000, "admin", "password")
    writer = Mock()
    writer.drain = AsyncMock(side_effect=_stall)
    writer.wait_closed = AsyncMock(side_effect=_stall)
    client._writer = writer
    client._ready = True
    return client, writer


async def test_stalled_write_aborts_transport_and_releases_lock(monkeypatch):
    client, writer = _stalled_client(monkeypatch)
    with pytest.raises(ConnectionError, match="write timed out"):
        await asyncio.wait_for(client.heartbeat(), 0.1)
    writer.transport.abort.assert_called_once()
    assert not client._ready
    assert not client._write_lock.locked()
    with pytest.raises(ConnectionError, match="not ready"):
        await client.send_command(protocol.TECH_SYSTEM_MAC, 2)


async def test_stalled_close_is_bounded_and_detaches_socket(monkeypatch):
    client, writer = _stalled_client(monkeypatch)
    await asyncio.wait_for(client.close(), 0.1)
    writer.transport.abort.assert_called_once()
    assert client._writer is None
    assert not client._ready
    await client.close()
    assert writer.close.call_count == 1


async def test_cancelled_close_aborts_without_swallowing_cancellation(monkeypatch):
    client, writer = _stalled_client(monkeypatch)
    monkeypatch.setattr(protocol, "CLOSE_TIMEOUT", 1)
    entered = asyncio.Event()

    async def wait_closed():
        entered.set()
        await _stall()

    writer.wait_closed = AsyncMock(side_effect=wait_closed)
    task = asyncio.create_task(client.close())
    await asyncio.wait_for(entered.wait(), 0.1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    writer.transport.abort.assert_called_once()
    assert client._writer is None


async def test_close_while_a_sender_waits_does_not_write_a_stale_socket(monkeypatch):
    client, writer = _stalled_client(monkeypatch)
    writer.wait_closed = AsyncMock()
    await client._write_lock.acquire()
    task = asyncio.create_task(client.heartbeat())
    await asyncio.sleep(0)
    await client.close()
    client._write_lock.release()
    with pytest.raises(ConnectionError, match="closed before write"):
        await task
    writer.write.assert_not_called()


async def test_write_lock_wait_has_the_same_deadline(monkeypatch):
    client, writer = _stalled_client(monkeypatch)
    await client._write_lock.acquire()
    try:
        with pytest.raises(ConnectionError, match="write timed out"):
            await asyncio.wait_for(client.heartbeat(), 0.1)
        writer.write.assert_not_called()
        writer.transport.abort.assert_called_once()
    finally:
        client._write_lock.release()


async def test_stalled_owner_prevents_queued_sender_writing_after_abort(monkeypatch):
    client, writer = _stalled_client(monkeypatch)
    entered = asyncio.Event()

    async def drain():
        entered.set()
        await _stall()

    writer.drain = AsyncMock(side_effect=drain)
    owner = asyncio.create_task(client.heartbeat())
    await entered.wait()
    monkeypatch.setattr(protocol, "WRITE_TIMEOUT", 0.04)
    queued = asyncio.create_task(client.send_command(protocol.TECH_SYSTEM_MAC, 2))
    errors = await asyncio.gather(owner, queued, return_exceptions=True)
    assert isinstance(errors[0], ConnectionError)
    assert isinstance(errors[1], ConnectionError)
    assert writer.write.call_count == 1
    writer.transport.abort.assert_called_once()


async def test_room_reports_do_not_refresh_total_status(hass, mock_config_entry, monkeypatch):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.controller_silence_timeout = 30
    hub._last_system_status_at = 100.0
    hub._last_valid_status_at = 140.0
    monkeypatch.setattr(hub_module, "time", SimpleNamespace(monotonic=lambda: 140.0))
    client = Mock()
    client.request_status = AsyncMock()
    await hub._async_check_system_freshness(client, 140.0)
    client.request_status.assert_awaited_once()
    await hub._async_check_system_freshness(client, 141.0)
    client.request_status.assert_awaited_once()
    with pytest.raises(ConnectionError, match="total-system status"):
        await hub._async_check_system_freshness(client, 151.0)


async def test_pending_poll_can_satisfy_freshness_query(hass, mock_config_entry):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.controller_silence_timeout = 30
    hub._last_system_status_at = 100.0
    hub._last_status_query_at = 140.0
    hub._last_status_query_completed_at = 140.0
    client = Mock()
    client.request_status = AsyncMock()
    await hub._async_check_system_freshness(client, 140.0)
    client.request_status.assert_not_awaited()
    assert hub._system_status_query_at == 140.0


async def test_valid_total_report_clears_freshness_probe(hass, mock_config_entry):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub._system_status_query_at = 100.0
    body = tlv(0x0004, hub.tech_system_mac) + tlv(0x000B, b"\x01")
    body += tlv(0x000A, bytes.fromhex("0101000000013e003200f0010000"))
    await hub._async_status_received(body)
    assert hub._last_system_status_at is not None
    assert hub._system_status_query_at is None
    before = hub._last_system_status_at
    await hub._async_status_received(b"invalid")
    assert hub._last_system_status_at == before


async def test_real_room_and_malformed_reports_never_refresh_total_clock(
    hass, mock_config_entry, monkeypatch
):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    clock = [100.0]
    monkeypatch.setattr(hub_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    await hub._async_status_received(_system_status(hub, power=True))
    clock[0] = 140.0
    await hub._async_status_received(_thermostat_status(hub, "ff00ffffffff01ff"))
    assert hub._last_valid_status_at == 140.0
    assert hub._last_system_status_at == 100.0
    assert hub.status_freshness()["system_status_age_seconds"] == 40.0
    hub._system_status_query_at = 140.0
    await hub._async_status_received(b"bad")
    assert hub._system_status_query_at == 140.0
    await hub._async_status_received(_system_status(hub, power=True))
    assert hub._system_status_query_at is None
    assert hub._last_system_status_at == 140.0


async def test_first_total_status_uses_session_start_and_response_during_query(
    hass, mock_config_entry
):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.controller_silence_timeout = 30
    hub._session_started_at = 100.0
    client = Mock()
    client.request_status = AsyncMock()
    await hub._async_check_system_freshness(client, 129.0)
    client.request_status.assert_not_awaited()

    async def query():
        await hub._async_status_received(_system_status(hub, power=True))

    client.request_status = AsyncMock(side_effect=query)
    await hub._async_check_system_freshness(client, 130.0)
    assert hub._system_status_query_at is None
    assert hub._last_system_status_at is not None


async def test_freshness_probe_disables_cached_command_shortcut(hass, mock_config_entry):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.state.power = "ON"
    assert hub._matches_verified_system_state({"power": "ON"})
    hub._system_status_query_at = 100.0
    assert not hub._matches_verified_system_state({"power": "ON"})


async def test_refresh_grace_starts_after_query_send_and_survives_whole_silence(
    hass, mock_config_entry, monkeypatch
):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.controller_silence_timeout = 30
    hub._session_started_at = 100.0
    hub._last_system_status_at = 100.0
    hub._last_valid_status_at = 100.0
    clock = [140.0]
    monkeypatch.setattr(hub_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    client = Mock()

    async def query():
        clock[0] += 7.0

    client.request_status = AsyncMock(side_effect=query)
    await hub._async_check_system_freshness(client, 140.0)
    assert hub._system_status_query_at == 147.0
    await hub._async_check_system_freshness(client, 151.0)
    with pytest.raises(ConnectionError, match="total-system status"):
        await hub._async_check_system_freshness(client, 157.0)


async def test_session_loop_gives_whole_stream_silence_a_query_and_grace(
    hass, mock_config_entry, monkeypatch
):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.controller_silence_timeout = 30
    hub._last_system_status_at = 100.0
    hub._last_valid_status_at = 100.0
    hub.connected = True
    hub.protocol_verified = True
    hub.health.mark_stage(ConnectionStage.READY)
    clock = [140.0]
    monkeypatch.setattr(hub_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    client = Mock(reader_alive=True)
    client.request_status = AsyncMock()

    async def heartbeat():
        clock[0] = 151.0

    client.heartbeat = AsyncMock(side_effect=heartbeat)
    monkeypatch.setattr(hub_module, "SESSION_IDLE_INTERVAL", 0.001)
    with pytest.raises(ConnectionError, match="total-system status"):
        await hub._async_session_loop(client)
    client.request_status.assert_awaited_once()
    await hub._async_disconnect()
    assert not hub.available
    assert hub.status_freshness()["system_status_age_seconds"] is None


@pytest.mark.usefixtures("enable_custom_integrations")
async def test_connected_without_reports_has_no_fabricated_status_age(setup_integration):
    freshness = setup_integration.hub.status_freshness()
    assert freshness["any_status_age_seconds"] is None
    assert freshness["system_status_age_seconds"] is None


def _ready_hub_with_panel(hass, mock_config_entry, mac_hex: str = "ff00ffffffff01ff"):
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.allow_control = True
    hub.connected = True
    hub.protocol_verified = True
    hub.health.mark_stage(ConnectionStage.READY)
    hub.command_min_interval = 0.0
    hub.command_confirmation_timeout = 1.0
    hub.thermostats[mac_hex] = protocol.ThermostatState(
        mac=bytes.fromhex(mac_hex),
        room_id="r0100",
        target_temperature=21,
        current_temperature=24.0,
        humidity=55,
        power="ON",
        available=True,
    )
    return hub


async def test_disconnect_during_command_min_interval_raises_ha_error_not_attribute_error(
    hass, mock_config_entry, monkeypatch
):
    """A disconnect while pacing a command must not call None.send_command."""
    hub = _ready_hub_with_panel(hass, mock_config_entry)
    hub.command_min_interval = 0.5
    hub._last_command_at = time.monotonic()
    client = Mock()
    client.send_command = AsyncMock()
    client.close = AsyncMock()
    hub._client = client

    sleep_entered = asyncio.Event()
    release_sleep = asyncio.Event()

    async def controlled_sleep(_delay: float) -> None:
        sleep_entered.set()
        await release_sleep.wait()

    monkeypatch.setattr(hub_module.asyncio, "sleep", controlled_sleep)
    task = asyncio.create_task(
        hub.async_set_thermostat_temperature("ff00ffffffff01ff", 23)
    )
    await asyncio.wait_for(sleep_entered.wait(), timeout=0.5)
    await hub._async_disconnect()
    release_sleep.set()

    with pytest.raises(HomeAssistantError, match="主机尚未连接或协议状态尚未验证"):
        await task
    client.send_command.assert_not_awaited()
    assert not hub._pending
    assert [item["result"] for item in hub.health.command_history({})] == [
        "disconnected"
    ]


async def test_stalled_send_command_does_not_block_concurrent_coalescing(
    hass, mock_config_entry
):
    """A slow socket write must not block another command from coalescing into the queue."""
    hub = _ready_hub_with_panel(hass, mock_config_entry)
    mac_hex = "ff00ffffffff01ff"
    send_entered = asyncio.Event()
    release_send = asyncio.Event()

    class _SlowClient:
        async def send_command(self, *_args, **_kwargs) -> None:
            send_entered.set()
            await release_send.wait()

    hub._client = _SlowClient()  # type: ignore[assignment]
    first = asyncio.create_task(hub.async_set_thermostat_temperature(mac_hex, 22))
    try:
        await asyncio.wait_for(send_entered.wait(), timeout=0.5)

        await asyncio.wait_for(
            hub.async_set_thermostat_temperature(mac_hex, 24), timeout=0.2
        )
        assert hub._queued[f"thermostat_{mac_hex}"][0].expected == {
            "target_temperature": "24"
        }
    finally:
        release_send.set()
        await asyncio.wait_for(first, timeout=0.5)


async def test_disconnect_during_inflight_send_preserves_disconnected_trace(
    hass, mock_config_entry
):
    """A failed write after disconnect must not overwrite the disconnected trace result."""
    hub = _ready_hub_with_panel(hass, mock_config_entry)
    mac_hex = "ff00ffffffff01ff"
    send_entered = asyncio.Event()
    release_send = asyncio.Event()

    class _FailingAfterDisconnectClient:
        async def send_command(self, *_args, **_kwargs) -> None:
            send_entered.set()
            await release_send.wait()
            raise ConnectionError("socket closed")

        async def close(self) -> None:
            return None

    hub._client = _FailingAfterDisconnectClient()  # type: ignore[assignment]
    first = asyncio.create_task(hub.async_set_thermostat_temperature(mac_hex, 22))
    await asyncio.wait_for(send_entered.wait(), timeout=0.5)

    await hub._async_disconnect()
    release_send.set()
    with pytest.raises(ConnectionError, match="socket closed"):
        await first

    assert not hub._pending
    assert [item["result"] for item in hub.health.command_history({})] == [
        "disconnected"
    ]


async def test_pending_command_waiting_for_pacing_does_not_poll_or_expire_before_send(
    hass, mock_config_entry, monkeypatch
):
    """A reserved command waiting on command_min_interval must not time out before wire send."""
    hub = _ready_hub_with_panel(hass, mock_config_entry)
    hub.command_min_interval = 0.5
    hub._last_command_at = time.monotonic()
    client = Mock()
    client.send_command = AsyncMock()
    client.request_status = AsyncMock()
    hub._client = client

    sleep_entered = asyncio.Event()
    release_sleep = asyncio.Event()

    async def controlled_sleep(_delay: float) -> None:
        sleep_entered.set()
        await release_sleep.wait()

    monkeypatch.setattr(hub_module.asyncio, "sleep", controlled_sleep)
    task = asyncio.create_task(
        hub.async_set_thermostat_temperature("ff00ffffffff01ff", 23)
    )
    try:
        await asyncio.wait_for(sleep_entered.wait(), timeout=0.5)
        future_now = time.monotonic() + 100.0
        await hub._async_poll_pending_status(future_now)
        await hub._async_expire_pending(future_now)
        client.request_status.assert_not_awaited()
        assert "thermostat_ff00ffffffff01ff" in hub._pending
    finally:
        release_sleep.set()
        await asyncio.wait_for(task, timeout=0.5)
    client.send_command.assert_awaited_once()


async def test_session_loop_wakes_immediately_when_pending_command_confirms(
    hass, mock_config_entry, monkeypatch
):
    """Confirming a pending command dispatches queued work without waiting for poll interval."""
    hub = LinkingTempHub(hass, mock_config_entry, HealthTracker())
    hub.allow_control = True
    hub.connected = True
    hub.protocol_verified = True
    hub.health.mark_stage(ConnectionStage.READY)
    hub.command_min_interval = 0.0
    mac_hex = "ff00ffffffff01ff"
    hub.thermostats[mac_hex] = protocol.ThermostatState(
        mac=bytes.fromhex(mac_hex),
        room_id="r0100",
        target_temperature=21,
        current_temperature=24.0,
        humidity=50,
        power="ON",
        available=True,
    )
    second_sent = asyncio.Event()
    sent: list[int | None] = []

    async def fake_send(_mac, _command, value=None, **_kwargs) -> None:
        sent.append(value)
        if len(sent) == 2:
            second_sent.set()

    client = Mock()
    client.reader_alive = True
    client.heartbeat = AsyncMock()
    client.request_status = AsyncMock()
    client.send_command = AsyncMock(side_effect=fake_send)
    hub._client = client

    # Use a very large active interval so polling would never dispatch in time.
    monkeypatch.setattr(hub_module, "SESSION_ACTIVE_INTERVAL", 30.0)
    monkeypatch.setattr(hub_module, "SESSION_IDLE_INTERVAL", 30.0)

    await hub.async_set_thermostat_temperature(mac_hex, 23)
    await hub.async_set_thermostat_temperature(mac_hex, 25)
    loop_task = asyncio.create_task(hub._async_session_loop(client))
    try:
        await asyncio.sleep(0.05)
        started = time.monotonic()
        hub._confirm_pending(f"thermostat_{mac_hex}", {"target_temperature": "23"})
        await asyncio.wait_for(second_sent.wait(), timeout=0.5)
        assert time.monotonic() - started < 0.5
        assert sent == [46, 50]
    finally:
        hub._stop.set()
        hub._session_wakeup.set()
        await asyncio.wait_for(loop_task, timeout=0.5)
