"""Tests for the native integration config flow."""

from __future__ import annotations

import unittest
from time import monotonic

import pytest
import voluptuous as vol
from homeassistant.config_entries import ConfigEntryState, OptionsFlowWithReload
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.selector import TextSelector, TextSelectorType
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.linking_the_world_temp_ha.config_flow import (
    LinkingOptionsFlow,
    _connection_schema,
    _normalize_connection_data,
    _reauth_schema,
    _validate_host,
)
from custom_components.linking_the_world_temp_ha.const import DOMAIN
from custom_components.linking_the_world_temp_ha.protocol import (
    AuthenticationRejected,
    HandshakeTimeout,
    IncompatibleProtocol,
    LoginTimeout,
    TcpConnectError,
)
from tests.helpers import FakeControllerBehavior, FakeMC7021Server

try:
    from voluptuous_serialize import convert
except ImportError:
    convert = None


@unittest.skipUnless(convert is not None, "Home Assistant test runtime is unavailable")
class ConfigFlowTest(unittest.TestCase):
    """Verify frontend serialization and submitted-value validation."""

    def test_connection_schema_can_be_serialized_for_frontend(self) -> None:
        """The config form must be serializable by Home Assistant's frontend API."""
        self.assertTrue(
            convert(_connection_schema(), custom_serializer=cv.custom_serializer)
        )

    def test_connection_data_is_normalized_after_submission(self) -> None:
        """Strict validation remains in place after using serializable form fields."""
        normalized = _normalize_connection_data(
            {
                "host": " 192.168.10.246 ",
                "port": 9000,
                "username": "admin",
                "password": "secret",
                "client_id": "FF9549D5891998E5",
                "tech_system_mac": "FF:00:FF:FF:FF:FF:00:FF",
            }
        )

        self.assertEqual(normalized["host"], "192.168.10.246")
        self.assertEqual(normalized["client_id"], "ff9549d5891998e5")
        self.assertEqual(normalized["tech_system_mac"], "ff00ffffffff00ff")
        self.assertEqual(_validate_host("MC7021.LOCAL."), "mc7021.local")
        self.assertEqual(_validate_host("MC7021"), "mc7021")
        self.assertEqual(_validate_host("controller-01"), "controller-01")
        self.assertEqual(_validate_host("2001:0DB8::1"), "2001:db8::1")

    def test_invalid_connection_data_is_rejected(self) -> None:
        """Submitted connection values still receive strict validation."""
        valid = {
            "host": "192.168.10.246",
            "port": 9000,
            "username": "admin",
            "password": "secret",
            "client_id": "ff9549d5891998e5",
            "tech_system_mac": "ff00ffffffff00ff",
        }
        for field, value in (
            ("host", "not a host"),
            ("host", "-bad"),
            ("host", "bad-"),
            ("host", "a..b"),
            ("host", "mc7021:9000"),
            ("host", "http://mc7021"),
            ("client_id", "invalid"),
            ("tech_system_mac", "invalid"),
        ):
            with self.subTest(field=field, value=value):
                data = dict(valid)
                data[field] = value
                with self.assertRaises((ValueError, vol.Invalid)):
                    _normalize_connection_data(data)

    def test_password_fields_use_password_selector(self) -> None:
        """Both connection and reauth forms mask password inputs via TextSelector."""
        for schema in (_connection_schema(), _reauth_schema({"username": "admin"})):
            validators = {key.schema: validator for key, validator in schema.schema.items()}
            password_validator = validators["password"]
            self.assertIsInstance(password_validator, TextSelector)
            self.assertEqual(password_validator.config["type"], TextSelectorType.PASSWORD)


if __name__ == "__main__":
    unittest.main()


pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


def _connection_data(host: str = "192.168.10.246") -> dict[str, object]:
    return {
        "host": host,
        "port": 9000,
        "username": "admin",
        "password": "secret",
        "client_id": "ff9549d5891998e5",
        "tech_system_mac": "ff00ffffffff00ff",
    }


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TcpConnectError("refused"), "cannot_connect"),
        (HandshakeTimeout("hello timed out"), "handshake_failed"),
        (LoginTimeout("login timed out"), "login_timeout"),
        (AuthenticationRejected("rejected"), "invalid_auth"),
        (IncompatibleProtocol("unknown reply"), "protocol_incompatible"),
    ],
)
async def test_user_flow_maps_typed_connection_errors(
    hass, monkeypatch, error, expected
) -> None:
    """Every expected transport failure has a stable localized flow error."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    async def fail_validation(_data) -> None:
        raise error

    monkeypatch.setattr(config_flow, "_async_validate_connection", fail_validation)
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": "user"}, data=_connection_data()
    )

    assert result["type"] == "form"
    assert result["errors"] == {"base": expected}


async def test_user_flow_rejects_captured_wrong_password_immediately(
    hass, monkeypatch
) -> None:
    """An explicit controller rejection must not wait for the login timeout."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    async def reject_password(_data) -> None:
        raise AuthenticationRejected("MC7021 rejected the supplied credentials")

    monkeypatch.setattr(config_flow, "_async_validate_connection", reject_password)
    started = monotonic()
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": "user"}, data=_connection_data()
    )

    assert monotonic() - started < 0.5
    assert result["type"] == "form"
    assert result["errors"] == {"base": "invalid_auth"}


async def test_user_flow_uses_the_captured_rejection_without_waiting_for_timeout(
    hass, socket_enabled,
) -> None:
    """The packet-proven kind=2/opcode=5 rejection maps straight to invalid_auth."""
    from custom_components.linking_the_world_temp_ha.protocol import YasHcpFrame, tlv

    server = FakeMC7021Server(
        FakeControllerBehavior(
            login_reply=YasHcpFrame(2, 5, 0, tlv(0x031C, b"\x01")).encode(),
            close_after_stage="login",
        )
    )
    await server.async_start()
    try:
        data = _connection_data(server.host)
        data["port"] = server.port
        started = monotonic()
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}, data=data
        )
        assert monotonic() - started < 0.5
        assert result["type"] == "form"
        assert result["errors"] == {"base": "invalid_auth"}
    finally:
        await server.async_stop()


async def test_reauth_only_requests_credentials_and_updates_same_entry(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Reauth validates credentials then reloads the existing entry in place."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(
        mock_config_entry,
        unique_id=f"{mock_config_entry.data['host']}:{mock_config_entry.data['port']}",
    )
    calls: list[dict[str, object]] = []

    async def validate(data) -> None:
        calls.append(dict(data))

    monkeypatch.setattr(config_flow, "_async_validate_connection", validate)
    reloaded: list[str] = []
    monkeypatch.setattr(hass.config_entries, "async_schedule_reload", reloaded.append)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reauth", "entry_id": mock_config_entry.entry_id},
        data=dict(mock_config_entry.data),
    )

    assert result["type"] == "form"
    assert result["step_id"] == "reauth_confirm"
    assert set(result["data_schema"].schema) == {"username", "password"}

    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        user_input={"username": "new-admin", "password": "new-secret"},
    )

    assert result["type"] == "abort"
    assert result["reason"] == "reauth_successful"
    assert reloaded == [mock_config_entry.entry_id]
    assert mock_config_entry.data["username"] == "new-admin"
    assert mock_config_entry.data["password"] == "new-secret"
    assert len(hass.config_entries.async_entries(DOMAIN)) == 1
    assert calls == [
        {
            **dict(mock_config_entry.data),
            "username": "new-admin",
            "password": "new-secret",
        }
    ]


async def test_reauth_rejection_keeps_existing_credentials_and_shows_error(
    hass, mock_config_entry, monkeypatch
) -> None:
    """A failed reauth form stays editable without mutating the config entry."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(
        mock_config_entry,
        unique_id=f"{mock_config_entry.data['host']}:{mock_config_entry.data['port']}",
    )
    original = dict(mock_config_entry.data)

    async def reject(_data) -> None:
        raise AuthenticationRejected("rejected")

    monkeypatch.setattr(config_flow, "_async_validate_connection", reject)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reauth", "entry_id": mock_config_entry.entry_id},
        data=original,
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], user_input={"username": "wrong", "password": "wrong"}
    )

    assert result["type"] == "form"
    assert result["errors"] == {"base": "invalid_auth"}
    assert dict(mock_config_entry.data) == original

    defaults = {
        key.schema: key.default()
        for key in result["data_schema"].schema
    }
    assert defaults == {"username": "wrong", "password": "wrong"}


async def test_reauth_updates_and_schedules_single_reload_without_update_listener(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Reauth uses async_update_reload_and_abort without requiring an update listener."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(
        mock_config_entry,
        unique_id=f"{mock_config_entry.data['host']}:{mock_config_entry.data['port']}",
    )
    assert not mock_config_entry.update_listeners
    reloaded: list[str] = []
    monkeypatch.setattr(hass.config_entries, "async_schedule_reload", reloaded.append)

    async def validate(_data) -> None:
        return None

    monkeypatch.setattr(config_flow, "_async_validate_connection", validate)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reauth", "entry_id": mock_config_entry.entry_id},
        data=dict(mock_config_entry.data),
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        user_input={"username": "new-admin", "password": "new-secret"},
    )
    await hass.async_block_till_done()

    assert result["type"] == "abort"
    assert result["reason"] == "reauth_successful"
    assert reloaded == [mock_config_entry.entry_id]


async def test_user_flow_creates_a_normalized_entry_after_a_real_handshake(
    hass, socket_enabled
) -> None:
    """The user form creates one stable entry after the captured TCP handshake."""
    server = FakeMC7021Server()
    await server.async_start()
    try:
        data = _connection_data(server.host)
        data["port"] = server.port
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}, data=data
        )
    finally:
        await server.async_stop()

    assert result["type"] == "create_entry"
    assert result["title"] == f"Linking The World Temp HA ({server.host})"
    assert result["data"]["client_id"] == "ff9549d5891998e5"
    assert result["data"]["tech_system_mac"] == "ff00ffffffff00ff"


async def test_user_flow_rejects_normalized_duplicate_before_connecting(
    hass, monkeypatch
) -> None:
    """Equivalent address spelling must abort without logging in again."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    existing = MockConfigEntry(
        domain=DOMAIN,
        data=_connection_data("mc7021.local"),
        unique_id="mc7021.local:9000",
    )
    existing.add_to_hass(hass)

    async def unexpected_validation(_data) -> None:
        pytest.fail("a duplicate controller must be rejected before network validation")

    monkeypatch.setattr(
        config_flow, "_async_validate_connection", unexpected_validation
    )
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
        data=_connection_data("  MC7021.LOCAL  "),
    )

    assert result["type"] == "abort"
    assert result["reason"] == "already_configured"


async def test_reconfigure_updates_the_same_entry_and_rejects_duplicate_target(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Reconfigure preserves entities and refuses another entry's controller."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(mock_config_entry, unique_id="10.0.0.1:9000")

    async def validate(_data) -> None:
        return None

    monkeypatch.setattr(config_flow, "_async_validate_connection", validate)
    reloaded: list[str] = []
    monkeypatch.setattr(hass.config_entries, "async_schedule_reload", reloaded.append)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reconfigure", "entry_id": mock_config_entry.entry_id},
        data=None,
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], user_input=_connection_data("10.0.0.2")
    )

    assert result["type"] == "abort"
    assert result["reason"] == "reconfigure_successful"
    assert mock_config_entry.data["host"] == "10.0.0.2"
    assert mock_config_entry.unique_id == "10.0.0.2:9000"
    assert reloaded == [mock_config_entry.entry_id]

    duplicate = mock_config_entry.__class__(
        domain=DOMAIN,
        data=_connection_data("10.0.0.3"),
        unique_id="10.0.0.4:9000",
    )
    duplicate.add_to_hass(hass)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reconfigure", "entry_id": mock_config_entry.entry_id},
        data=None,
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], user_input=_connection_data("10.0.0.4")
    )
    assert result["type"] == "abort"
    assert result["reason"] == "already_configured"


async def test_reconfigure_rejects_normalized_duplicate_before_connecting(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Reconfigure cannot contact an address already owned by another entry."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    duplicate = MockConfigEntry(
        domain=DOMAIN,
        data=_connection_data("controller.local"),
        unique_id="controller.local:9000",
    )
    duplicate.add_to_hass(hass)

    async def unexpected_validation(_data) -> None:
        pytest.fail("duplicate reconfiguration must abort before connecting")

    monkeypatch.setattr(
        config_flow, "_async_validate_connection", unexpected_validation
    )
    flow = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reconfigure", "entry_id": mock_config_entry.entry_id},
        data=None,
    )
    result = await hass.config_entries.flow.async_configure(
        flow["flow_id"], user_input=_connection_data("CONTROLLER.LOCAL")
    )

    assert result["type"] == "abort"
    assert result["reason"] == "already_configured"


async def test_options_flow_validates_runtime_safety_ranges(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Options use OptionsFlowWithReload, expose safety defaults, and reject invalid values."""
    assert issubclass(LinkingOptionsFlow, OptionsFlowWithReload)
    mock_config_entry.add_to_hass(hass)
    reloaded: list[str] = []
    monkeypatch.setattr(hass.config_entries, "async_schedule_reload", reloaded.append)
    result = await hass.config_entries.options.async_init(mock_config_entry.entry_id)
    assert result["type"] == "form"
    assert result["step_id"] == "init"
    option_names = {str(marker) for marker in result["data_schema"].schema}
    assert "enable_experimental_energy_control" not in option_names

    with pytest.raises((vol.Invalid, ValueError)):
        await hass.config_entries.options.async_configure(
            result["flow_id"],
            user_input={
                "allow_control": True,
                "command_min_interval": 0,
                "command_confirmation_timeout": 0.5,
                "controller_silence_timeout": 30,
                "thermostat_offline_after": 0,
            },
        )

    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            "allow_control": False,
            "command_min_interval": 1,
            "command_confirmation_timeout": 3,
            "controller_silence_timeout": 60,
            "thermostat_offline_after": 60,
        },
    )
    assert result["type"] == "create_entry"
    assert result["data"]["allow_control"] is False
    assert "enable_experimental_energy_control" not in result["data"]
    assert reloaded == [mock_config_entry.entry_id]


async def test_user_flow_labels_invalid_and_unexpected_input_without_tracebacks(
    hass, monkeypatch
) -> None:
    """Both invalid local fields and unexpected validation faults stay user-safe."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    invalid = _connection_data()
    invalid["host"] = " "
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": "user"}, data=invalid
    )
    assert result["errors"] == {"base": "invalid_config"}

    async def explode(_data) -> None:
        raise RuntimeError("unreachable controller")

    monkeypatch.setattr(config_flow, "_async_validate_connection", explode)
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": "user"}, data=_connection_data("10.0.0.9")
    )
    assert result["errors"] == {"base": "unknown"}
    assert config_flow._connection_error_key(RuntimeError()) is None


async def test_reconfigure_and_reauth_keep_unknown_validation_failures_in_the_form(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Credential and address errors never mutate an entry before validation passes."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(mock_config_entry, unique_id="10.0.0.1:9000")

    async def explode(_data) -> None:
        raise RuntimeError("unexpected")

    monkeypatch.setattr(config_flow, "_async_validate_connection", explode)
    reconfigure = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reconfigure", "entry_id": mock_config_entry.entry_id},
        data=None,
    )
    result = await hass.config_entries.flow.async_configure(
        reconfigure["flow_id"], user_input=_connection_data("10.0.0.2")
    )
    assert result["errors"] == {"base": "unknown"}

    invalid_reconfigure = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reconfigure", "entry_id": mock_config_entry.entry_id},
        data=None,
    )
    invalid = _connection_data()
    invalid["host"] = " "
    result = await hass.config_entries.flow.async_configure(
        invalid_reconfigure["flow_id"], user_input=invalid
    )
    assert result["errors"] == {"base": "invalid_config"}

    reauth = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reauth", "entry_id": mock_config_entry.entry_id},
        data=dict(mock_config_entry.data),
    )
    result = await hass.config_entries.flow.async_configure(
        reauth["flow_id"], user_input={"username": "admin", "password": "bad"}
    )
    assert result["errors"] == {"base": "unknown"}


@pytest.mark.parametrize(
    "state", [ConfigEntryState.SETUP_ERROR, ConfigEntryState.SETUP_RETRY]
)
async def test_reauth_schedules_reload_for_failed_unloaded_entry(
    hass, mock_config_entry, monkeypatch, state
) -> None:
    """Reauth must reload an entry whose setup failed before registering listeners."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(
        mock_config_entry,
        unique_id=f"{mock_config_entry.data['host']}:{mock_config_entry.data['port']}",
    )
    mock_config_entry.mock_state(hass, state)
    reloaded: list[str] = []

    monkeypatch.setattr(
        hass.config_entries, "async_schedule_reload", reloaded.append
    )

    async def validate(_data) -> None:
        return None

    monkeypatch.setattr(config_flow, "_async_validate_connection", validate)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reauth", "entry_id": mock_config_entry.entry_id},
        data=dict(mock_config_entry.data),
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        user_input={"username": "new-admin", "password": "new-secret"},
    )

    assert result["type"] == "abort"
    assert result["reason"] == "reauth_successful"
    assert reloaded == [mock_config_entry.entry_id]


async def test_reauth_schedules_reload_when_loaded_entry_credentials_are_unchanged(
    hass, mock_config_entry, monkeypatch
) -> None:
    """Reauth still reloads a paused loaded entry if credentials were fixed on MC7021."""
    import custom_components.linking_the_world_temp_ha.config_flow as config_flow

    mock_config_entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(
        mock_config_entry,
        unique_id=f"{mock_config_entry.data['host']}:{mock_config_entry.data['port']}",
    )
    mock_config_entry.mock_state(hass, ConfigEntryState.LOADED)
    assert not mock_config_entry.update_listeners
    reloaded: list[str] = []
    monkeypatch.setattr(
        hass.config_entries, "async_schedule_reload", reloaded.append
    )

    async def validate(_data) -> None:
        return None

    monkeypatch.setattr(config_flow, "_async_validate_connection", validate)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reauth", "entry_id": mock_config_entry.entry_id},
        data=dict(mock_config_entry.data),
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        user_input={
            "username": mock_config_entry.data["username"],
            "password": mock_config_entry.data["password"],
        },
    )

    assert result["type"] == "abort"
    assert result["reason"] == "reauth_successful"
    assert reloaded == [mock_config_entry.entry_id]
    mock_config_entry.mock_state(hass, ConfigEntryState.NOT_LOADED)


def test_single_label_hostnames_and_password_selectors_are_supported() -> None:
    """Single-label LAN hostnames are accepted and password fields use TextSelector."""
    assert _validate_host("mc7021") == "mc7021"
    assert _validate_host("MC7021-01.") == "mc7021-01"
    for invalid_host in ("not a host", "-bad", "bad-", "a..b", "mc7021:9000", "http://mc7021"):
        with pytest.raises(vol.Invalid):
            _validate_host(invalid_host)

    for schema in (_connection_schema(), _reauth_schema({"username": "admin"})):
        validators = {key.schema: validator for key, validator in schema.schema.items()}
        password_validator = validators["password"]
        assert isinstance(password_validator, TextSelector)
        assert password_validator.config["type"] == TextSelectorType.PASSWORD
