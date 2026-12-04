"""Native room thermostat climate entities."""

from __future__ import annotations

from homeassistant.components.climate import ClimateEntity
from homeassistant.components.climate.const import ClimateEntityFeature, HVACMode
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import ATTR_TEMPERATURE, UnitOfTemperature
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import THERMOSTAT_MAX_TEMPERATURE, THERMOSTAT_MIN_TEMPERATURE
from .entity import LinkingThermostatEntity
from .hub import LinkingTempHub


class RoomThermostat(LinkingThermostatEntity, ClimateEntity):
    """A room panel with local power and temperature controls."""

    _attr_translation_key = "room_thermostat"
    _attr_supported_features = ClimateEntityFeature.TARGET_TEMPERATURE
    _attr_native_temperature_unit = UnitOfTemperature.CELSIUS
    _attr_min_temp = THERMOSTAT_MIN_TEMPERATURE
    _attr_max_temp = THERMOSTAT_MAX_TEMPERATURE
    _attr_target_temperature_step = 1
    _attr_precision = 0.1

    def __init__(self, hub: LinkingTempHub, mac_hex: str) -> None:
        super().__init__(hub, mac_hex, "climate")

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        self.async_on_remove(
            self.hub.async_add_listener(
                self._update_device_name, scopes={f"thermostat_{self.mac_hex}"}
            )
        )
        self._update_device_name()

    @property
    def available(self) -> bool:
        if super().available:
            return True
        thermostat = self.hub.thermostats.get(self.mac_hex)
        return bool(
            self.hub.startup_cache_active
            and self.hub.has_startup_cached_measurements(self.mac_hex)
            and thermostat
            and thermostat.current_temperature is not None
            and thermostat.humidity is not None
        )

    @property
    def assumed_state(self) -> bool:
        """Mark startup values as cached until this panel reports live state."""
        return bool(
            not super().available
            and self.hub.startup_cache_active
            and self.hub.has_startup_cached_measurements(self.mac_hex)
        )

    @property
    def native_current_temperature(self) -> float | None:
        thermostat = self.hub.thermostats.get(self.mac_hex)
        return thermostat.current_temperature if thermostat is not None else None

    @property
    def native_target_temperature(self) -> float | None:
        thermostat = self.hub.thermostats.get(self.mac_hex)
        return thermostat.target_temperature if thermostat is not None else None

    # HA 2026.9/2026.10 still read the old API. Do not define these aliases on
    # newer HA, whose class-registration hook flags them as deprecated.
    if not hasattr(ClimateEntity, "native_temperature_unit"):

        @property
        def native_temperature_unit(self) -> str:
            return self._attr_native_temperature_unit

        @property
        def temperature_unit(self) -> str:
            return self.native_temperature_unit

        @property
        def current_temperature(self) -> float | None:
            return self.native_current_temperature

        @property
        def target_temperature(self) -> float | None:
            return self.native_target_temperature

    @property
    def current_humidity(self) -> int | None:
        thermostat = self.hub.thermostats.get(self.mac_hex)
        return thermostat.humidity if thermostat is not None else None

    @property
    def hvac_modes(self) -> list[HVACMode]:
        """Expose stable power-only modes; the system select owns operation mode."""
        return [HVACMode.OFF, HVACMode.AUTO]

    @property
    def hvac_mode(self) -> HVACMode:
        thermostat = self.hub.thermostats.get(self.mac_hex)
        if thermostat is None or thermostat.power != "ON":
            return HVACMode.OFF
        return HVACMode.AUTO

    async def async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        if hvac_mode == HVACMode.OFF:
            await self.hub.async_set_thermostat_power(self.mac_hex, False)
            return
        if hvac_mode != HVACMode.AUTO:
            raise HomeAssistantError("房间温控面板仅支持开启和关闭")
        await self.hub.async_set_thermostat_power(self.mac_hex, True)

    async def async_set_temperature(self, **kwargs) -> None:
        if (temperature := kwargs.get(ATTR_TEMPERATURE)) is None:
            return
        await self.hub.async_set_thermostat_temperature(
            self.mac_hex, float(temperature)
        )


async def async_setup_entry(
    hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback
) -> None:
    hub: LinkingTempHub = entry.runtime_data.hub
    added: set[str] = set()

    @callback
    def add_new_entities() -> None:
        new_macs = [mac for mac in hub.thermostats if mac not in added]
        if not new_macs:
            return
        added.update(new_macs)
        async_add_entities([RoomThermostat(hub, mac) for mac in new_macs])

    add_new_entities()
    entry.async_on_unload(
        hub.async_add_listener(add_new_entities, scopes={"discovery"})
    )
