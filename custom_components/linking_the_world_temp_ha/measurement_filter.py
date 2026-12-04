"""Smoothed room temperature and humidity filters for automations."""

from __future__ import annotations

import statistics
from collections import deque
from dataclasses import dataclass


@dataclass
class FilteredMeasurements:
    """Smoothed values intended for automations."""

    temperatures: deque[float]
    humidities: deque[int]
    temperature: float | None = None
    humidity: int | None = None


def update_filtered_measurements(
    filtered: dict[str, FilteredMeasurements],
    mac_hex: str,
    temperature: float | None,
    humidity: int | None,
) -> None:
    """Update the median-of-3 hysteresis filter for one room panel."""
    if temperature is None or humidity is None:
        return
    values = filtered.get(mac_hex)
    if values is None:
        values = FilteredMeasurements(deque(maxlen=3), deque(maxlen=3))
        filtered[mac_hex] = values
    values.temperatures.append(temperature)
    values.humidities.append(humidity)
    median_temperature = round(statistics.median(values.temperatures), 1)
    median_humidity = round(statistics.median(values.humidities))
    if values.temperature is None or abs(median_temperature - values.temperature) >= 0.2:
        values.temperature = median_temperature
    if values.humidity is None or abs(median_humidity - values.humidity) >= 2:
        values.humidity = median_humidity
