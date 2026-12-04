"""Tracked command scheduling, pacing, confirmation, and retry logic."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable

from homeassistant.exceptions import HomeAssistantError

from .command_queue import (
    STATUS_POLL_INTERVAL,
    PendingCommand,
    QueuedCommand,
    coalesce_queued,
    command_intent,
    first_status_poll_at,
    temperature_retry_is_allowed,
)
from .health import HealthTracker
from .protocol import AsyncMoorgenClient, TechSystemState
from .repairs import RepairManager

_LOGGER = logging.getLogger(__name__)


class CommandDispatcherMixin:
    """Own tracked command queueing, pacing, confirmation, and retries for the hub."""

    allow_control: bool
    command_min_interval: float
    command_confirmation_timeout: float
    state: TechSystemState
    health: HealthTracker
    repairs: RepairManager
    last_command_status: str
    _client: AsyncMoorgenClient | None
    _command_lock: asyncio.Lock
    _send_pace_lock: asyncio.Lock
    _session_wakeup: asyncio.Event
    _last_command_at: float | None
    _pending: dict[str, PendingCommand]
    _queued: dict[str, list[QueuedCommand]]
    _system_status_query_at: float | None
    _last_status_query_at: float | None
    _last_status_query_completed_at: float | None

    @property
    def available(self) -> bool:  # pragma: no cover - provided by LinkingTempHub
        raise NotImplementedError

    def _monotonic(self) -> float:  # pragma: no cover - provided by LinkingTempHub
        raise NotImplementedError

    def _notify(self, *scopes: str) -> None:  # pragma: no cover - provided by hub
        raise NotImplementedError

    def _increment_health(
        self, name: str, count: int = 1
    ) -> None:  # pragma: no cover - provided by hub
        raise NotImplementedError

    @staticmethod
    def _command_target_type(target: str) -> str:
        """Return a stable command category without household identity."""
        return "thermostat" if target.startswith("thermostat_") else "system"

    def _record_command_queue_depth(self) -> None:
        """Publish bounded command pressure without retaining command details."""
        health = getattr(self, "health", None)
        if health is None:
            return
        health.record_command_queue_depth(
            len(self._pending) + sum(len(commands) for commands in self._queued.values())
        )

    def _matches_verified_system_state(self, expected: dict[str, str]) -> bool:
        """Return whether one total-control intent already matches verified state."""
        return self._system_status_query_at is None and all(
            getattr(self.state, key, None) == value for key, value in expected.items()
        )

    async def _async_confirm_unchanged(
        self, target: str, label: str, expected: dict[str, str]
    ) -> bool:
        """Confirm an unchanged state and cancel only its stale queued intent."""
        if not self.allow_control or not self.available:
            return False
        async with self._command_lock:
            if target in self._pending:
                return False
            intent = command_intent(expected)
            retained: list[QueuedCommand] = []
            for command in self._queued.get(target, ()):
                if command_intent(command.expected) == intent:
                    self.health.command_result(command.trace_id, "superseded")
                else:
                    retained.append(command)
            if retained:
                self._queued[target] = retained
            else:
                self._queued.pop(target, None)
            self._record_command_queue_depth()
            self.last_command_status = f"confirmed:{label}"
            self._notify("diagnostics")
            return True

    async def _async_send_tracked(
        self,
        target: str,
        label: str,
        expected: dict[str, str],
        mac: bytes,
        command: int,
        value: int | None = None,
        *,
        coalesce: bool = False,
        send_guard: Callable[[], str | None] | None = None,
    ) -> None:
        async with self._command_lock:
            prepared = self._prepare_tracked_command_locked(
                target,
                label,
                expected,
                mac,
                command,
                value,
                coalesce=coalesce,
                send_guard=send_guard,
            )
        if prepared is None:
            return
        pending, client = prepared
        await self._async_transmit_pending(pending, client, send_guard)

    def _prepare_tracked_command_locked(
        self,
        target: str,
        label: str,
        expected: dict[str, str],
        mac: bytes,
        command: int,
        value: int | None = None,
        *,
        coalesce: bool = False,
        send_guard: Callable[[], str | None] | None = None,
        from_queue: bool = False,
        trace_id: int | None = None,
    ) -> tuple[PendingCommand, AsyncMoorgenClient] | None:
        """Reserve a pending slot or coalesce into the queue while holding _command_lock."""
        if not self.allow_control:
            self.health.increment("commands_blocked")
            raise HomeAssistantError("集成当前处于只读模式")
        if not self.available or self._client is None:
            self.health.increment("commands_blocked")
            raise HomeAssistantError("主机尚未连接或协议状态尚未验证")

        if trace_id is None:
            trace_id = self.health.start_command(target, command_intent(expected))
        replacement = QueuedCommand(
            label, target, expected, mac, command, value, send_guard, trace_id
        )
        if target in self._pending:
            if not coalesce:
                self.health.increment("commands_blocked")
                self.health.command_result(trace_id, "blocked")
                raise HomeAssistantError(
                    f"仍在等待主机确认: {self._pending[target].label}"
                )
            pending = self._pending[target]
            queued = coalesce_queued(pending, self._queued.get(target, ()), replacement)
            if (
                target == "system"
                and command_intent(pending.expected) != command_intent(expected)
                and self._matches_verified_system_state(expected)
            ):
                queued = [
                    queued_command
                    for queued_command in queued
                    if command_intent(queued_command.expected)
                    != command_intent(expected)
                ]
            self._record_coalesced_history(target, queued, replacement)
            if queued:
                self._queued[target] = queued
                self.last_command_status = f"queued:{label}"
                self.health.increment("commands_coalesced")
            else:
                self._queued.pop(target, None)
                self.last_command_status = f"waiting:{pending.label}"
            self._record_command_queue_depth()
            self._notify("diagnostics")
            return None
        if coalesce and not from_queue and self._queued.get(target):
            queued = coalesce_queued(None, self._queued[target], replacement)
            if target == "system" and self._matches_verified_system_state(expected):
                queued = [
                    queued_command
                    for queued_command in queued
                    if command_intent(queued_command.expected)
                    != command_intent(expected)
                ]
            self._record_coalesced_history(target, queued, replacement)
            if not queued:
                self._queued.pop(target, None)
                self.last_command_status = f"confirmed:{label}"
                self._record_command_queue_depth()
                self._notify("diagnostics")
                return None
            self._queued[target] = queued
            self.last_command_status = f"queued:{label}"
            self.health.increment("commands_coalesced")
            self._record_command_queue_depth()
            self._notify("diagnostics")
            return None
        if target == "system" and self._matches_verified_system_state(expected):
            self.health.command_result(trace_id, "unchanged")
            self.last_command_status = f"confirmed:{label}"
            self._record_command_queue_depth()
            self._notify("diagnostics")
            return None
        if send_guard is not None and (reason := send_guard()):
            self._increment_health("commands_blocked")
            self.health.command_result(trace_id, "blocked")
            raise HomeAssistantError(reason)
        now = self._monotonic()
        pending = PendingCommand(
            label,
            target,
            expected,
            now,
            float("inf"),
            float("inf"),
            mac,
            command,
            value,
            trace_id=trace_id,
        )
        self._pending[target] = pending
        self._record_command_queue_depth()
        self.last_command_status = f"waiting:{label}"
        self._notify("diagnostics")
        return pending, self._client

    async def _async_transmit_pending(
        self,
        pending: PendingCommand,
        client: AsyncMoorgenClient,
        send_guard: Callable[[], str | None] | None,
    ) -> None:
        """Pace and send one reserved command without blocking queue coalescing."""

        def validate_send_guard() -> None:
            if send_guard is not None and (reason := send_guard()):
                self._increment_health("commands_blocked")
                raise HomeAssistantError(reason)

        async with self._send_pace_lock:
            now = self._monotonic()
            if self._last_command_at is not None:
                remaining = self.command_min_interval - (now - self._last_command_at)
                if remaining > 0:
                    await asyncio.sleep(remaining)
            if self._pending.get(pending.target) is not pending:
                if not self.available or self._client is not client:
                    raise HomeAssistantError("主机尚未连接或协议状态尚未验证")
                return
            if not self.available or self._client is not client:
                self._pending.pop(pending.target, None)
                self.health.command_result(pending.trace_id, "disconnected")
                self._record_command_queue_depth()
                raise HomeAssistantError("主机尚未连接或协议状态尚未验证")
            try:
                validate_send_guard()
            except HomeAssistantError:
                if self._pending.get(pending.target) is pending:
                    self._pending.pop(pending.target, None)
                    self.health.command_result(pending.trace_id, "blocked")
                    self._record_command_queue_depth()
                    self._notify("diagnostics")
                raise
            sent_at = self._monotonic()
            pending.sent_at = sent_at
            pending.deadline = sent_at + self.command_confirmation_timeout
            pending.next_status_poll_at = first_status_poll_at(
                sent_at, self.command_confirmation_timeout
            )
            try:
                self.health.command_sent(pending.trace_id)
                if send_guard is None:
                    await client.send_command(
                        pending.mac, pending.command, pending.value
                    )
                else:
                    await client.send_command(
                        pending.mac,
                        pending.command,
                        pending.value,
                        before_write=validate_send_guard,
                    )
                self.health.increment("commands_sent")
                self._last_command_at = self._monotonic()
            except Exception as error:
                if self._pending.get(pending.target) is pending:
                    self._pending.pop(pending.target, None)
                    self.health.command_result(
                        pending.trace_id,
                        "blocked"
                        if isinstance(error, HomeAssistantError)
                        else "failed",
                    )
                    self._record_command_queue_depth()
                    self.last_command_status = f"failed:{pending.label}"
                    _LOGGER.warning(
                        "MC7021 command send failed: target_type=%s command_code=%d attempt=1",
                        self._command_target_type(pending.target),
                        pending.command,
                    )
                    self._notify("diagnostics")
                raise

    def _record_coalesced_history(
        self, target: str, retained: list[QueuedCommand], replacement: QueuedCommand
    ) -> None:
        """Finish every discarded queued intent, without recording a fake send."""
        retained_ids = {command.trace_id for command in retained}
        for old in self._queued.get(target, ()):
            if old.trace_id not in retained_ids:
                self.health.command_result(old.trace_id, "superseded")
        if replacement.trace_id not in retained_ids:
            self.health.command_result(replacement.trace_id, "unchanged")

    async def _async_dispatch_queued(self) -> None:
        prepared: tuple[PendingCommand, AsyncMoorgenClient] | None = None
        queued: QueuedCommand | None = None
        async with self._command_lock:
            ready = [target for target in self._queued if target not in self._pending]
            if not ready:
                return
            target = ready[0]
            queued = self._queued[target].pop(0)
            if not self._queued[target]:
                self._queued.pop(target, None)
            self._record_command_queue_depth()
            try:
                prepared = self._prepare_tracked_command_locked(
                    queued.target,
                    queued.label,
                    queued.expected,
                    queued.mac,
                    queued.command,
                    queued.value,
                    coalesce=True,
                    send_guard=queued.send_guard,
                    from_queue=True,
                    trace_id=queued.trace_id,
                )
            except HomeAssistantError:
                self.health.command_result(queued.trace_id, "blocked")
                self.last_command_status = f"failed:{queued.label}"
                _LOGGER.warning(
                    "Queued command was not sent: target_type=%s command_code=%d",
                    self._command_target_type(queued.target),
                    queued.command,
                )
                self._notify("diagnostics")
                return
        if prepared is None or queued is None:
            return
        pending, client = prepared
        try:
            await self._async_transmit_pending(pending, client, queued.send_guard)
        except HomeAssistantError:
            self.last_command_status = f"failed:{queued.label}"
            _LOGGER.warning(
                "Queued command was not sent: target_type=%s command_code=%d",
                self._command_target_type(queued.target),
                queued.command,
            )
            self._notify("diagnostics")

    async def _async_poll_pending_status(self, now: float) -> None:
        """Request a fresh status report while commands await confirmation."""
        due = [
            pending
            for pending in self._pending.values()
            if now >= pending.next_status_poll_at and now < pending.deadline
        ]
        if not due or self._client is None:
            return
        self.health.increment("status_fallback_queries")
        for pending in due:
            pending.status_queries += 1
            self.health.command_queried(pending.trace_id)
        await self._client.request_status()
        self._last_status_query_at = now
        self._last_status_query_completed_at = self._monotonic()
        for pending in due:
            pending.next_status_poll_at = now + STATUS_POLL_INTERVAL
        _LOGGER.debug(
            "Requested MC7021 status for pending confirmations: pending_count=%d "
            "thermostat_count=%d system_count=%d",
            len(due),
            sum(
                self._command_target_type(pending.target) == "thermostat"
                for pending in due
            ),
            sum(
                self._command_target_type(pending.target) == "system" for pending in due
            ),
        )

    def _confirm_pending(self, target: str, actual: dict[str, str | None]) -> None:
        pending = self._pending.get(target)
        if pending is None or not all(
            actual.get(key) == value for key, value in pending.expected.items()
        ):
            return
        self._pending.pop(target, None)
        self.health.command_result(pending.trace_id, "confirmed")
        self._record_command_queue_depth()
        self.last_command_status = f"confirmed:{pending.label}"
        self.health.increment("commands_confirmed")
        self.health.increment(
            "commands_confirmed_after_query"
            if pending.status_queries
            else "commands_confirmed_by_push"
        )
        self.health.record_confirmation_latency(self._monotonic() - pending.sent_at)
        self.health.record_command_confirmation()
        self.repairs.set_command_timeout(False)
        self._session_wakeup.set()

    async def _async_expire_pending(self, now: float) -> None:
        """Advance queued commands, retry setpoints once, or report final failure."""
        expired = [
            target
            for target, pending in self._pending.items()
            if now >= pending.deadline
        ]
        for target in expired:
            retry_pending: PendingCommand | None = None
            async with self._command_lock:
                pending = self._pending.get(target)
                if pending is None or now < pending.deadline:
                    continue
                pending_intent = command_intent(pending.expected)
                has_newer_same_intent = any(
                    command_intent(command.expected) == pending_intent
                    for command in self._queued.get(target, ())
                )
                if has_newer_same_intent:
                    self.health.command_result(pending.trace_id, "superseded")
                    self._pending.pop(target, None)
                    self.health.increment("commands_timed_out")
                    self.last_command_status = f"timeout_continuing:{pending.label}"
                    _LOGGER.info(
                        "Command confirmation timed out; continuing a newer queued "
                        "intent: target_type=%s command_code=%d attempt=%d "
                        "elapsed_seconds=%.1f confirmation_timeout_seconds=%.1f",
                        self._command_target_type(target),
                        pending.command,
                        pending.attempts,
                        now - pending.sent_at,
                        self.command_confirmation_timeout,
                    )
                elif temperature_retry_is_allowed(pending):
                    self.health.increment("commands_timed_out")
                    pending.deadline = float("inf")
                    pending.next_status_poll_at = float("inf")
                    retry_pending = pending
                else:
                    self.health.command_result(pending.trace_id, "timeout")
                    self._pending.pop(target, None)
                    self.health.increment("commands_timed_out")
                    self.last_command_status = f"timeout:{pending.label}"
                    consecutive_timeouts = self.health.record_final_command_timeout()
                    self.repairs.set_command_timeout(True)
                    log = _LOGGER.error if consecutive_timeouts >= 3 else _LOGGER.warning
                    log(
                        "MC7021 command confirmation timed out: target_type=%s "
                        "command_code=%d attempt=%d elapsed_seconds=%.1f "
                        "confirmation_timeout_seconds=%.1f consecutive_timeouts=%d",
                        self._command_target_type(target),
                        pending.command,
                        pending.attempts,
                        now - pending.sent_at,
                        self.command_confirmation_timeout,
                        consecutive_timeouts,
                    )
                self._record_command_queue_depth()
            if retry_pending is not None:
                await self._async_retry_temperature_command(retry_pending)
                self._record_command_queue_depth()
        if expired:
            self._notify("diagnostics")

    async def _async_retry_temperature_command(self, pending: PendingCommand) -> None:
        """Retry one unconfirmed thermostat setpoint without reporting failure yet."""
        client = self._client
        if client is None or not self.available:
            if self._pending.get(pending.target) is pending:
                self._pending.pop(pending.target, None)
                self.health.command_result(pending.trace_id, "disconnected")
                self._record_command_queue_depth()
            raise ConnectionError("MC7021 session unavailable during command retry")
        async with self._send_pace_lock:
            now = self._monotonic()
            if self._last_command_at is not None:
                remaining = self.command_min_interval - (now - self._last_command_at)
                if remaining > 0:
                    await asyncio.sleep(remaining)
            if self._pending.get(pending.target) is not pending:
                return
            if not self.available or self._client is not client:
                self._pending.pop(pending.target, None)
                self.health.command_result(pending.trace_id, "disconnected")
                self._record_command_queue_depth()
                return
            retry_at = self._monotonic()
            pending.attempts += 1
            self.health.increment("commands_retried")
            pending.deadline = retry_at + self.command_confirmation_timeout
            pending.next_status_poll_at = first_status_poll_at(
                retry_at, self.command_confirmation_timeout
            )
            self.last_command_status = f"retrying:{pending.label}"
            _LOGGER.warning(
                "Thermostat command confirmation delayed; retrying once: "
                "target_type=%s command_code=%d attempt=%d "
                "confirmation_timeout_seconds=%.1f",
                self._command_target_type(pending.target),
                pending.command,
                pending.attempts,
                self.command_confirmation_timeout,
            )
            try:
                self.health.command_sent(pending.trace_id)
                await client.send_command(pending.mac, pending.command, pending.value)
                self.health.increment("commands_sent")
                self._last_command_at = self._monotonic()
            except Exception:
                if self._pending.get(pending.target) is pending:
                    self.health.command_result(pending.trace_id, "failed")
                    self._pending.pop(pending.target, None)
                    self.last_command_status = f"failed:{pending.label}"
                    _LOGGER.warning(
                        "MC7021 command retry send failed: target_type=%s "
                        "command_code=%d attempt=%d",
                        self._command_target_type(pending.target),
                        pending.command,
                        pending.attempts,
                    )
                raise
