"""
circuit_breaker.py — Reusable async Circuit Breaker pattern.

States:
  CLOSED    → Normal operation, calls pass through.
  OPEN      → Threshold exceeded; calls are rejected immediately.
  HALF_OPEN → Recovery probe: one attempt allowed; success → CLOSED, fail → OPEN.
"""

import asyncio
import time
import logging
from enum import Enum
from typing import Any, Callable

logger = logging.getLogger(__name__)


class CircuitState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitOpenError(Exception):
    """Raised when a call is rejected because the circuit is OPEN."""
    pass


class CircuitBreaker:
    """
    Async-safe circuit breaker for protecting downstream service calls.

    Args:
        name: Human-readable identifier for logs.
        failure_threshold: Consecutive failures before circuit opens.
        recovery_timeout: Seconds in OPEN state before probing recovery.
        success_threshold: Consecutive successes in HALF_OPEN to close.
    """

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        success_threshold: int = 2,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.success_threshold = success_threshold

        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: float | None = None
        self._lock = asyncio.Lock()

    # ── Public interface ──────────────────────────────────

    async def call(self, func: Callable, *args: Any, **kwargs: Any) -> Any:
        """Execute *func* through the circuit breaker."""
        await self._check_state()
        try:
            result = await func(*args, **kwargs)
            await self._on_success()
            return result
        except CircuitOpenError:
            raise
        except Exception as exc:
            await self._on_failure(exc)
            raise

    @property
    def state(self) -> CircuitState:
        return self._state

    @property
    def is_open(self) -> bool:
        return self._state == CircuitState.OPEN

    def status(self) -> dict:
        return {
            "name": self.name,
            "state": self._state.value,
            "failure_count": self._failure_count,
            "last_failure_ago_s": (
                round(time.monotonic() - self._last_failure_time, 1)
                if self._last_failure_time else None
            ),
        }

    # ── Internal state machine ────────────────────────────

    async def _check_state(self) -> None:
        async with self._lock:
            if self._state == CircuitState.OPEN:
                elapsed = time.monotonic() - (self._last_failure_time or 0)
                if elapsed >= self.recovery_timeout:
                    self._state = CircuitState.HALF_OPEN
                    self._success_count = 0
                    logger.info(
                        "[CircuitBreaker:%s] OPEN → HALF_OPEN (elapsed=%.1fs)",
                        self.name, elapsed
                    )
                else:
                    raise CircuitOpenError(
                        f"Circuit '{self.name}' is OPEN "
                        f"(retry in {self.recovery_timeout - elapsed:.0f}s)"
                    )

    async def _on_success(self) -> None:
        async with self._lock:
            if self._state == CircuitState.HALF_OPEN:
                self._success_count += 1
                if self._success_count >= self.success_threshold:
                    self._state = CircuitState.CLOSED
                    self._failure_count = 0
                    logger.info("[CircuitBreaker:%s] HALF_OPEN → CLOSED ✔", self.name)
            elif self._state == CircuitState.CLOSED:
                # Decay failure count on success
                self._failure_count = max(0, self._failure_count - 1)

    async def _on_failure(self, exc: Exception) -> None:
        async with self._lock:
            self._failure_count += 1
            self._last_failure_time = time.monotonic()
            logger.warning(
                "[CircuitBreaker:%s] Failure #%d — %s: %s",
                self.name, self._failure_count, type(exc).__name__, exc
            )
            if (
                self._failure_count >= self.failure_threshold
                or self._state == CircuitState.HALF_OPEN
            ):
                self._state = CircuitState.OPEN
                logger.error(
                    "[CircuitBreaker:%s] CLOSED → OPEN (threshold=%d reached)",
                    self.name, self.failure_threshold
                )
