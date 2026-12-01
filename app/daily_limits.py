"""Target-wide daily chat limit state, persistence, expiry, and notification."""

import asyncio
from datetime import datetime, time, timedelta
import logging
from typing import Awaitable, Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.storage.repositories.daily_limit_repository import DailyLimitRepository
from app.telegram.ban_detection import DailyChatLimitDetectionResult


logger = logging.getLogger(__name__)
DailyLimitNotifier = Callable[[dict], Awaitable[None]]
DailyLimitListener = Callable[[dict], None]


class DailyChatLimitService:
    """Track active daily limits for each account and target bot."""

    def __init__(
        self,
        repository: DailyLimitRepository,
        operating_start: str = "15:00",
        timezone_name: str = "Asia/Kolkata",
    ) -> None:
        self.repository = repository
        try:
            self.timezone = ZoneInfo(str(timezone_name))
        except ZoneInfoNotFoundError as exc:
            raise ValueError("Unknown daily-limit timezone") from exc
        try:
            hour, minute = (int(part) for part in str(operating_start).split(":"))
            if hour not in range(24) or minute not in range(60):
                raise ValueError
            self.operating_start = time(hour, minute)
        except (ValueError, AttributeError) as exc:
            raise ValueError("operating_start must use HH:MM") from exc
        self._active_by_key: dict[str, dict] = {}
        self._listeners: list[DailyLimitListener] = []
        self._notifier: DailyLimitNotifier | None = None

    @staticmethod
    def target_keys(
        target_bot_id: int | str | None, username: str, account_id: str = "",
    ) -> tuple[str, ...]:
        keys = []
        account_key = f"account:{str(account_id)}:"
        if target_bot_id is not None:
            keys.append(f"{account_key}bot:{target_bot_id}")
        normalized_username = str(username or "").casefold().lstrip("@")
        if normalized_username:
            keys.append(f"{account_key}username:{normalized_username}")
        return tuple(keys)

    def add_detection_listener(self, listener: DailyLimitListener) -> None:
        if listener not in self._listeners:
            self._listeners.append(listener)

    def set_notifier(self, notifier: DailyLimitNotifier) -> None:
        self._notifier = notifier

    def load_active(self) -> None:
        now = datetime.now(self.timezone)
        # Daily limits are cleared at the next scheduler operating-window start.
        # Old records expire by their saved timestamp; new ones by operating day.
        self.repository.expire_due(now, self._operating_day(now).isoformat())
        for record in self.repository.list():
            if record.get("status") == "Daily Limit Reached":
                self._cache_active(record, notify=False)

    def active_for(
        self, account_id: str, target_bot_id: int | str | None, username: str,
    ) -> dict | None:
        now = datetime.now(self.timezone)
        for key in self.target_keys(target_bot_id, username, account_id):
            record = self._active_by_key.get(key)
            if record is None:
                continue
            detected = record.get("detected_operating_day")
            if detected is None:
                try:
                    if datetime.fromisoformat(str(record["next_eligibility_at"])) > now:
                        return record
                except (KeyError, ValueError):
                    logger.error("Daily-limit record has invalid expiry (record_id=%s)", record.get("id"))
                    return record
            elif str(detected) == self._operating_day(now).isoformat():
                return record
        return None

    def all_records(self) -> list[dict]:
        return self.repository.list()

    def active_records(self) -> list[dict]:
        unique = {str(record.get("id")): record for record in self._active_by_key.values()}
        return list(unique.values())

    def activate(self, result: DailyChatLimitDetectionResult) -> dict:
        detected_at = datetime.fromisoformat(result.detected_at).astimezone(self.timezone)
        operating_day = self._operating_day(detected_at).isoformat()
        record = {
            "record_type": "daily_chat_limit",
            "status": "Daily Limit Reached",
            "account_id": str(result.account_id),
            "account_name": str(result.account_name or "Unnamed account"),
            "target_id": str(result.target_id),
            "target_bot_id": int(result.target_bot_id),
            "target_username": str(result.target_username).lstrip("@"),
            "matched_phrase": str(result.matched_phrase),
            "original_message": str(result.original_message),
            "message_id": result.message_id,
            "detected_at": detected_at.isoformat(),
            "detected_operating_day": operating_day,
            "campaign_id": result.campaign_id,
            "detection_id": str(result.detection_id),
        }
        record["id"] = self.repository.record_id(
            record["target_bot_id"], record["target_username"],
            f"{operating_day}:{result.detection_id}", record["account_id"],
        )
        self._cache_active(record)
        return record

    async def persist_detection(self, result: DailyChatLimitDetectionResult) -> None:
        record = self.activate(result)
        saved = None
        is_new = False
        for attempt in range(3):
            try:
                saved, is_new = await asyncio.to_thread(
                    self.repository.record_detection, record,
                )
                break
            except Exception as exc:
                if attempt == 2:
                    logger.exception(
                        "Could not persist daily chat limit (target=%s, error=%s)",
                        result.target_username, type(exc).__name__,
                    )
                    raise
                await asyncio.sleep(0.25 * (2 ** attempt))
        if saved is None:
            return
        self._cache_active(saved, notify=False)
        if not is_new or self._notifier is None:
            return
        try:
            await self._notifier(saved)
        except Exception as exc:
            logger.warning(
                "Could not notify owner about daily chat limit (target=%s, error=%s)",
                result.target_username, type(exc).__name__,
            )

    def expire_due(self) -> None:
        now = datetime.now(self.timezone)
        expired = self.repository.expire_due(now, self._operating_day(now).isoformat())
        for record in expired:
            for key in self.target_keys(
                record.get("target_bot_id"), str(record.get("target_username", "")),
                str(record.get("account_id", "")),
            ):
                if self._active_by_key.get(key, {}).get("id") == record.get("id"):
                    self._active_by_key.pop(key, None)
            self._notify_listeners(record)
        unique_active = {str(record.get("id")): record for record in self._active_by_key.values()}
        for record in unique_active.values():
            if record.get("record_type") != "daily_chat_limit":
                continue
            detected = record.get("detected_operating_day")
            if detected is None:
                try:
                    if datetime.fromisoformat(str(record["next_eligibility_at"])) > now:
                        continue
                except (KeyError, ValueError):
                    continue
                detected = "expired"
            if str(detected) != self._operating_day(now).isoformat():
                for key in self.target_keys(
                    record.get("target_bot_id"), str(record.get("target_username", "")),
                    str(record.get("account_id", "")),
                ):
                    if self._active_by_key.get(key, {}).get("id") == record.get("id"):
                        self._active_by_key.pop(key, None)
                record_id = str(record.get("id", ""))
                already_expired = any(
                    str(item.get("id", "")) == record_id for item in expired
                )
                if not already_expired:
                    saved = self.repository.expire_id(record_id, now)
                    if saved is not None:
                        self._notify_listeners(saved)

    def _cache_active(self, record: dict, *, notify: bool = True) -> None:
        for key in self.target_keys(
            record.get("target_bot_id"), str(record.get("target_username", "")),
            str(record.get("account_id", "")),
        ):
            self._active_by_key[key] = record
        if notify:
            self._notify_listeners(record)

    def _operating_day(self, value: datetime):
        local = value.astimezone(self.timezone)
        return local.date() - timedelta(days=1) if local.timetz().replace(tzinfo=None) < self.operating_start else local.date()

    def set_operating_window(self, operating_start: str, timezone_name: str) -> None:
        try:
            timezone = ZoneInfo(str(timezone_name))
            hour, minute = (int(part) for part in str(operating_start).split(":"))
            if hour not in range(24) or minute not in range(60):
                raise ValueError
        except (ValueError, AttributeError, ZoneInfoNotFoundError) as exc:
            raise ValueError("Invalid daily-limit operating window") from exc
        self.operating_start = time(hour, minute)
        self.timezone = timezone

    def _notify_listeners(self, record: dict) -> None:
        for listener in tuple(self._listeners):
            try:
                listener(record)
            except Exception as exc:
                logger.warning("Daily-limit listener failed (error=%s)", type(exc).__name__)
