"""Persistent account-target daily chat limit records."""

from datetime import datetime
import hashlib
from pathlib import Path
from typing import Any

from app.storage.locking import locked
from app.storage.repositories._base import JsonRepository


class DailyLimitRepository(JsonRepository):
    filename = "daily_chat_limits.json"

    def __init__(self, records_dir: str | Path):
        super().__init__(records_dir)

    @staticmethod
    def record_id(
        target_bot_id: int | str | None, username: str,
        detected_operating_day: str, account_id: str = "",
    ) -> str:
        target_key = (
            f"bot:{target_bot_id}" if target_bot_id is not None
            else f"username:{str(username).casefold().lstrip('@')}"
        )
        identity = f"{account_id}\0{target_key}\0{detected_operating_day}"
        return hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]

    def record_detection(self, record: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        saved = dict(record)
        saved["id"] = self.record_id(
            saved.get("target_bot_id"),
            str(saved.get("target_username", "")),
            str(saved["detected_operating_day"]), str(saved.get("account_id", "")),
        )
        return self.create_if_absent(saved)

    def expire_due(self, now: datetime, operating_day: str | None = None) -> list[dict[str, Any]]:
        """Expire old time-based records and day-based records at window rollover."""
        return self.expire_before(operating_day or now.date().isoformat(), now)

    def expire_before(self, operating_day: str, now: datetime | None = None) -> list[dict[str, Any]]:
        """Expire limits detected before the current scheduler operating day."""
        now = now or datetime.now().astimezone()
        now_iso = now.isoformat()
        expired = []
        with locked(self.path):
            records = self._read_unlocked()
            for record_id, record in records.items():
                if record.get("status") != "Daily Limit Reached":
                    continue
                if "detected_operating_day" not in record:
                    try:
                        eligibility = datetime.fromisoformat(str(record["next_eligibility_at"]))
                    except (KeyError, ValueError):
                        continue
                    if eligibility > now:
                        continue
                    updated = {**record, "status": "Expired", "expired_at": now_iso}
                    records[record_id] = updated
                    expired.append(updated)
                    continue
                try:
                    detected_day = str(record["detected_operating_day"])
                except KeyError:
                    # Migrate old time-based records at the next operating day.
                    try:
                        detected_day = datetime.fromisoformat(
                            str(record["detected_at"])
                        ).date().isoformat()
                    except (KeyError, ValueError):
                        continue
                if detected_day >= operating_day:
                    continue
                updated = {**record, "status": "Expired", "expired_at": now_iso}
                records[record_id] = updated
                expired.append(updated)
            if expired:
                self._write_unlocked(records)
        return expired

    def expire_id(self, record_id: str, now: datetime) -> dict[str, Any] | None:
        """Atomically expire one active daily-limit record."""
        with locked(self.path):
            records = self._read_unlocked()
            record = records.get(str(record_id))
            if record is None or record.get("status") != "Daily Limit Reached":
                return None
            updated = {**record, "status": "Expired", "expired_at": now.isoformat()}
            records[str(record_id)] = updated
            self._write_unlocked(records)
            return updated
