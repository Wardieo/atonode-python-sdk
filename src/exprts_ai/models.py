"""Validated connectivity responses, independent of robotics frameworks."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from .errors import ProtocolError


def _timestamp(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError
    return result


@dataclass(frozen=True)
class DeviceInfo:
    project_id: UUID
    robot_id: UUID
    heartbeat_interval_seconds: int
    heartbeat_timeout_seconds: int
    server_time: datetime
    last_heartbeat_at: datetime | None
    authenticated: bool = True

    @classmethod
    def parse(cls, value: Any) -> "DeviceInfo":
        try:
            if not isinstance(value, dict) or value.get("authenticated") is not True:
                raise ValueError
            interval, timeout = (
                value["heartbeat_interval_seconds"],
                value["heartbeat_timeout_seconds"],
            )
            if type(interval) is not int or not 1 <= interval <= 3600:
                raise ValueError
            if type(timeout) is not int or not interval * 2 <= timeout <= 86400:
                raise ValueError
            return cls(
                project_id=UUID(value["project_id"]),
                robot_id=UUID(value["robot_id"]),
                heartbeat_interval_seconds=interval,
                heartbeat_timeout_seconds=timeout,
                server_time=_timestamp(value["server_time"]),
                last_heartbeat_at=_timestamp(value["last_heartbeat_at"])
                if value["last_heartbeat_at"] is not None
                else None,
            )
        except (KeyError, TypeError, ValueError, AttributeError):
            raise ProtocolError("Invalid device response") from None
