"""Validation for the version-2 local recording protocol; no cloud dependencies."""

from __future__ import annotations

import math
import re

from ._types import JSONDict

DEFAULTS: JSONDict = {
    "interval_seconds": 60,
    "event_name": "",
    "pre_event_seconds": None,
    "post_event_seconds": 0,
    "cooldown_seconds": 0,
    "max_recording_seconds": 3600,
    "buffer_bytes": 16777216,
    "buffer_seconds": 3600,
    "batch_size": 100,
    "batch_interval_seconds": 2,
}


def validate(policy: JSONDict) -> JSONDict:
    result = {**DEFAULTS, **policy}
    if not isinstance(result.get("mode"), str) or result["mode"] not in {
        "continuous",
        "episode",
        "event",
        "interval",
        "on_demand",
        "live_only",
        "disabled",
    }:
        raise ValueError("Unsupported recording mode")
    bounds = {
        "historical_hz": (0, 1000),
        "live_hz": (0, 60),
        "interval_seconds": (1, 86400),
        "buffer_samples": (0, 10000),
        "post_event_seconds": (0, 3600),
        "cooldown_seconds": (0, 86400),
        "max_recording_seconds": (0, 3600),
        "buffer_bytes": (16384, 16777216),
        "buffer_seconds": (0, 3600),
        "batch_size": (1, 1000),
        "batch_interval_seconds": (0.25, 60),
    }
    for name, (low, high) in bounds.items():
        value = result.get(name)
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise ValueError("Invalid recording policy type")
        if not low <= value <= high or not math.isfinite(value):
            raise ValueError("Invalid recording policy bounds")
    if any(
        result[name] <= 0
        for name in ("historical_hz", "live_hz", "max_recording_seconds", "buffer_seconds")
    ):
        raise ValueError("Recording rates and durations must be positive")
    for name in ("buffer_samples", "buffer_bytes", "batch_size"):
        if type(result[name]) is not int:
            raise ValueError("Recorder capacity must be an integer")
    pre = result["pre_event_seconds"]
    if pre is not None and (
        type(pre) not in (int, float)
        or not math.isfinite(pre)
        or not 0 <= pre <= result["buffer_seconds"]
    ):
        raise ValueError("Invalid pre-event window")
    if (pre or 0) + result["post_event_seconds"] > result["max_recording_seconds"]:
        raise ValueError("Trigger window exceeds maximum recording duration")
    if not isinstance(result["event_name"], str) or not re.fullmatch(
        r"[a-zA-Z0-9_.:/ -]{0,100}", result["event_name"]
    ):
        raise ValueError("Invalid event name")
    return result
