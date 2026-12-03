"""Explicit configuration takes precedence over environment variables."""

import math
import os
import re
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from .errors import ConfigurationError

_TOKEN = re.compile(r"(?:atonode|exprts)_dev_[0-9a-f]{24}_[A-Za-z0-9_-]{43}\Z")


@dataclass(frozen=True)
class Config:
    api_url: str
    device_token: str = field(repr=False)
    timeout: float = 3.0
    max_backoff: float = 30.0
    max_retry_after: float = 300.0

    def __post_init__(self) -> None:
        try:
            parsed = urlsplit(self.api_url)
            port = parsed.port
        except (ValueError, TypeError, AttributeError):
            raise ConfigurationError("Invalid API URL") from None
        if (
            parsed.scheme not in ("http", "https")
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or parsed.path not in ("", "/")
            or port == 0
            or any(c.isspace() or ord(c) < 32 for c in self.api_url)
        ):
            raise ConfigurationError("Use an HTTP(S) API origin without a path or credentials")
        if parsed.scheme == "http" and parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ConfigurationError("HTTPS is required outside localhost")
        if not isinstance(self.device_token, str) or not _TOKEN.fullmatch(self.device_token):
            raise ConfigurationError("A valid robot device credential is required")
        for name, maximum in (("timeout", 60), ("max_backoff", 3600), ("max_retry_after", 86400)):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or not 0 < value <= maximum
            ):
                raise ConfigurationError(f"{name} must be positive and at most {maximum} seconds")
        object.__setattr__(self, "api_url", self.api_url.rstrip("/"))

    @classmethod
    def from_env(
        cls,
        *,
        api_url: str | None = None,
        device_token: str | None = None,
        timeout: float = 3.0,
        max_backoff: float = 30.0,
        max_retry_after: float = 300.0,
    ) -> "Config":
        return cls(
            api_url=api_url
            if api_url is not None
            else os.environ.get(
                "ATONODE_API_URL", os.environ.get("EXPRTS_API_URL", "https://api.atonode.com")
            ),
            device_token=device_token
            if device_token is not None
            else os.environ.get("ATONODE_DEVICE_TOKEN", os.environ.get("EXPRTS_DEVICE_TOKEN", "")),
            timeout=timeout,
            max_backoff=max_backoff,
            max_retry_after=max_retry_after,
        )
