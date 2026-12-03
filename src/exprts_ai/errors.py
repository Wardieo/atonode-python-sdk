"""Sanitized errors: never include response bodies, URLs or request credentials."""


class ExprtsError(Exception):
    """Base SDK error."""


class ConfigurationError(ExprtsError, ValueError):
    """Invalid local configuration."""


class TransportError(ExprtsError):
    """Network or TLS failure. Retrying may succeed."""


class ProtocolError(ExprtsError):
    """Unexpected or oversized server response."""


class APIError(ExprtsError):
    """HTTP failure with bounded retry metadata, without server-provided text."""

    def __init__(self, status_code: int, retry_after: float | None = None):
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(f"Atonode API returned HTTP {status_code}")

    @property
    def retryable(self) -> bool:
        return self.status_code in (408, 429, 500, 502, 503, 504)


class AuthenticationError(APIError):
    """Credential rejected, revoked, expired, or robot/project unavailable."""
