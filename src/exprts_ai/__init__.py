"""Exprts.ai connectivity SDK. Install ``exprts-ai``; import ``exprts_ai``."""

from .client import ConnectionState, ConnectionStatus, ExprtsClient
from .config import Config
from .errors import (
    APIError,
    AuthenticationError,
    ConfigurationError,
    ExprtsError,
    ProtocolError,
    TransportError,
)
from .models import DeviceInfo

__version__ = "0.1.0"
__all__ = [
    "ExprtsClient",
    "Config",
    "DeviceInfo",
    "ConnectionState",
    "ConnectionStatus",
    "ExprtsError",
    "ConfigurationError",
    "AuthenticationError",
    "APIError",
    "ProtocolError",
    "TransportError",
    "__version__",
]
