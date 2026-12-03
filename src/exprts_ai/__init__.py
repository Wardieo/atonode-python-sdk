"""Atonode connectivity SDK. Legacy imports remain supported; new code should import ``atonode``."""

from .client import ConnectionState, ConnectionStatus, ExprtsClient
from .config import Config
from .data import ProjectDataClient
from .datasets import ProjectDatasetClient, ProjectPipelineClient
from .errors import (
    APIError,
    AuthenticationError,
    ConfigurationError,
    ExprtsError,
    ProtocolError,
    TransportError,
)
from .experiences import ProjectExperienceClient
from .models import DeviceInfo
from .realtime import ProjectRealtimeClient
from .recording import StreamRecorder
from .storage import ProjectStorageClient
from .sync import OfflineBuffer

__version__ = "0.3.0"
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
    "ProjectDataClient",
    "StreamRecorder",
    "ProjectExperienceClient",
    "ProjectStorageClient",
    "OfflineBuffer",
    "ProjectRealtimeClient",
    "ProjectDatasetClient",
    "ProjectPipelineClient",
]
