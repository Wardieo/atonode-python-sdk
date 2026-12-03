from pathlib import Path
from unittest.mock import Mock

from exprts_ai.system_telemetry import SystemSampler


def test_unavailable_hardware_is_omitted_and_host_cpu_memory_are_measured(monkeypatch):
    reads = iter(["cpu 100 0 0 100 0 0 0 0", "cpu 150 0 0 150 0 0 0 0"])

    def read(path, *args, **kwargs):
        if str(path) == "/proc/stat":
            return next(reads)
        if str(path) == "/proc/meminfo":
            return "MemTotal: 100 kB\nMemAvailable: 50 kB\n"
        raise OSError()

    monkeypatch.setattr(Path, "read_text", read)
    monkeypatch.setattr(Path, "glob", lambda *args: iter(()))
    sampler = SystemSampler()
    first = sampler.read()
    assert first["memory_percent"] == 50
    assert (
        "cpu_percent" not in first
        and "battery_percent" not in first
        and "temperature_c" not in first
    )
    assert sampler.read()["cpu_percent"] == 50
    assert first["measurement_source"] == "sdk_host"


def test_disabled_local_collection_performs_no_io():
    from exprts_ai import ExprtsClient

    client = ExprtsClient(
        api_url="http://localhost:8000",
        device_token="exprts_dev_" + "a" * 24 + "_" + "a" * 43,
        system_telemetry=False,
    )
    client._transport = Mock()
    client._collect_system_telemetry()
    client._transport.request.assert_not_called()
