import pytest

import atonode
import exprts_ai

TOKEN = "exprts_dev_" + "a" * 24 + "_" + "b" * 43


def test_public_names_keep_legacy_identity():
    assert atonode.AtonodeClient is exprts_ai.ExprtsClient
    assert atonode.AtonodeError is exprts_ai.ExprtsError
    for name in exprts_ai.__all__:
        assert getattr(atonode, name) is getattr(exprts_ai, name)
    assert atonode.__version__ == "0.3.0"


def test_configuration_precedence(monkeypatch):
    monkeypatch.setenv("EXPRTS_API_URL", "https://legacy.example.test")
    monkeypatch.setenv("EXPRTS_DEVICE_TOKEN", TOKEN)
    monkeypatch.delenv("ATONODE_API_URL", raising=False)
    monkeypatch.delenv("ATONODE_DEVICE_TOKEN", raising=False)
    assert atonode.Config.from_env().api_url == "https://legacy.example.test"
    monkeypatch.setenv("ATONODE_API_URL", "https://api.atonode.com")
    monkeypatch.setenv("ATONODE_DEVICE_TOKEN", TOKEN)
    assert atonode.Config.from_env().api_url == "https://api.atonode.com"
    assert atonode.Config.from_env(api_url="https://explicit.example.test").api_url == "https://explicit.example.test"
    monkeypatch.setenv("ATONODE_DEVICE_TOKEN", "")
    with pytest.raises(atonode.ConfigurationError):
        atonode.Config.from_env()
