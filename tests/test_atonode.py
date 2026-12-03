import pytest

import atonode
import exprts_ai

TOKEN = "exprts_dev_" + "a" * 24 + "_" + "b" * 43


def test_public_names_keep_legacy_identity():
    assert atonode.AtonodeClient is exprts_ai.ExprtsClient
    assert atonode.AtonodeError is exprts_ai.ExprtsError
    for name in exprts_ai.__all__:
        assert getattr(atonode, name) is getattr(exprts_ai, name)
    assert atonode.__version__ == "0.4.0"


def test_configuration_precedence(monkeypatch):
    monkeypatch.setenv("EXPRTS_API_URL", "https://legacy.example.test")
    monkeypatch.setenv("EXPRTS_DEVICE_TOKEN", TOKEN)
    monkeypatch.delenv("ATONODE_API_URL", raising=False)
    monkeypatch.delenv("ATONODE_DEVICE_TOKEN", raising=False)
    assert atonode.Config.from_env().api_url == "https://legacy.example.test"
    monkeypatch.setenv("ATONODE_API_URL", "https://api.atonode.com")
    monkeypatch.setenv("ATONODE_DEVICE_TOKEN", TOKEN)
    assert atonode.Config.from_env().api_url == "https://api.atonode.com"
    assert (
        atonode.Config.from_env(api_url="https://explicit.example.test").api_url
        == "https://explicit.example.test"
    )
    monkeypatch.setenv("ATONODE_DEVICE_TOKEN", "")
    with pytest.raises(atonode.ConfigurationError):
        atonode.Config.from_env()


def test_atonode_credential_formats():
    from uuid import uuid4

    token = TOKEN.replace("exprts_dev_", "atonode_dev_")
    assert (
        atonode.Config(api_url="https://api.atonode.com", device_token=token).device_token == token
    )
    key = "atonode_sk_" + "a" * 24 + "_" + "b" * 43
    client = atonode.ProjectDataClient(
        api_url="https://api.atonode.com", project_id=str(uuid4()), api_key=key
    )
    assert client is not None
    with pytest.raises(atonode.ConfigurationError):
        atonode.AtonodeClient(device_token=token, runtime=key)
