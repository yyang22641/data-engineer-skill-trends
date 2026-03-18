from __future__ import annotations

from pathlib import Path

from connection_tests.run_connection_checks import FAIL, check_required_env_vars
from src.load.snowflake_connection import (
    SnowflakeConnectionConfig,
    get_missing_required_env_vars,
    infer_auth_mode_from_env,
)


def _set_base_env(monkeypatch) -> None:
    for name in [
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN",
        "SNOWFLAKE_PRIVATE_KEY_PATH",
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE",
        "SNOWFLAKE_PRIVATE_KEY_FILE",
        "SNOWFLAKE_PRIVATE_KEY_FILE_PWD",
        "SNOWFLAKE_AUTHENTICATOR",
        "PROJECT_ROOT",
    ]:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "user")
    monkeypatch.setenv("SNOWFLAKE_WAREHOUSE", "wh")
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "db")
    monkeypatch.setenv("SNOWFLAKE_SCHEMA", "raw")


def test_key_pair_auth_takes_precedence_and_uses_private_key_file(monkeypatch, tmp_path: Path) -> None:
    _set_base_env(monkeypatch)
    key_file = tmp_path / "snowflake_user_key.p8"
    key_file.write_text("dummy", encoding="utf-8")

    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", key_file.name)
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "secret")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "password-should-not-be-used")
    monkeypatch.setenv("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN", "pat-should-not-be-used")
    monkeypatch.setenv("SNOWFLAKE_AUTHENTICATOR", "externalbrowser")

    cfg = SnowflakeConnectionConfig.from_env()

    assert infer_auth_mode_from_env() == "key_pair"
    assert cfg.private_key_path == str(key_file.resolve())
    assert cfg.private_key_passphrase == "secret"

    kwargs = cfg.connect_kwargs()

    assert kwargs["private_key_file"] == str(key_file.resolve())
    assert kwargs["private_key_file_pwd"] == "secret"
    assert "password" not in kwargs
    assert "authenticator" not in kwargs


def test_required_env_uses_private_key_alias(monkeypatch, tmp_path: Path) -> None:
    _set_base_env(monkeypatch)
    key_file = tmp_path / "snowflake_user_key.p8"
    key_file.write_text("dummy", encoding="utf-8")

    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_FILE", str(key_file))

    assert infer_auth_mode_from_env() == "key_pair"
    assert get_missing_required_env_vars() == []


def test_required_env_fails_when_private_key_file_is_missing(monkeypatch) -> None:
    _set_base_env(monkeypatch)
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", "/tmp/does-not-exist.p8")

    result = check_required_env_vars()

    assert result.status == FAIL
    assert "private key file does not exist" in result.details.lower()
