from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import snowflake.connector


def _first_env(*names: str) -> str | None:
    for name in names:
        value = os.getenv(name)
        if value and value.strip():
            return value.strip()
    return None


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _resolve_env_path(value: str | None) -> str | None:
    if not value:
        return None

    path = Path(value).expanduser()
    if not path.is_absolute():
        project_root = os.getenv("PROJECT_ROOT")
        if project_root:
            path = Path(project_root).expanduser() / path
    return str(path.resolve())


def infer_auth_mode_from_env() -> str:
    if _first_env("SNOWFLAKE_PRIVATE_KEY_FILE", "SNOWFLAKE_PRIVATE_KEY_PATH"):
        return "key_pair"
    if os.getenv("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN"):
        return "programmatic_access_token"
    return os.getenv("SNOWFLAKE_AUTHENTICATOR", "snowflake")


def get_required_env_var_names(auth_mode: str | None = None) -> list[str]:
    auth_mode = auth_mode or infer_auth_mode_from_env()
    required = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_WAREHOUSE",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_SCHEMA",
    ]

    if auth_mode == "key_pair":
        required.append("SNOWFLAKE_PRIVATE_KEY_PATH")
    elif auth_mode == "programmatic_access_token":
        pass
    elif auth_mode != "externalbrowser":
        required.append("SNOWFLAKE_PASSWORD")

    return required


def get_missing_required_env_vars(auth_mode: str | None = None) -> list[str]:
    auth_mode = auth_mode or infer_auth_mode_from_env()
    missing: list[str] = []

    for name in ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA"]:
        if not os.getenv(name):
            missing.append(name)

    if auth_mode == "key_pair":
        if not _first_env("SNOWFLAKE_PRIVATE_KEY_FILE", "SNOWFLAKE_PRIVATE_KEY_PATH"):
            missing.append("SNOWFLAKE_PRIVATE_KEY_PATH")
    elif auth_mode == "programmatic_access_token":
        pass
    elif auth_mode != "externalbrowser" and not os.getenv("SNOWFLAKE_PASSWORD"):
        missing.append("SNOWFLAKE_PASSWORD")

    return missing


@dataclass
class SnowflakeConnectionConfig:
    account: str
    user: str
    password: str | None
    programmatic_access_token: str | None
    private_key_path: str | None
    private_key_passphrase: str | None
    role: str
    warehouse: str
    database: str
    schema: str
    authenticator: str
    mfa_passcode: str | None
    passcode_in_password: bool
    client_store_temporary_credential: bool
    client_request_mfa_token: bool

    @classmethod
    def from_env(cls, schema_override: str | None = None) -> "SnowflakeConnectionConfig":
        return cls(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            programmatic_access_token=os.getenv("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN"),
            private_key_path=_resolve_env_path(
                _first_env("SNOWFLAKE_PRIVATE_KEY_FILE", "SNOWFLAKE_PRIVATE_KEY_PATH")
            ),
            private_key_passphrase=_first_env(
                "SNOWFLAKE_PRIVATE_KEY_FILE_PWD",
                "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE",
            ),
            role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
            database=os.getenv("SNOWFLAKE_DATABASE", "JOB_MARKET"),
            schema=schema_override or os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
            authenticator=os.getenv("SNOWFLAKE_AUTHENTICATOR", "snowflake"),
            mfa_passcode=os.getenv("SNOWFLAKE_MFA_PASSCODE"),
            passcode_in_password=_env_bool("SNOWFLAKE_PASSCODE_IN_PASSWORD", False),
            client_store_temporary_credential=_env_bool(
                "SNOWFLAKE_CLIENT_STORE_TEMPORARY_CREDENTIAL", False
            ),
            client_request_mfa_token=_env_bool("SNOWFLAKE_CLIENT_REQUEST_MFA_TOKEN", False),
        )

    def connect_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "account": self.account,
            "user": self.user,
            "role": self.role,
            "warehouse": self.warehouse,
            "database": self.database,
            "schema": self.schema,
        }

        if self.private_key_path:
            kwargs["private_key_file"] = self.private_key_path
            if self.private_key_passphrase:
                kwargs["private_key_file_pwd"] = self.private_key_passphrase
            return kwargs

        auth_secret = self.programmatic_access_token or self.password
        if auth_secret:
            kwargs["password"] = auth_secret

        # PAT is used as a password in drivers, so it should use the default authenticator path.
        if (
            self.authenticator
            and self.authenticator != "snowflake"
            and not self.programmatic_access_token
        ):
            kwargs["authenticator"] = self.authenticator

        if self.mfa_passcode and not self.programmatic_access_token:
            kwargs["passcode"] = self.mfa_passcode

        if self.passcode_in_password and not self.programmatic_access_token:
            kwargs["passcode_in_password"] = True

        if self.client_store_temporary_credential and not self.programmatic_access_token:
            kwargs["client_store_temporary_credential"] = True

        if self.client_request_mfa_token and not self.programmatic_access_token:
            kwargs["client_request_mfa_token"] = True

        return kwargs


def connect_from_env(schema_override: str | None = None, **extra_kwargs: Any):
    cfg = SnowflakeConnectionConfig.from_env(schema_override=schema_override)
    kwargs = cfg.connect_kwargs()
    kwargs.update(extra_kwargs)
    return snowflake.connector.connect(**kwargs)
