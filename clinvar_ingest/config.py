import os
import pathlib
from typing import Annotated, Literal

from dotenv import dotenv_values
from pydantic import BaseModel, Field, SecretStr, field_validator

_dotenv_env = os.environ.get("DOTENV_ENV", "dev")
_dotenv_values = dotenv_values(pathlib.Path(__file__).parent / f".{_dotenv_env}.env")


def env_or_dotenv_or(key_name: str, default: str | None = None, throw: bool = False) -> str:
    """
    Retrieves a value from the environment.
    If not set, retrieve it from the dotenv file.
    If not set in the dotenv file, return the default value.

    If throw is True, and the value and default is falsy, raise a ValueError.
    """
    val = os.environ.get(key_name, _dotenv_values.get(key_name, default))
    if throw and not val:
        raise ValueError(f"{key_name} must be set")
    return val


class Env(BaseModel):
    pass


class BaseEnv(Env):
    bq_dest_project: str
    bq_meta_dataset: str
    slack_token: SecretStr | None
    slack_channel: str
    location: str
    release_tag: str
    schema_version: str
    file_format_mode: Literal["vcv", "rcv", "bq", "sp", "vrsify"]


def _get_base_env() -> BaseEnv:
    return BaseEnv(
        bq_dest_project=env_or_dotenv_or("BQ_DEST_PROJECT", throw=True),
        bq_meta_dataset=env_or_dotenv_or("CLINVAR_INGEST_BQ_META_DATASET", default="clinvar_ingest"),
        slack_token=env_or_dotenv_or("CLINVAR_INGEST_SLACK_TOKEN"),
        # defaults to test "clinvar-message-test"
        slack_channel=env_or_dotenv_or("CLINVAR_INGEST_SLACK_CHANNEL", default="C06QFR0278D"),
        release_tag=env_or_dotenv_or("CLINVAR_INGEST_RELEASE_TAG", throw=True),
        schema_version=env_or_dotenv_or("CLINVAR_INGEST_SCHEMA_VERSION", default="v2"),
        location=env_or_dotenv_or("CLINVAR_INGEST_LOCATION", default="us-east1"),
        file_format_mode=env_or_dotenv_or("file_format", throw=True),
    )


class ClinVarEnv(BaseEnv):
    bucket_name: str
    bucket_staging_prefix: str
    parse_output_prefix: str
    executions_output_prefix: str

    @field_validator("bucket_name")
    @classmethod
    def _validate_bucket_name(cls, v, _info):
        if not v:
            raise ValueError("CLINVAR_INGEST_BUCKET must be set")
        return v


def get_file_ingest_env() -> ClinVarEnv:
    _base_env = _get_base_env()
    env = ClinVarEnv(
        **_base_env.model_dump(),
        bucket_name=env_or_dotenv_or("CLINVAR_INGEST_BUCKET", throw=True),
        bucket_staging_prefix=env_or_dotenv_or("CLINVAR_INGEST_STAGING_PREFIX", default="clinvar_xml"),
        parse_output_prefix=env_or_dotenv_or("CLINVAR_INGEST_PARSED_PREFIX", default="clinvar_parsed"),
        executions_output_prefix=env_or_dotenv_or("CLINVAR_INGEST_EXECUTIONS_PREFIX", default="executions"),
    )
    _set_env(env)
    return env


class StoredProceduresEnv(BaseEnv):
    clinvar_gks_bucket: Annotated[str, Field(description="The GKS bucket where the VI files are stored.")]


def get_stored_procedures_env() -> StoredProceduresEnv:
    _base_env = _get_base_env()
    env = StoredProceduresEnv(
        **_base_env.model_dump(),
        clinvar_gks_bucket=env_or_dotenv_or("CLINVAR_GKS_BUCKET", throw=True),
    )
    _set_env(env)
    return env


class VrsifyEnv(BaseEnv):
    clinvar_gks_bucket: Annotated[
        str, Field(description="The GKS bucket holding the VI exports and the VRS output written beside them.")
    ]


def get_vrsify_env() -> VrsifyEnv:
    _base_env = _get_base_env()
    env = VrsifyEnv(
        **_base_env.model_dump(),
        clinvar_gks_bucket=env_or_dotenv_or("CLINVAR_GKS_BUCKET", throw=True),
    )
    _set_env(env)
    return env


def _set_env(env: Env):
    if getattr(Env, "env", None) is None:
        Env.env = env
    return Env.env


def get_env() -> Env:
    return getattr(Env, "env", get_file_ingest_env())
