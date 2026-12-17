"""Tests for Cornerstone Prefect tasks and flows."""

from importlib import import_module
from unittest.mock import MagicMock

from cryptography.fernet import Fernet
import pandas as pd
import pytest

from viadot.orchestration.prefect.exceptions import MissingSourceCredentialsError
from viadot.orchestration.prefect.flows import cornerstone_to_redshift_spectrum
from viadot.orchestration.prefect.tasks import cornerstone_to_df
from viadot.sources.cornerstone import Cornerstone


flow_module = import_module(
    "viadot.orchestration.prefect.flows.cornerstone_to_redshift_spectrum"
)
task_module = import_module("viadot.orchestration.prefect.tasks.cornerstone")
BLOCK_NAME = "cornerstone"
PII_KEY_BLOCK = "pii-fernet-key"


def test_cornerstone_to_df_passes_resource_and_credentials(monkeypatch):
    dataframe = pd.DataFrame({"id": [1]})
    source = MagicMock()
    source.to_df.return_value = dataframe
    connector = MagicMock(return_value=source)
    monkeypatch.setattr(task_module, "Cornerstone", connector)
    monkeypatch.setattr(task_module, "get_run_logger", MagicMock())

    result = cornerstone_to_df.fn(
        resource="users_core",
        query_params={"$top": 10},
        credentials_secret=BLOCK_NAME,
    )

    assert result is dataframe
    connector.assert_called_once_with(
        resource="users_core",
        api="deapi",
        query_params={"$top": 10},
        credentials=None,
        credentials_secret=BLOCK_NAME,
        config_key=None,
        columns_to_encrypt=None,
        encryption_key=None,
    )
    source.to_df.assert_called_once_with()


def test_cornerstone_to_df_requires_a_credential_source():
    with pytest.raises(MissingSourceCredentialsError):
        cornerstone_to_df.fn(resource="users_core")


def test_cornerstone_to_df_resolves_encryption_secret_before_connector(monkeypatch):
    dataframe = pd.DataFrame({"name": ["ciphertext"]})
    source = MagicMock()
    source.to_df.return_value = dataframe
    connector = MagicMock(return_value=source)
    get_secret = MagicMock(return_value=Fernet.generate_key().decode("ascii"))
    monkeypatch.setattr(task_module, "Cornerstone", connector)
    monkeypatch.setattr(task_module, "get_credentials", get_secret)
    monkeypatch.setattr(task_module, "get_run_logger", MagicMock())

    result = cornerstone_to_df.fn(
        resource="users_core",
        credentials_secret=BLOCK_NAME,
        columns_to_encrypt=["name"],
        encryption_key_secret=PII_KEY_BLOCK,
    )

    assert result is dataframe
    get_secret.assert_called_once_with(PII_KEY_BLOCK)
    assert connector.call_args.kwargs["columns_to_encrypt"] == ["name"]
    assert connector.call_args.kwargs["encryption_key"] == get_secret.return_value
    assert "encryption_key_secret" not in connector.call_args.kwargs


def test_cornerstone_to_df_rejects_missing_encryption_secret_before_connector(
    monkeypatch,
):
    connector = MagicMock()
    monkeypatch.setattr(task_module, "Cornerstone", connector)
    monkeypatch.setattr(task_module, "get_credentials", MagicMock(return_value=None))

    with pytest.raises(ValueError, match="encryption_key_secret is required"):
        cornerstone_to_df.fn(
            resource="users_core",
            credentials_secret=BLOCK_NAME,
            columns_to_encrypt=["name"],
        )

    connector.assert_not_called()


def test_cornerstone_to_redshift_spectrum_connects_extract_and_load_tasks(
    monkeypatch,
):
    dataframe = pd.DataFrame({"id": [1]})
    extract = MagicMock(return_value=dataframe)
    load = MagicMock()
    monkeypatch.setattr(flow_module, "cornerstone_to_df", extract)
    monkeypatch.setattr(flow_module, "df_to_redshift_spectrum", load)

    cornerstone_to_redshift_spectrum.fn(
        resource="users_core",
        to_path="s3://bucket/cornerstone",
        schema_name="raw",
        table="users_core",
        cornerstone_credentials_secret=BLOCK_NAME,
        aws_config_key="aws",
    )

    extract.assert_called_once_with(
        resource="users_core",
        query_params=None,
        config_key=None,
        credentials_secret=BLOCK_NAME,
        columns_to_encrypt=None,
        encryption_key_secret=None,
    )
    load.assert_called_once_with(
        df=dataframe,
        to_path="s3://bucket/cornerstone",
        schema_name="raw",
        table="users_core",
        extension=".parquet",
        if_exists="overwrite",
        partition_cols=None,
        index=False,
        compression=None,
        sep=",",
        config_key="aws",
        credentials_secret=None,
    )


def test_cornerstone_flow_passes_encrypted_dataframe_to_spectrum_writer(monkeypatch):
    key = Fernet.generate_key()
    response = MagicMock()
    response.status_code = 200
    response.headers = {}
    response.json.return_value = {"value": [{"Id": 42, "name": "Ada"}]}
    response.raise_for_status.return_value = None
    session = MagicMock()
    session.post.return_value = MagicMock(
        status_code=200,
        headers={},
        json=MagicMock(return_value={"access_token": "test-token", "expires_in": 3600}),
    )
    session.get.return_value = response
    connector = Cornerstone(
        resource="users_core",
        credentials={
            "base_url": "https://stage.csod.com",
            "client_id": "client-id",
            "client_secret": "client-secret",  # pragma: allowlist secret
        },
        columns_to_encrypt=["name"],
        encryption_key=key.decode("ascii"),
        session=session,
    )
    connector._wait_for_throttle = MagicMock()
    encrypted_dataframe = connector.to_df()
    extract = MagicMock(return_value=encrypted_dataframe)
    load = MagicMock()
    monkeypatch.setattr(flow_module, "cornerstone_to_df", extract)
    monkeypatch.setattr(flow_module, "df_to_redshift_spectrum", load)

    cornerstone_to_redshift_spectrum.fn(
        resource="users_core",
        to_path="s3://restricted/cornerstone",
        schema_name="ppl",
        table="users_core",
        cornerstone_credentials_secret=BLOCK_NAME,
        columns_to_encrypt=["name"],
        encryption_key_secret=PII_KEY_BLOCK,
    )

    writer_dataframe = load.call_args.kwargs["df"]
    assert writer_dataframe.at[0, "Id"] == 42
    assert writer_dataframe.at[0, "name"] != "Ada"
    assert Fernet(key).decrypt(writer_dataframe.at[0, "name"].encode()) == b'"Ada"'
    assert "client-secret" not in repr(writer_dataframe)
    assert extract.call_args.kwargs["columns_to_encrypt"] == ["name"]
    assert extract.call_args.kwargs["encryption_key_secret"] == PII_KEY_BLOCK
