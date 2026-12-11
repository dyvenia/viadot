"""Tests for Cornerstone Prefect tasks and flows."""

from importlib import import_module
from unittest.mock import MagicMock

import pandas as pd
import pytest

from viadot.orchestration.prefect.exceptions import MissingSourceCredentialsError
from viadot.orchestration.prefect.flows import cornerstone_to_redshift_spectrum
from viadot.orchestration.prefect.tasks import cornerstone_to_df


flow_module = import_module(
    "viadot.orchestration.prefect.flows.cornerstone_to_redshift_spectrum"
)
task_module = import_module("viadot.orchestration.prefect.tasks.cornerstone")
BLOCK_NAME = "cornerstone"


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
        base_url="https://stage.csod.com",
    )

    assert result is dataframe
    connector.assert_called_once_with(
        resource="users_core",
        api="deapi",
        query_params={"$top": 10},
        credentials=None,
        credentials_secret=BLOCK_NAME,
        config_key=None,
        base_url="https://stage.csod.com",
    )
    source.to_df.assert_called_once_with()


def test_cornerstone_to_df_requires_a_credential_source():
    with pytest.raises(MissingSourceCredentialsError):
        cornerstone_to_df.fn(resource="users_core")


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
        base_url="https://stage.csod.com",
        cornerstone_credentials_secret=BLOCK_NAME,
        aws_config_key="aws",
    )

    extract.assert_called_once_with(
        resource="users_core",
        query_params=None,
        config_key=None,
        credentials_secret=BLOCK_NAME,
        base_url="https://stage.csod.com",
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
