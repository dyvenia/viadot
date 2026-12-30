"""Tasks for OneStream API."""

from itertools import product
from typing import Any, Literal

import pandas as pd
from prefect import task
import requests

from viadot.config import get_source_credentials
from viadot.orchestration.prefect.exceptions import MissingSourceCredentialsError
from viadot.orchestration.prefect.utils import get_credentials
from viadot.sources.onestream import OneStream


@task(
    retries=1,
    log_prints=True,
    retry_delay_seconds=5,
    cache_result_in_memory=False,
)
def create_batch_list_of_custom_subst_vars(
    custom_subst_vars: dict[str, list[Any]],
) -> list[dict[str, list[Any]]]:
    """Generate all combinations of custom substitution variables as batch dictionaries.

    Each combination is used as a separate batch when batch_by_subst_vars is True,
    allowing for individual processing and storage of parquet files in S3.

    Args:
        custom_subst_vars (dict[str, list[Any]]): Dictionary where each key maps to a
        list of possible values for that substitution variable. The cartesian product
            of these lists will be computed.

    Returns:
        list[dict[str, list[Any]]]: List of dictionaries for substitution
            variables, each representing a unique combination of custom variable values.
            Each dictionary has the same keys as the input but with single values
                selected from the corresponding lists.

    Raises:
        ValueError: If custom_subst_vars is empty or contains empty lists.
    """
    if not custom_subst_vars:
        msg = "Custom_subst_vars cannot be empty."
        raise ValueError(msg)

    if any(not values for values in custom_subst_vars.values()):
        msg = "All substitution variable lists must contain at least one value."
        raise ValueError(msg)

    return [
        dict(
            zip(
                custom_subst_vars.keys(),
                [[value] for value in combination],
                strict=False,
            )
        )
        for combination in product(*custom_subst_vars.values())
    ]


@task(
    retries=3,
    log_prints=True,
    retry_delay_seconds=10,
    timeout_seconds=60 * 60,
    cache_result_in_memory=False,
)
def onestream_to_df(
    base_url: str,
    application: str,
    api: Literal["data_adapter", "sql_query"],
    credentials_secret: str | None = None,
    credentials: dict[str, Any] | None = None,
    config_key: str | None = None,
    params: dict[str, str] | None = None,
    if_empty: Literal["warn", "skip", "fail"] = "fail",
    **kwargs,
) -> pd.DataFrame:
    """Extract data from a OneStream API endpoint into a Pandas DataFrame.

    This is a generic task that works with multiple OneStream endpoint types
    (data_adapter, sql_query) by leveraging the internal dispatcher pattern which
    executes the API endpoint-specific function to get the data.
    All endpoint-specific parameters should be passed as keyword arguments.

    Args:
        base_url (str): The base URL of the OneStream API.
        application (str): The name of the OneStream application.
        api (Literal["data_adapter", "sql_query"]): The API endpoint type.
        credentials_secret (str, optional): Azure Key Vault secret containing
            OneStream credentials. If neither this nor config_key is provided,
            an error is raised. Defaults to None.
        credentials (dict[str, Any], optional): Credentials to OneStream.
            If provided, this value has priority over `config_key`
            and `credentials_secret`. Defaults to None.
        config_key (str, optional): Alternate config key from the local
            environment file. Defaults to None.
        params (dict[str, str], optional): Additional parameters.
            Defaults to None.
        if_empty (Literal["warn", "skip", "fail"], optional): What to do if
            the API returns no data. Defaults to "fail"
        **kwargs: Endpoint-specific parameters.
            For "data_adapter":
                - adapter_name (str): Name of the OneStream adapter to query.
                - workspace_name (str, optional): Name of the workspace.
                  Defaults to "MainWorkspace".
                - adapter_response_key (str, optional): Key in the JSON
                  response. Defaults to "Results".
                - custom_subst_vars (dict[str, list[Any]], optional): Custom
                  substitution variables.
            For "sql_query":
                - sql_query (str): The SQL query to execute.
                - custom_subst_vars (dict, optional): Custom substitution
                  variables.
                - db_location (str, optional): Database location.
                  Defaults to "Application".
                - results_table_name (str, optional): Results table name.
                  Defaults to "Results".
                - external_db (str, optional): External database name.
                  Defaults to "".

    Raises:
        MissingSourceCredentialsError: If none of `credentials`,
            `config_key`, or `credentials_secret` is provided.

    Returns:
        pd.DataFrame: The extracted data as a Pandas DataFrame.
    """
    if not (credentials or config_key or credentials_secret):
        raise MissingSourceCredentialsError

    credentials = (
        credentials
        or get_source_credentials(config_key)
        or get_credentials(credentials_secret)
    )
    onestream = OneStream(
        base_url=base_url,
        application=application,
        credentials=credentials,
        config_key=config_key,
        params=params,
    )

    return onestream.to_df(api=api, if_empty=if_empty, **kwargs)


@task(retries=0, log_prints=True, retry_delay_seconds=10, timeout_seconds=60 * 60)
def onestream_run_data_management_seq(
    base_url: str,
    application: str,
    dm_seq_name: str,
    credentials_secret: str | None = None,
    credentials: dict[str, Any] | None = None,
    config_key: str | None = None,
    custom_subst_vars: dict[str, str | list[Any]] | None = None,
    workspace_name: str | None = None,
    params: dict[str, str] | None = None,
) -> requests.Response:
    """Run a OneStream Data Management Sequence.

    Args:
        base_url (str): OneStream base server URL.
        application (str): OneStream application name.
        dm_seq_name (str): Data Management Sequence name.
        credentials_secret (str, optional): Key Vault secret name. Defaults to None.
        credentials (dict[str, Any], optional): Credentials to OneStream.
            If provided, this value has priority over `config_key`
            and `credentials_secret`. Defaults to None.
        config_key (str, optional): Viadot config key. Defaults to None.
        custom_subst_vars (dict[str, str | list[Any]], optional): Variables passed
            to the sequence (e.g. the apiExtract_* variables). A list is sent as
            one multiple selection in brackets, e.g. ["C#Local", "C#EUR"] becomes
            "[C#Local, C#EUR]". A string is sent unchanged. Defaults to None.
        workspace_name (str, optional): Workspace containing the sequence.
            Defaults to None.
        params (dict[str, str], optional): API parameters. Defaults to None.

    Raises:
        MissingSourceCredentialsError: If none of `credentials`, `config_key`,
            or `credentials_secret` is provided.
        RuntimeError: If OneStream returns a non-success HTTP status.

    Returns:
        requests.Response: Sequence execution response.
    """
    if not (credentials or config_key or credentials_secret):
        raise MissingSourceCredentialsError

    credentials = (
        credentials
        or get_source_credentials(config_key)
        or get_credentials(credentials_secret)
    )
    onestream = OneStream(
        base_url=base_url,
        application=application,
        credentials=credentials,
        config_key=config_key,
        params=params,
    )

    response = onestream.execute(
        api="run_data_management_seq",
        dm_seq_name=dm_seq_name,
        custom_subst_vars=custom_subst_vars,
        workspace_name=workspace_name,
    )
    if not response.ok:
        msg = f"OneStream sequence {dm_seq_name!r} failed with HTTP {response.status_code}: {response.text[:500]!r}"
        raise RuntimeError(msg)

    return response
