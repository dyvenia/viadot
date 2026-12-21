"""Tasks for interacting with SAP OBDC."""

from typing import Any

import pandas as pd
from prefect import task
from prefect.logging import get_run_logger

from viadot.config import get_source_credentials
from viadot.orchestration.prefect.exceptions import MissingSourceCredentialsError
from viadot.orchestration.prefect.utils import get_credentials
from viadot.sources.base import Record
from viadot.sources.sap_odbc import SAPODBC


@task(retries=3, retry_delay_seconds=10, timeout_seconds=60 * 60 * 3)
def sap_odbc_to_df(
    query: str,
    credentials_secret: str | None = None,
    credentials: dict[str, Any] | None = None,
    config_key: str | None = None,
    timeout: int = 60 * 60,
) -> pd.DataFrame:
    """Load the result of a SAP ODBC Database query into a pandas DataFrame.

    Args:
        query (str, required): The query to execute on the SAP HANA database.
            If the query doesn't start with "SELECT" returns an empty DataFrame.
        credentials_secret (str, optional): The name of the secret storing
            the credentials. Defaults to None.
            More info on: https://docs.prefect.io/concepts/blocks/
        credentials (dict[str, Any], optional): Credentials to SAP ODBC.
            If provided, this value has priority over `config_key`
            and `credentials_secret`. Defaults to None.
        config_key (str, optional): The key in the viadot config holding relevant
            credentials. Defaults to None.

    Returns:
        pd.Dataframe: The resulting data as a pandas DataFrame.
    """
    if not (credentials or config_key or credentials_secret):
        raise MissingSourceCredentialsError

    logger = get_run_logger()

    credentials = (
        credentials
        or get_source_credentials(config_key)
        or get_credentials(credentials_secret)
    )  # type: ignore
    sap_odbc = SAPODBC(credentials=credentials, timeout=timeout)
    df = sap_odbc.to_df(query=query)
    nrows = df.shape[0]
    ncols = df.shape[1]

    logger.info(
        f"Successfully downloaded {nrows} rows and {ncols} columns of data to a DataFrame."
    )
    return df


@task(retries=3, retry_delay_seconds=10, timeout_seconds=60 * 60 * 3)
def sap_odbc_query(
    query: str,
    credentials_secret: str | None = None,
    credentials: dict[str, Any] | None = None,
    config_key: str | None = None,
    timeout: int = 60 * 60,
) -> list[Record] | bool:
    """Execute a query on SAP ODBC.

    Args:
        query (str, required): The query to execute on the SAP ODBC database.
        credentials_secret (str, optional): The name of the secret storing
            the credentials. Defaults to None.
            More info on: https://docs.prefect.io/concepts/blocks/
        credentials (dict[str, Any], optional): Credentials to SAP ODBC.
            If provided, this value has priority over `config_key`
            and `credentials_secret`. Defaults to None.
        config_key (str, optional): The key in the viadot config holding relevant
            credentials. Defaults to None.
    """
    if not (credentials or config_key or credentials_secret):
        raise MissingSourceCredentialsError

    logger = get_run_logger()

    credentials = (
        credentials
        or get_source_credentials(config_key)
        or get_credentials(credentials_secret)
    )
    sap_odbc = SAPODBC(credentials=credentials, timeout=timeout)
    result = sap_odbc.run(query)

    logger.info("Successfully ran the query.")
    return result
