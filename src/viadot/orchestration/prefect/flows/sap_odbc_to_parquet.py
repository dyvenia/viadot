"""Flows for downloading data from SAP ODBC to Parquet file."""

from typing import Literal

from prefect import flow

from viadot.orchestration.prefect.tasks import sap_odbc_to_df
from viadot.orchestration.prefect.tasks.task_utils import df_to_parquet
from viadot.orchestration.prefect.utils import with_flow_timeout_param


@flow(
    name="extract--sap_odbc--parquet",
    description="Extract data from SAP ODBC and load it into Parquet file",
    retries=1,
    retry_delay_seconds=60,
)
@with_flow_timeout_param()
def sap_odbc_to_parquet(
    path: str,
    if_exists: Literal["append", "replace", "skip"] = "replace",
    query: str | None = None,
    credentials_secret: str | None = None,
    config_key: str = "SAP_OBDC",
    timeout: int = 60 * 60,
) -> None:
    """Download a pandas `DataFrame` from SAP ODBC load it into Parquet file.

    Args:
        path (str): Path to Parquet file, where the data will be located.
            Defaults to None.
        if_exists (Literal["append", "replace", "skip"], optional): What to do if the
            file exists. Defaults to "replace".
        query (str): The query to be executed with ODBC.
        credentials_secret (str, optional): The name of the Prefect Secret that
            stores SAP_OBDC credentials. Defaults to None.
        config_key (str, optional): The key in the viadot config holding relevant
            credentials. Defaults to "SAP_OBDC".
    """
    df = sap_odbc_to_df(
        query=query,
        config_key=config_key,
        credentials_secret=credentials_secret,
        timeout=timeout,
    )

    df_to_parquet(
        df=df,
        path=path,
        if_exists=if_exists,
    )
