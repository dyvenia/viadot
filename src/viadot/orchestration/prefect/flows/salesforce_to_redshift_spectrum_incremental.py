"""Extract data from Salesforce API and load it into AWS Redshift Spectrum."""

from datetime import UTC, datetime
from typing import Literal

from botocore.exceptions import ClientError
from prefect import flow
from prefect.logging import get_run_logger

from viadot.config import get_source_credentials
from viadot.orchestration.dbt.incremental_store import (
    S3IncrementalStore,
    build_incremental_state,
)
from viadot.orchestration.prefect.tasks import (
    df_to_redshift_spectrum,
    salesforce_to_df,
)
from viadot.orchestration.prefect.utils import (
    with_flow_timeout_param,
    with_state_tracking_and_downstream_triggering,
)


@flow(
    name="Salesforce extraction to redshift spectrum",
    retries=1,
    retry_delay_seconds=60,
)
@with_flow_timeout_param()
@with_state_tracking_and_downstream_triggering(node_name_param="table")
def salesforce_to_redshift_spectrum_incremental(  # noqa
    to_path: str,
    schema_name: str,
    table: str,
    cursor_column: str,
    incremental_state_path: str,
    primary_key_column: str,
    extension: str = ".parquet",
    if_exists: Literal["overwrite", "append"] = "overwrite",
    partition_cols: list[str] | None = None,
    compression: Literal["snappy", "gzip", "zstd"] | None = None,
    sep: str = ",",
    aws_config_key: str | None = None,
    credentials_secret: str | None = None,
    salesforce_credentials_secret: str | None = None,
    env: str | None = None,
    domain: str | None = None,
    instance_url: str | None = None,
    query: str | None = None,
    salesforce_table: str | None = None,
    columns: list[str] | None = None,
    chunk_size: int | None = None,
    date_format: str | None = "%Y-%m-%dT%H:%M:%S.%f%z",
    cursor_current_value: str = "1970-01-01T00:00:00.000+0000",
    cursor_start_value: str | None = None,
    cursor_end_value: str | None = None,
) -> None:
    """Extract data from Salesforce API and load it into AWS Redshift Spectrum.

    Args:
        to_path (str): The destination path in the AWS Redshift Spectrum
            storage (S3) where the data will be saved.
        schema_name (str): The name of the schema under which the table
            will be created or updated.
        table (str): The name of the target table in AWS Redshift Spectrum.
        cursor_column (str): Name of a column that will be used to filter out old data.
        incremental_state_path (str): Path under which file describing table's
            incremental state will be stored.
        primary_key_column (str): Name of a column that will be used as a primary key
            for merging.
        extension (str, optional): The file extension to use for the
            output files. Defaults to ".parquet".
        if_exists (Literal["overwrite", "append"], optional): What to do
            if the table already exists. Defaults to "overwrite".
        partition_cols (list[str], optional): The columns to partition the
            data by when writing to storage. Defaults to None.
        compression (Literal["snappy", "gzip", "zstd"], optional): The
            compression algorithm to use for the output files. Defaults to
            None.
        sep (str, optional): The separator to use, if applicable to the
            chosen `extension`. Defaults to ",".
        aws_config_key (str, optional): The key in the viadot config
            holding AWS credentials. Defaults to None.
        credentials_secret (str, optional): The name of the secret storing
            AWS credentials, alternative to `aws_config_key`. Defaults to
            None.
        salesforce_credentials_secret (str, optional): The name of the
            secret storing Salesforce credentials. Defaults to None.
        env (str, optional): The environment to connect to, e.g. "prod" or
            "sandbox". Defaults to None.
        domain (str, optional): The Salesforce domain to use when
            authenticating. Defaults to None.
        instance_url (str, optional): The Salesforce instance URL to use
            when authenticating. Defaults to None.
        query (str, optional): A custom SOQL query to use for extracting
            data from Salesforce. Defaults to None.
        salesforce_table (str, optional): The name of the Salesforce
            table to extract data from. Defaults to None.
        columns (list[str], optional): The list of columns to extract from
            the Salesforce table. Defaults to None.
        chunk_size (int, optional): The number of rows to be fetched in each chunk.
            Defaults to None.
        date_format (str, optional): Date format in case when cursor column's date is
            string. Defaults to "%Y-%m-%dT%H:%M:%S.%f%z".
        cursor_current_value (str, optional): Value used as current value for cursor
            column. Initialized to provide initial (lowest possible) timestamp for
            filtering. Defaults to "1970-01-01T00:00:00.000+0000".
        cursor_column_start_value (str | None, optional): Starting value in cursor
            column for range in case backfill needs to be executed. Defaults to None.
        cursor_column_end_value (str | None, optional): Ending value in cursor
            column for range in case backfill needs to be executed. Defaults to None.

    Raises:
        ClientError: in case something goes wrong when trying to read incremental state
            and it's not expected error telling that file does not exist.
    """
    logger = get_run_logger()
    logger.info("Starting Salesforce extraction.")
    aws_credentials = get_source_credentials(aws_config_key)
    incremental_store = S3IncrementalStore(
        store_type="s3",
        incremental_path=incremental_state_path,
        credentials=aws_credentials,
    )
    if cursor_start_value and cursor_end_value:
        logger.info("Executing backfill.")
        query += f" WHERE {cursor_column} BETWEEN TIMESTAMP {cursor_start_value} AND TIMESTAMP {cursor_end_value}"
    else:
        logger.info("Executing incremental load.")
        try:
            data, _etag = incremental_store.read()
            cursor_current_value = data["cursor_column_current_value"]
            query += f" WHERE {cursor_column} > {cursor_current_value}"
            cursor_current_value = datetime.strptime(
                cursor_current_value, date_format
            ).astimezone(UTC)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "NoSuchKey":
                logger.info(
                    f"No incremental state found in the store for {table}. Executing new load and creating new incremental state file."
                )
            else:
                raise
    logger.info(f"Executing query: {query}.")
    chunks = salesforce_to_df(
        salesforce_credentials_secret=salesforce_credentials_secret,
        env=env,
        domain=domain,
        instance_url=instance_url,
        query=query,
        table=salesforce_table,
        columns=columns,
        chunk_size=chunk_size,
    )
    chunk_count = 0
    for i, chunk_df in enumerate(chunks):
        logger.info(f"Processing chunk number {i}; chunk_df.shape={chunk_df.shape}.")
        df_to_redshift_spectrum(
            df=chunk_df,
            to_path=to_path,
            schema_name=schema_name,
            table=table,
            extension=extension,
            if_exists=if_exists if i == 0 else "append",
            partition_cols=partition_cols,
            compression=compression,
            sep=sep,
            config_key=aws_config_key,
            credentials_secret=credentials_secret,
        )
        chunk_count += 1
        if not cursor_start_value and not cursor_end_value:
            cursor_current_value = max(
                cursor_current_value,
                datetime.strptime(
                    chunk_df[cursor_column].max(), date_format
                ).astimezone(UTC),
            )
    logger.info(f"Processed {chunk_count} chunks.")
    if not cursor_start_value and not cursor_end_value:
        logger.info(f"Updating incremental state store for {table}")
        incremental_state = build_incremental_state(
            cursor_column_name=cursor_column,
            primary_key_column_name=primary_key_column,
            cursor_column_current_value=cursor_current_value.strftime(
                format=date_format
            ),
        )
        logger.info(f"Writing incremental state: {incremental_state}")
        incremental_store.write(table_incremental_state=incremental_state)
        logger.info("Incremental state updated.")
