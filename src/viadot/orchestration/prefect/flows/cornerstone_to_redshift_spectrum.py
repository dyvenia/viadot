"""Extract a Cornerstone object and load it into Redshift Spectrum."""

from typing import Any, Literal

from prefect import flow

from viadot.orchestration.prefect.tasks import (
    cornerstone_to_df,
    df_to_redshift_spectrum,
)
from viadot.orchestration.prefect.utils import (
    with_flow_timeout_param,
    with_state_tracking_and_downstream_triggering,
)


@flow(
    name="extract--cornerstone--redshift_spectrum",
    description="Extract a Cornerstone DEAPI object and load it into Redshift Spectrum.",
    retries=1,
    retry_delay_seconds=60,
)
@with_flow_timeout_param()
@with_state_tracking_and_downstream_triggering(node_name_param="table")
def cornerstone_to_redshift_spectrum(  # noqa: PLR0913
    resource: str,
    to_path: str,
    schema_name: str,
    table: str,
    *,
    query_params: dict[str, Any] | None = None,
    cornerstone_config_key: str | None = None,
    cornerstone_credentials_secret: str | None = None,
    extension: str = ".parquet",
    if_exists: Literal["overwrite", "append"] = "overwrite",
    partition_cols: list[str] | None = None,
    index: bool = False,
    compression: str | None = None,
    aws_sep: str = ",",
    aws_config_key: str | None = None,
    aws_credentials_secret: str | None = None,
    columns_to_encrypt: list[str] | None = None,
    encryption_key_secret: str | None = None,
) -> None:
    """Extract one Cornerstone resource and publish it to Redshift Spectrum.

    Args:
        resource: Cornerstone core-object resource name.
        to_path: S3 location used by Redshift Spectrum.
        schema_name: AWS Glue catalog database name.
        table: AWS Glue catalog table name and state-tracking node name.
        query_params: Optional OData query parameters.
        cornerstone_config_key: viadot config key containing Cornerstone credentials.
        cornerstone_credentials_secret: Prefect Secret block name containing the
            Cornerstone ``base_url`` and OAuth client credentials.
        extension: File format extension written to S3.
        if_exists: Whether to overwrite or append to the existing table.
        partition_cols: Optional columns used to partition the dataset.
        index: Whether to write the pandas index.
        compression: Optional output compression codec.
        aws_sep: CSV delimiter; ignored for Parquet output.
        aws_config_key: viadot config key containing AWS credentials.
        aws_credentials_secret: Prefect Secret block name containing AWS credentials.
        columns_to_encrypt: Optional Cornerstone columns to Fernet-encrypt before load.
        encryption_key_secret: Prefect Secret block name containing the Fernet key.

    Note:
        State tracking and downstream-node triggering parameters are injected by
        ``with_state_tracking_and_downstream_triggering``.
    """
    dataframe = cornerstone_to_df(
        resource=resource,
        query_params=query_params,
        config_key=cornerstone_config_key,
        credentials_secret=cornerstone_credentials_secret,
        columns_to_encrypt=columns_to_encrypt,
        encryption_key_secret=encryption_key_secret,
    )
    df_to_redshift_spectrum(
        df=dataframe,
        to_path=to_path,
        schema_name=schema_name,
        table=table,
        extension=extension,
        if_exists=if_exists,
        partition_cols=partition_cols,
        index=index,
        compression=compression,
        sep=aws_sep,
        config_key=aws_config_key,
        credentials_secret=aws_credentials_secret,
    )
