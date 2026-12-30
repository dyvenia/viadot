"""Tasks for extracting data from Cornerstone."""

from typing import Any

import pandas as pd
from prefect import task
from prefect.logging import get_run_logger

from viadot.orchestration.prefect.exceptions import MissingSourceCredentialsError
from viadot.orchestration.prefect.utils import get_credentials
from viadot.sources import Cornerstone
from viadot.sources.cornerstone import API_TYPE


@task(retries=3, retry_delay_seconds=10, timeout_seconds=60 * 60)
def cornerstone_to_df(
    resource: str,
    api: API_TYPE = "deapi",
    query_params: dict[str, Any] | None = None,
    credentials_secret: str | None = None,
    config_key: str | None = None,
    credentials: dict[str, Any] | None = None,
    columns_to_encrypt: list[str] | None = None,
    encryption_key_secret: str | None = None,
) -> pd.DataFrame:
    """Fetch one Cornerstone DEAPI object into a DataFrame.

    Args:
        resource: Cornerstone core-object resource name.
        api: API family. Currently only ``"deapi"`` is supported.
        query_params: Optional OData query parameters.
        credentials_secret: Prefect Secret block name containing ``base_url`` and the
            OAuth client credentials.
        config_key: viadot config key containing Cornerstone credentials.
        credentials: Explicit Cornerstone credentials; takes precedence over config
            and Prefect Secret lookup.
        columns_to_encrypt: Optional DataFrame columns to encrypt before returning.
        encryption_key_secret: Prefect Secret block name containing a Fernet key.

    Returns:
        DataFrame containing all records returned by the selected resource.

    Raises:
        MissingSourceCredentialsError: If no credentials, config key, or Secret name
            is provided.
    """
    if not (credentials or config_key or credentials_secret):
        raise MissingSourceCredentialsError

    encryption_key = None
    if columns_to_encrypt:
        if not encryption_key_secret:
            message = "encryption_key_secret is required when columns_to_encrypt is set"
            raise ValueError(message)
        encryption_key = get_credentials(encryption_key_secret)
        if not isinstance(encryption_key, str) or not encryption_key:
            message = "The configured encryption Secret must contain a Fernet key"
            raise ValueError(message)

    source = Cornerstone(
        resource=resource,
        api=api,
        query_params=query_params,
        credentials=credentials,
        credentials_secret=credentials_secret,
        config_key=config_key,
        columns_to_encrypt=columns_to_encrypt,
        encryption_key=encryption_key,
    )
    dataframe = source.to_df()
    get_run_logger().info(
        "Fetched %s rows and %s columns from Cornerstone resource %s",
        len(dataframe.index),
        len(dataframe.columns),
        resource,
    )
    return dataframe
