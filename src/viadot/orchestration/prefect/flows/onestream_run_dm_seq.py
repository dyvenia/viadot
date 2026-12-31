"""Run a OneStream Data Management sequence."""

from typing import Any

from prefect import flow
from prefect.logging import get_run_logger

from viadot.orchestration.prefect.tasks import onestream_run_data_management_seq
from viadot.orchestration.prefect.utils import (
    with_flow_timeout_param,
    with_state_tracking_and_downstream_triggering,
)


@flow(
    name="run--onestream_data_management_seq",
    description="Run a OneStream Data Management sequence.",
    retries=0,  # A retry could start the sequence again or lock the API token
)
@with_flow_timeout_param()
@with_state_tracking_and_downstream_triggering(node_name_param="dm_seq_name")
def onestream_run_dm_seq(
    base_url: str,
    application: str,
    dm_seq_name: str,
    workspace_name: str | None = None,
    custom_subst_vars: dict[str, str | list[Any]] | None = None,
    params: dict[str, str] | None = None,
    onestream_credentials_secret: str | None = None,
    onestream_config_key: str | None = None,
) -> None:
    """Run a OneStream Data Management sequence.

    API documentation:
    https://documentation.onestream.com/1384528/Content/REST%20API/OneStream%20WebAPI%20Endpoints.html

    The flow only triggers the sequence. It does not ingest any output, so it can
    be used for sequences that generate files (e.g. in S3) as well as for ones that
    don't. Ingestion of generated files should be handled by a separate flow.

    Args:
        base_url (str): OneStream base server URL.
        application (str): OneStream application name.
        dm_seq_name (str): Name of the Data Management sequence to run.
        workspace_name (str, optional): Workspace containing the sequence.
            Defaults to None.
        custom_subst_vars (dict[str, str | list[Any]], optional): Variables passed
            to the sequence, e.g. the apiExtract_* variables. Lists are sent as a
            single multiple selection in brackets, e.g.
            {"apiExtract_Entity": ["C#Local", "C#EUR"]} is sent as
            "apiExtract_Entity=[C#Local, C#EUR]". A string value is sent unchanged,
            so "[C#Local, C#EUR]" also works. Defaults to None.
        params (dict[str, str], optional): Additional API parameters.
            Defaults to None.
        onestream_credentials_secret (str, optional): Name of secret storing
            OneStream credentials. Defaults to None.
        onestream_config_key (str, optional): Key in viadot config for OneStream
            credentials. Defaults to None.

    Note:
        State tracking and downstream node triggering parameters are injected by the
        ``with_state_tracking_and_downstream_triggering`` decorator. See its docstring
        for details on available state and trigger parameters.
    """
    logger = get_run_logger()
    logger.info(
        f"Running OneStream Data Management sequence: {dm_seq_name} "
        f"(application: {application}, workspace: {workspace_name})"
    )

    response = onestream_run_data_management_seq(
        base_url=base_url,
        application=application,
        dm_seq_name=dm_seq_name,
        workspace_name=workspace_name,
        custom_subst_vars=custom_subst_vars,
        params=params,
        credentials_secret=onestream_credentials_secret,
        config_key=onestream_config_key,
    )

    logger.info(
        f"Sequence {dm_seq_name} finished with HTTP status {response.status_code}."
    )
