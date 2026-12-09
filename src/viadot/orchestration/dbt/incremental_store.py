"""Incremental state management."""

from abc import ABC, abstractmethod
from datetime import datetime
import json
import logging
from typing import Any, ClassVar, Self
from urllib.parse import urlparse

import boto3
from botocore.client import BaseClient

from viadot.orchestration.dbt.state_store import retry_on_s3_error


logger = logging.getLogger(__name__)


class IncrementalStore(ABC):
    """A class for managing incremental state storage."""

    _registry: ClassVar[dict[str, type]] = {}

    def __init_subclass__(cls, store_type: str | None = None, **kwargs: dict) -> None:
        """Register subclasses with a store_type for dynamic instantiation."""
        super().__init_subclass__(**kwargs)
        if store_type is not None:
            IncrementalStore._registry[store_type] = cls

    def __new__(cls, store_type: str, *_args: list, **_kwargs: dict) -> Self:
        """Create an instance of the appropriate subclass based on the store_type."""
        if cls is IncrementalStore:
            subclass = cls._registry.get(store_type)
            if subclass is None:
                msg = f"State store type '{store_type}' is not supported."
                raise NotImplementedError(msg)
            return super().__new__(subclass)
        return super().__new__(cls)

    def __init__(
        self,
        store_type: str,
        incremental_path: str,
        credentials: dict[str, Any] | None = None,
    ):
        """Initialize IncrementalStore.

        Args:
            store_type (str): What type of storage is used (as of now: only S3).
            incremental_path (str): Path to file storing incremental state.
            credentials (dict[str, Any] | None): Credentials for authentication with
                storage. Defaults to None.
        """
        self.store_type = store_type
        self.incremental_path = incremental_path
        self.credentials = credentials

    @abstractmethod
    def write(self, table_incremental_state: dict) -> None:
        """Write incremental state to incremental state file."""
        msg = "This method should be implemented by subclasses of StateStore."
        raise NotImplementedError(msg)

    @abstractmethod
    def create(self, table_incremental_state: dict) -> None:
        """Create a new incremental state object."""
        msg = "This method should be implemented by subclasses of StateStore."
        raise NotImplementedError(msg)

    @abstractmethod
    def update(self, table_incremental_state: dict) -> None:
        """Update incremental state file with new incremental state for given table."""
        msg = "This method should be implemented by subclasses of StateStore."
        raise NotImplementedError(msg)

    @abstractmethod
    def read(self, table_incremental_state: dict) -> None:
        """Read contents of the incremental state file for given table."""
        msg = "This method should be implemented by subclasses of StateStore."
        raise NotImplementedError(msg)


class S3IncrementalStore(IncrementalStore, store_type="s3"):
    """A class for managing incremental state storage in S3."""

    def __init__(self, *args, **kwargs: dict) -> None:
        """Initialize the S3IncrementalStore with given state path and credentials."""
        super().__init__(*args, **kwargs)
        self.bucket, self.key = self._parse_path(self.incremental_path)
        self.client = self._create_client()

    def _create_client(self) -> BaseClient:
        """Create client for interacting with S3.

        Returns:
            BaseClient: Client interacting with S3.
        """
        logger.info("Creating S3 client with provided AWS credentials.")

        if not self.credentials:
            logger.warning(
                "No credentials provided for S3IncrementalStore. Ensure that the environment has appropriate AWS credentials configured."
            )
            return boto3.Session().client("s3")

        session = boto3.Session(
            aws_access_key_id=self.credentials.get("aws_access_key_id"),
            aws_secret_access_key=self.credentials.get("aws_secret_access_key"),
            aws_session_token=self.credentials.get("aws_session_token"),
            region_name=self.credentials.get("region_name"),
        )
        logger.info("S3 client created successfully.")
        return session.client("s3", endpoint_url=self.credentials.get("endpoint_url"))

    @staticmethod
    def _parse_path(s3_uri: str) -> tuple[str, str]:
        """Parse an S3 URI into a (bucket, key) tuple.

        Args:
            s3_uri: S3 URI like "s3://bucket/path/to/object".

        Returns:
            tuple[str, str]: ``(bucket, key)`` tuple where ``key`` is the object path
                without a leading slash.

        Raises:
            ValueError: If the provided URI does not use S3.
        """
        logger.info("Parsing S3 URI...")
        parsed = urlparse(s3_uri)

        if parsed.scheme != "s3":
            msg = f"Invalid S3 URI: {s3_uri}"
            raise ValueError(msg)

        bucket = parsed.netloc
        key = parsed.path.lstrip("/")

        logger.info("S3 URI parsed.")
        return bucket, key

    @retry_on_s3_error(
        retryable_codes=("ConditionalRequestConflict",),
        max_retries=3,
        reraise_as={"PreconditionFailed": FileExistsError},
    )
    def create(self, table_incremental_state: dict) -> None:
        """Create a new incremental state file in S3.

        Args:
            table_incremental_state: A dictionary representing the incremental state of
                a single table.
        """
        logger.info(f"Creating new incremental state file for {self.key}...")
        body = json.dumps(
            table_incremental_state, indent=4, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        self.client.put_object(
            Bucket=self.bucket,
            Key=self.key,
            Body=body,
            ContentType="application/json",
            IfNoneMatch="*",
        )
        logger.info(f"Incremental state for {self.key} created.")

    def write(self, table_incremental_state: dict) -> None:
        """Store incremental state in the incremental state store.

        The file is expected to contain a mapping of table_name -> payload. This
        function will update the entry for ``node_state["table_name"]``.

        Args:
            table_incremental_state (dict): A dictionary representing the incremental
                state of a single table.
        """
        try:
            self.update(table_incremental_state=table_incremental_state)
        except FileNotFoundError:
            logger.info("Incremental state file not found in S3. Creating new file.")
            try:
                self.create(table_incremental_state=table_incremental_state)
            except FileExistsError:
                logger.info(
                    "Another write created file after initial read. Updating file..."
                )
                self.update(table_incremental_state=table_incremental_state)
                logger.info("Incremental status updated in S3 after create conflict.")

    @retry_on_s3_error(
        retryable_codes=("PreconditionFailed", "ConditionalRequestConflict"),
        max_retries=5,
        reraise_as={"NoSuchKey": FileNotFoundError},
    )
    def update(self, table_incremental_state: dict) -> dict:
        """Update the incremental state file in S3 with the given state.

        Args:
            table_incremental_state (dict): A dictionary representing the incremental
                state of a single table.
        """
        logger.info(f"Updating incremental state for {self.key}")
        previous_node_states, etag = self.read()
        new_node_states = {**previous_node_states, **table_incremental_state}
        body = json.dumps(
            new_node_states, indent=4, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        self.client.put_object(
            Bucket=self.bucket,
            Key=self.key,
            Body=body,
            ContentType="application/json",
            IfMatch=etag,
        )
        logger.info(f"Incremental state for {self.key} updated.")

    def read(self) -> tuple[dict, str]:
        """Read incremental state file from S3 and return it along with its etag.

        Returns:
            tuple[dict, str]: Tuple consisting of dictionary representing table's
                incremental state and its etag.
        """
        logger.info("Reading incremental state file...")
        resp = self.client.get_object(Bucket=self.bucket, Key=self.key)
        body = resp["Body"].read()
        data = json.loads(body.decode("utf-8"))
        etag = resp["ETag"].strip('"')
        logger.info("Incremental state read.")
        return data, etag


def build_incremental_state(
    cursor_column_name: str,
    primary_key_column_name: str,
    cursor_column_current_value: str,
    cursor_column_minimal_value: str,
) -> dict:
    """Build dictionary representing table's incremental state.

    Args:
        cursor_column_name(str): Name of a column used as a cursor.
        primary_key_column_name(str): Name of a column used as a primary key.
        cursor_column_current_value(str): String representing timestamp with largest
            value in the cursor column.
        cursor_column_minimal_value(str): String representing timestamp with smallest
            value in the cursor column.

    Returns:
        tuple[dict, str]: Tuple consisting of dictionary representing table's
            incremental state and its etag.
    """
    return {
        "cursor_column": cursor_column_name,
        "cursor_column_current_value": cursor_column_current_value,
        "cursor_column_minimal_value": cursor_column_minimal_value,
        "primary_key_column": primary_key_column_name,
    }
