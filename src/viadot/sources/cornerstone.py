"""Cornerstone API source connector."""

from collections.abc import Iterator
import json
import math
import time
from typing import Any, ClassVar, Literal, cast
from urllib.parse import quote, urlsplit

from cryptography.fernet import Fernet
import pandas as pd
from pydantic import BaseModel, field_validator
import requests

from viadot.config import get_source_credentials
from viadot.orchestration.prefect.utils import get_credentials
from viadot.sources.base import Record, Source


RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
HTTP_TOO_MANY_REQUESTS = 429
HTTP_ERROR_STATUS = 400
API_TYPE = Literal["deapi"]


class CornerstoneCredentials(BaseModel):
    """Credentials for a registered Cornerstone OAuth application."""

    base_url: str
    client_id: str
    client_secret: str
    scope: str | None = None

    @field_validator("base_url")
    @classmethod
    def normalize_base_url(cls, value: str) -> str:
        """Require a portal URL and remove trailing slashes."""
        value = value.strip().rstrip("/")
        if not value.startswith(("https://", "http://")):
            message = "base_url must include an http:// or https:// scheme"
            raise TypeError(message)
        return value


class Cornerstone(Source):
    """Connect to a Cornerstone API and retrieve a resource.

    Select the API family with ``api``. Currently, ``"deapi"`` is supported:
    pass a core-object name as ``resource`` to read its records, or use
    ``resource="$metadata"`` with :meth:`get_metadata` to retrieve its OData
    metadata XML. Object resources use the ``obj_<resource>:read`` scope;
    metadata uses ``obj_metadata:read``.

    Credentials may be passed explicitly, loaded from a viadot ``config_key``, or
    retrieved from a Prefect ``credentials_secret`` block. The OAuth client credentials
    grant is bound to its service account at application registration.
    """

    API_PATH: ClassVar[dict[API_TYPE, str]] = {
        "deapi": "/services/api/x/dataexporter/api/objects",
    }
    REQUESTS_PER_MINUTE: ClassVar[dict[API_TYPE, int]] = {"deapi": 120}

    def __init__(  # noqa: PLR0913
        self,
        resource: str,
        api: API_TYPE = "deapi",
        query_params: dict[str, Any] | None = None,
        credentials: CornerstoneCredentials | dict[str, Any] | None = None,
        credentials_secret: str | None = None,
        config_key: str | None = None,
        columns_to_encrypt: list[str] | None = None,
        encryption_key: str | None = None,
        session: requests.Session | None = None,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        *args,
        **kwargs,
    ) -> None:
        """Initialize a Cornerstone API source.

        Args:
            resource: Data Exporter core-object name, or ``"$metadata"``.
            api: API family. Currently only ``"deapi"`` is supported.
            query_params: Optional OData or endpoint query parameters.
            credentials: Explicit Cornerstone credentials.
            credentials_secret: Name of the Prefect Secret block containing the client
                ID and client secret.
            config_key: viadot configuration key used when credentials are omitted.
            columns_to_encrypt: Optional DataFrame columns to encrypt before returning.
            encryption_key: URL-safe Base64 Fernet key for configured columns.
            session: Optional requests session, useful for connection reuse/testing.
            max_retries: Maximum retries for 429 and transient 5xx responses.
            backoff_factor: Base exponential retry delay in seconds.
        """
        if not resource:
            message = "resource is required"
            raise ValueError(message)
        if api not in self.API_PATH:
            message = f"Unsupported Cornerstone API family: {api!r}"
            raise ValueError(message)
        if max_retries < 0:
            message = "max_retries cannot be negative"
            raise ValueError(message)

        self._columns_to_encrypt = self._validate_encryption_columns(columns_to_encrypt)
        self._encryption_fernet = self._validate_encryption_key(
            self._columns_to_encrypt, encryption_key
        )

        raw_credentials = self._resolve_raw_credentials(
            credentials,
            config_key,
            credentials_secret,
        )
        if not isinstance(raw_credentials, dict | CornerstoneCredentials):
            message = "Cornerstone credentials must be a JSON object"
            raise TypeError(message)

        credential_values = (
            raw_credentials.model_dump()
            if isinstance(raw_credentials, CornerstoneCredentials)
            else dict(raw_credentials)
        )
        validated_credentials = CornerstoneCredentials(**credential_values)
        if not validated_credentials.scope:
            default_scope = "all"
            validated_credentials = validated_credentials.model_copy(
                update={"scope": default_scope}
            )
        self.api: API_TYPE = api
        self.resource = resource
        self.query_params = dict(query_params or {})
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self._session = session or requests.Session()
        self._token: str | None = None
        self._token_expires_at = 0.0
        self._last_request_at: float | None = None
        self._credentials = validated_credentials
        super().__init__(
            *args, credentials=validated_credentials.model_dump(), **kwargs
        )
        self.logger.debug(
            "Initialized Cornerstone source api=%s resource=%s scope=%s endpoint=%s",
            self.api,
            self.resource,
            self._credentials.scope,
            urlsplit(self._url()).path,
        )

    @staticmethod
    def _resolve_raw_credentials(
        credentials: CornerstoneCredentials | dict[str, Any] | None,
        config_key: str | None,
        credentials_secret: str | None,
    ) -> CornerstoneCredentials | dict[str, Any] | str:
        """Resolve credentials in order: explicit, viadot config, Prefect Secret."""
        if credentials is not None:
            return credentials

        if config_key:
            configured_credentials = get_source_credentials(config_key)
            if configured_credentials is not None:
                return configured_credentials

        secret_credentials = get_credentials(credentials_secret)
        if secret_credentials is not None:
            return secret_credentials

        message = "Provide Cornerstone credentials or a credentials_secret name"
        raise ValueError(message)

    @staticmethod
    def _validate_encryption_columns(
        columns_to_encrypt: list[str] | None,
    ) -> list[str]:
        """Validate configured column names without changing their spelling."""
        if columns_to_encrypt is None or columns_to_encrypt == []:
            return []
        if not isinstance(columns_to_encrypt, list) or any(
            not isinstance(column, str) or not column.strip()
            for column in columns_to_encrypt
        ):
            message = "columns_to_encrypt must be a list of non-empty column names"
            raise ValueError(message)
        if len(set(columns_to_encrypt)) != len(columns_to_encrypt):
            message = "columns_to_encrypt cannot contain duplicate names"
            raise ValueError(message)
        return columns_to_encrypt.copy()

    @staticmethod
    def _validate_encryption_key(
        columns_to_encrypt: list[str], encryption_key: str | None
    ) -> Fernet | None:
        """Validate key material supplied by the orchestration layer."""
        if not columns_to_encrypt:
            return None
        if not isinstance(encryption_key, str) or not encryption_key.strip():
            message = "encryption_key is required when columns_to_encrypt is set"
            raise ValueError(message)

        try:
            return Fernet(encryption_key.encode("ascii"))
        except (UnicodeEncodeError, TypeError, ValueError):
            message = "encryption_key is not a valid Fernet key"
            raise ValueError(message) from None

    def _encrypt_dataframe(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        """Encrypt configured non-null scalar values in a copy of the DataFrame."""
        if not self._columns_to_encrypt or self._encryption_fernet is None:
            return dataframe

        missing_columns = [
            column
            for column in self._columns_to_encrypt
            if column not in dataframe.columns
        ]
        if missing_columns and dataframe.empty and len(dataframe.columns) == 0:
            # Preserve the source's existing empty-data policy when OData has no schema.
            return dataframe
        if missing_columns:
            message = f"Configured Cornerstone encryption columns are missing: {missing_columns}"
            raise ValueError(message)

        encrypted = dataframe.copy()
        for column in self._columns_to_encrypt:
            encrypted[column] = encrypted[column].map(
                lambda value, column_name=column: self._encrypt_scalar(
                    column_name, value
                )
            )
        return encrypted

    def _encrypt_scalar(self, column: str, value: object) -> object:
        """Fernet-encrypt a JSON-compatible scalar, preserving nulls."""
        item = getattr(value, "item", None)
        if callable(item):
            value = item()
        if (
            value is None
            or value is pd.NA
            or value is pd.NaT
            or (isinstance(value, float) and math.isnan(value))
        ):
            return value
        if not isinstance(value, (str | int | float | bool)):
            message = (
                f"Could not encrypt a value in configured Cornerstone column {column!r}"
            )
            raise TypeError(message)
        fernet = self._encryption_fernet
        if fernet is None:
            message = "Encryption key is unavailable"
            raise ValueError(message)
        try:
            serialized = json.dumps(
                value,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8")
            return fernet.encrypt(serialized).decode("ascii")
        # Fail closed for every serialization or cryptographic failure.
        except Exception:
            message = (
                f"Could not encrypt a value in configured Cornerstone column {column!r}"
            )
            raise ValueError(message) from None

    @property
    def headers(self) -> dict[str, str]:
        """Return authenticated JSON headers, refreshing the token when needed."""
        return {
            "Authorization": f"Bearer {self._get_access_token()}",
            "Accept": "application/json",
        }

    def _get_access_token(self) -> str:
        """Return a cached access token or acquire one before it expires."""
        now = time.monotonic()
        if self._token and now < self._token_expires_at:
            self.logger.debug(
                "Reusing cached Cornerstone token resource=%s", self.resource
            )
            return self._token

        token_url = f"{self._credentials.base_url}/services/api/oauth2/token"
        payload: dict[str, str] = {
            "clientId": self._credentials.client_id,
            "clientSecret": self._credentials.client_secret,
            "grantType": "client_credentials",
        }
        if self._credentials.scope:
            payload["scope"] = self._credentials.scope

        self.logger.debug(
            "Requesting Cornerstone OAuth token endpoint=%s scope=%s",
            urlsplit(token_url).path,
            self._credentials.scope,
        )
        try:
            response = self._session.post(
                token_url,
                json=payload,
                headers={"Content-Type": "application/json"},
                timeout=60,
            )
        except requests.HTTPError as exc:
            if exc.response is not None:
                self._log_http_failure("OAuth token request", exc.response)
            raise
        if response.status_code >= HTTP_ERROR_STATUS:
            self._log_http_failure("OAuth token request", response)
        response.raise_for_status()
        body = response.json()
        token = body.get("access_token")
        if not token:
            message = "Cornerstone token response did not contain access_token"
            raise ValueError(message)

        expires_in = float(body.get("expires_in", 3600))
        if expires_in <= 0:
            message = "Cornerstone token expires_in must be positive"
            raise ValueError(message)
        refresh_buffer = min(60.0, expires_in * 0.1)
        self._token = token
        self._token_expires_at = time.monotonic() + expires_in - refresh_buffer
        self.logger.info(
            "Cornerstone OAuth token acquired api=%s resource=%s expires_in_seconds=%s",
            self.api,
            self.resource,
            expires_in,
        )
        return token

    def _log_http_failure(self, operation: str, response: requests.Response) -> None:
        """Log endpoint and safe API error fields, never response records or secrets."""
        request = response.request
        request_url = request.url if request is not None else response.url
        path = urlsplit(request_url).path if isinstance(request_url, str) else "UNKNOWN"
        try:
            body = response.json()
        except ValueError:
            body = {}

        error = body.get("error", {}) if isinstance(body, dict) else {}
        if isinstance(error, dict):
            error_code = error.get("code")
            detail = (
                error.get("message")
                or error.get("description")
                or body.get("error_description")
            )
        else:
            error_code = error or None
            detail = body.get("error_description") if isinstance(body, dict) else None

        safe_detail = " ".join(str(detail).split()) if detail else ""
        for secret in (self._credentials.client_id, self._credentials.client_secret):
            if secret:
                safe_detail = safe_detail.replace(secret, "[redacted]")
        self.logger.error(
            "Cornerstone %s failed api=%s method=%s endpoint=%s status=%s "
            "error_code=%r error_message=%r",
            operation,
            self.api,
            request.method
            if request is not None and isinstance(request.method, str)
            else "UNKNOWN",
            path,
            response.status_code,
            error_code,
            safe_detail[:300] or None,
        )

    def _url(self) -> str:
        """Build the initial API URL for this source."""
        base = f"{self._credentials.base_url}{self.API_PATH[self.api]}"
        return f"{base}/{quote(self.resource, safe='$_-')}"

    def _ensure_object_resource(self) -> None:
        """Reject record operations when this source targets metadata."""
        if self.resource == "$metadata":
            message = "Use get_metadata() when resource is '$metadata'"
            raise ValueError(message)

    def _wait_for_throttle(self) -> None:
        """Pace requests from this source instance to its API's rate limit."""
        interval = 60.0 / self.REQUESTS_PER_MINUTE[self.api]
        now = time.monotonic()
        if self._last_request_at is not None:
            delay = interval - (now - self._last_request_at)
            if delay > 0:
                time.sleep(delay)
        self._last_request_at = time.monotonic()

    def _request_response(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> requests.Response:
        """GET a response with retries for throttling and transient server errors."""
        request_headers = self.headers
        if headers:
            request_headers.update(headers)
        endpoint = urlsplit(url).path
        parameter_names = sorted(params) if params else []

        for attempt in range(self.max_retries + 1):
            self._wait_for_throttle()
            started_at = time.monotonic()
            self.logger.debug(
                "Cornerstone API request api=%s method=GET endpoint=%s "
                "parameter_names=%s prefer=%s attempt=%s/%s",
                self.api,
                endpoint,
                parameter_names,
                request_headers.get("Prefer"),
                attempt + 1,
                self.max_retries + 1,
            )
            response = self._session.get(
                url,
                params=params,
                headers=request_headers,
                timeout=120,
            )
            elapsed = time.monotonic() - started_at
            self.logger.debug(
                "Cornerstone API response api=%s endpoint=%s status=%s elapsed_seconds=%.3f",
                self.api,
                endpoint,
                response.status_code,
                elapsed,
            )
            if response.status_code not in RETRYABLE_STATUS_CODES:
                if response.status_code >= HTTP_ERROR_STATUS:
                    self._log_http_failure("API request", response)
                response.raise_for_status()
                return response

            if attempt >= self.max_retries:
                self._log_http_failure("API request", response)
                response.raise_for_status()

            retry_after = response.headers.get("Retry-After")
            try:
                delay = float(retry_after) if retry_after is not None else None
            except ValueError:
                delay = None
            if delay is None:
                delay = self.backoff_factor * (2**attempt)
                if response.status_code == HTTP_TOO_MANY_REQUESTS:
                    delay = max(delay, 60.0)
            self.logger.warning(
                "Cornerstone request returned HTTP %s api=%s endpoint=%s; "
                "retrying in %.2f seconds (attempt %s/%s).",
                response.status_code,
                self.api,
                endpoint,
                delay,
                attempt + 1,
                self.max_retries,
            )
            time.sleep(max(delay, 0))

        message = "Cornerstone request retry loop ended unexpectedly"
        raise RuntimeError(message)

    def _request_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """GET and validate a JSON-object response."""
        response = self._request_response(url, params=params, headers=headers)
        body = response.json()
        if not isinstance(body, dict):
            message = "Cornerstone API response must be a JSON object"
            raise TypeError(message)
        return body

    def get_metadata(self) -> str:
        """Return the selected API's ``$metadata`` OData XML document."""
        if self.resource != "$metadata":
            message = (
                "Construct Cornerstone with resource='$metadata' to fetch metadata"
            )
            raise ValueError(message)
        return self._request_response(
            self._url(), headers={"Accept": "application/xml"}
        ).text

    @staticmethod
    def _records_from_body(body: dict[str, Any]) -> list[dict[str, Any]]:
        """Extract records from an OData response."""
        records = body.get("value")
        return records if isinstance(records, list) else []

    def _iter_odata_records(
        self, batch_size: int | None
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield OData pages, following each opaque nextLink verbatim."""
        self._ensure_object_resource()
        url = self._url()
        params = dict(self.query_params)
        headers: dict[str, str] = {}
        seen_urls: set[str] = set()
        page_number = 0
        if batch_size:
            headers["Prefer"] = f"odata.maxpagesize={batch_size}"

        while url:
            if url in seen_urls:
                message = "Cornerstone returned a cyclic @odata.nextLink"
                raise ValueError(message)
            seen_urls.add(url)
            page_number += 1
            body = self._request_json(url, params=params, headers=headers)
            records = self._records_from_body(body)
            next_url = body.get("@odata.nextLink") or body.get("@odata.nextlink")
            self.logger.info(
                "Cornerstone API page received api=%s resource=%s page=%s "
                "records=%s has_next_page=%s",
                self.api,
                self.resource,
                page_number,
                len(records),
                bool(next_url),
            )
            if records:
                yield records
            url = next_url
            params = None
            headers = {}

    def _to_records(
        self, batch_size: int | None = 1000
    ) -> Iterator[list[dict[str, Any]]]:
        """Lazily fetch and yield one OData page at a time."""
        self._ensure_object_resource()
        # Cornerstone caps OData pages at 10,000 records.
        page_size = min(batch_size, 10_000) if batch_size is not None else None
        yield from self._iter_odata_records(batch_size=page_size)

    def _query_records(self) -> list[dict[str, Any]]:
        """Materialize endpoint records for DataFrame and JSON consumers."""
        return [record for page in self._to_records() for record in page]

    def query(self) -> list[Record] | bool:
        """Return materialized rows in viadot's standard tuple-based format."""
        rows = [tuple(record.values()) for record in self._query_records()]
        return cast(list[Record], rows)

    def to_df(self, if_empty: Literal["warn", "skip", "fail"] = "warn") -> pd.DataFrame:
        """Fetch records into a DataFrame, following the base Source empty policy."""
        records = self._query_records()
        if not records:
            self._handle_if_empty(if_empty=if_empty)
        return self._encrypt_dataframe(pd.DataFrame.from_records(records))

    def to_json(self) -> dict[str, Any]:
        """Return records in an OData envelope, or XML text for metadata."""
        if self.resource == "$metadata":
            return {"metadata": self.get_metadata()}
        return {"value": self._query_records()}
