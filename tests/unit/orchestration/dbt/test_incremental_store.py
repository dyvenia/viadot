from io import BytesIO
import json
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError
import pytest

from viadot.orchestration.dbt.incremental_store import S3IncrementalStore


_PATH = "s3://my-bucket/incremental/test.json"
_CREDS = {
    "aws_access_key_id": "k",
    "aws_secret_access_key": "s",
}  # pragma: allowlist secret


@pytest.fixture
def incremental_state():
    return {
        "cursor_column": "timestamp",
        "cursor_column_current_value": "2026-12-12T12:12:12.123+0000",
        "cursor_column_minimal_value": "2026-01-01T00:01:01.123+0000",
        "primary_key_column": "id",
    }


@pytest.fixture
def new_incremental_state():
    return {
        "cursor_column": "timestamp",
        "cursor_column_current_value": "2026-12-13T21:21:21.212+0000",
        "cursor_column_minimal_value": "2026-01-01T00:01:01.123+0000",
        "primary_key_column": "id",
    }


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, "op")


def _make_store(data: dict | None = None, etag: str = "etag1") -> S3IncrementalStore:
    """Return an S3IncrementalStore with a mocked boto3 client."""
    body = json.dumps(data or {}).encode()
    mock_client = MagicMock()
    mock_client.get_object.side_effect = lambda **kwargs: {
        "Body": BytesIO(body),
        "ETag": f'"{etag}"',
    }

    with patch.object(S3IncrementalStore, "_create_client", return_value=mock_client):
        return S3IncrementalStore(
            store_type="s3",
            incremental_path=_PATH,
            credentials=_CREDS,
        )


class TestParseS3Path:
    def test_returns_bucket_and_key(self):
        bucket, key = S3IncrementalStore._parse_path("s3://my-bucket/path/to/file.json")
        assert bucket == "my-bucket"
        assert key == "path/to/file.json"

    def test_strips_leading_slash_from_key(self):
        _, key = S3IncrementalStore._parse_path("s3://bucket/file.json")
        assert not key.startswith("/")

    def test_rejects_non_s3_scheme(self):
        with pytest.raises(ValueError, match="Invalid S3 URI"):
            S3IncrementalStore._parse_path("https://bucket/file.json")


class TestS3StateStoreRead:
    def test_returns_data_and_etag(self, incremental_state):
        store = _make_store(data=incremental_state, etag="abc123")
        result_data, result_etag = store.read()
        assert result_data == incremental_state
        assert result_etag == "abc123"

    def test_calls_get_object_with_correct_bucket_and_key(self):
        store = _make_store()
        store.read()
        store.client.get_object.assert_called_once_with(
            Bucket="my-bucket", Key="incremental/test.json"
        )


class TestS3IncrementalStoreUpdate:
    def test_updates_existing_node(self, incremental_state, new_incremental_state):
        store = _make_store(data=incremental_state)
        store.update(table_incremental_state=new_incremental_state)
        _args, kwargs = store.client.put_object.call_args
        written = json.loads(kwargs["Body"].decode())
        assert written["cursor_column_current_value"] == "2026-12-13T21:21:21.212+0000"

    def test_retries_on_precondition_failed(self, incremental_state):
        store = _make_store(incremental_state)
        store.client.put_object.side_effect = [
            _client_error("PreconditionFailed"),
            MagicMock(),  # succeeds on second attempt
        ]
        with patch("time.sleep"):
            store.update(table_incremental_state=incremental_state)
        assert store.client.put_object.call_count == 2

    def test_raises_file_not_found_on_no_such_key(self, new_incremental_state):
        store = _make_store()
        store.client.get_object.side_effect = _client_error("NoSuchKey")
        with pytest.raises(FileNotFoundError):
            store.update(table_incremental_state=new_incremental_state)

    def test_raises_runtime_error_when_retries_exhausted(self, incremental_state):
        store = _make_store(incremental_state)
        store.client.put_object.side_effect = _client_error("PreconditionFailed")
        with patch("time.sleep"), pytest.raises(RuntimeError, match="Max retries"):
            store.update(table_incremental_state=incremental_state)

    def test_rereads_with_updated_etag_on_retry(self, incremental_state):
        """On retry, _read is called again and the new ETag is used.

        This is the core optimistic-locking guarantee: a concurrent writer changed the
        file between our read and write, so we must re-read to pick up both the latest
        data and the latest ETag before retrying the write.
        """
        body = json.dumps(incremental_state).encode()
        store = _make_store(data=incremental_state, etag="etag1")

        store.client.get_object.side_effect = [
            {"Body": BytesIO(body), "ETag": '"etag1"'},  # initial read
            {"Body": BytesIO(body), "ETag": '"etag2"'},  # re-read after conflict
        ]
        store.client.put_object.side_effect = [
            _client_error("PreconditionFailed"),  # concurrent writer changed the file
            MagicMock(),  # succeeds with fresh etag2
        ]

        with patch("time.sleep"):
            store.update(
                table_incremental_state=incremental_state,
            )

        assert store.client.get_object.call_count == 2
        first_if_match = store.client.put_object.call_args_list[0].kwargs["IfMatch"]
        second_if_match = store.client.put_object.call_args_list[1].kwargs["IfMatch"]
        assert first_if_match == "etag1"
        assert second_if_match == "etag2"

    def test_reraises_unknown_client_error(self, incremental_state):
        store = _make_store(data=incremental_state)
        store.client.put_object.side_effect = _client_error("AccessDenied")
        with pytest.raises(ClientError):
            store.update(table_incremental_state=incremental_state)


class TestS3StateStoreCreate:
    def test_creates_state_file(self, incremental_state):
        store = _make_store()
        store.create(table_incremental_state=incremental_state)
        store.client.put_object.assert_called_once()
        _args, kwargs = store.client.put_object.call_args
        written = json.loads(kwargs["Body"].decode())
        assert written == {
            "cursor_column": "timestamp",
            "cursor_column_current_value": "2026-12-12T12:12:12.123+0000",
            "cursor_column_minimal_value": "2026-01-01T00:01:01.123+0000",
            "primary_key_column": "id",
        }
        assert kwargs["IfNoneMatch"] == "*"

    def test_retries_on_conditional_request_conflict(self, incremental_state):
        store = _make_store()
        store.client.put_object.side_effect = [
            _client_error("ConditionalRequestConflict"),
            MagicMock(),
        ]
        with patch("time.sleep"):
            store.create(table_incremental_state=incremental_state)
        assert store.client.put_object.call_count == 2

    def test_raises_runtime_error_when_retries_exhausted(self, incremental_state):
        store = _make_store()
        store.client.put_object.side_effect = _client_error(
            "ConditionalRequestConflict"
        )
        with patch("time.sleep"), pytest.raises(RuntimeError, match="Max retries"):
            store.create(table_incremental_state=incremental_state)

    def test_reraises_precondition_failed_as_file_exists(self, incremental_state):
        store = _make_store()
        store.client.put_object.side_effect = _client_error("PreconditionFailed")
        with pytest.raises(FileExistsError):
            store.create(table_incremental_state=incremental_state)

    def test_reraises_unknown_client_error(self, incremental_state):
        store = _make_store()
        store.client.put_object.side_effect = _client_error("AccessDenied")
        with pytest.raises(ClientError):
            store.create(table_incremental_state=incremental_state)


class TestS3StateStoreWrite:
    def test_calls_update_when_file_exists(
        self, incremental_state, new_incremental_state
    ):
        store = _make_store(data=incremental_state)
        with patch.object(store, "update") as mock_update:
            store.write(table_incremental_state=new_incremental_state)
        mock_update.assert_called_once_with(
            table_incremental_state=new_incremental_state
        )

    def test_falls_back_to_create_when_file_missing(self, incremental_state):
        store = _make_store()
        with (
            patch.object(store, "update", side_effect=FileNotFoundError),
            patch.object(store, "create") as mock_create,
        ):
            store.write(table_incremental_state=incremental_state)
        mock_create.assert_called_once_with(table_incremental_state=incremental_state)

    def test_retries_update_when_create_hits_race(self, incremental_state):
        store = _make_store()
        with (
            patch.object(
                store, "update", side_effect=[FileNotFoundError, None]
            ) as mock_update,
            patch.object(store, "create", side_effect=FileExistsError) as mock_create,
        ):
            store.write(table_incremental_state=incremental_state)
        assert mock_update.call_count == 2
        mock_create.assert_called_once_with(table_incremental_state=incremental_state)
