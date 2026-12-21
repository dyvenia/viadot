"""Tests for the Cornerstone source connector."""

import json
import logging
from unittest.mock import MagicMock

from cryptography.fernet import Fernet
import pytest
import requests

from viadot.sources.cornerstone import Cornerstone


BASE_URL = "https://stage.csod.com"


def _credentials():
    return {
        "base_url": BASE_URL,
        "client_id": "client-id",
        "client_secret": "client-secret",  # pragma: allowlist secret
    }


def _response(body=None, status_code=200, headers=None):
    response = MagicMock()
    response.status_code = status_code
    response.headers = headers or {}
    response.json.return_value = body or {}
    response.raise_for_status.side_effect = (
        requests.HTTPError(f"HTTP {status_code}") if status_code >= 400 else None
    )
    return response


def _source(resource="users_core", **kwargs):
    session = MagicMock()
    session.post.return_value = _response(
        {"access_token": "test-token", "expires_in": 3600}
    )
    source = Cornerstone(
        resource=resource,
        credentials=_credentials(),
        session=session,
        **kwargs,
    )
    source._wait_for_throttle = MagicMock()
    return source


def test_credentials_are_loaded_from_prefect_secret(monkeypatch):
    block_name = "cornerstone-api-credentials"
    secret_credentials = {
        "base_url": BASE_URL,
        "client_id": "client-id",
        "client_secret": "client-secret",  # pragma: allowlist secret
    }
    get_credentials = MagicMock(return_value=secret_credentials)
    monkeypatch.setattr("viadot.sources.cornerstone.get_credentials", get_credentials)

    source = Cornerstone(
        resource="users_core",
        credentials_secret=block_name,
    )

    get_credentials.assert_called_once_with(block_name)
    assert source.credentials["base_url"] == BASE_URL
    assert source.credentials["client_id"] == "client-id"


def test_credentials_secret_must_contain_a_json_object(monkeypatch):
    monkeypatch.setattr(
        "viadot.sources.cornerstone.get_credentials",
        MagicMock(return_value="not-a-json-object"),
    )

    block_name = "cornerstone-api"
    with pytest.raises(TypeError, match="must be a JSON object"):
        Cornerstone(resource="users_core", credentials_secret=block_name)


def test_token_request_uses_cornerstone_json_fields():
    source = _source()

    assert source.headers == {
        "Authorization": "Bearer test-token",
        "Accept": "application/json",
    }
    source._session.post.assert_called_once_with(
        f"{BASE_URL}/services/api/oauth2/token",
        json={
            "clientId": "client-id",
            "clientSecret": "client-secret",  # pragma: allowlist secret
            "grantType": "client_credentials",
            "scope": "all",
        },
        headers={"Content-Type": "application/json"},
        timeout=60,
    )


def test_api_parameter_uses_api_keyed_path_and_throttle_maps():
    source = _source(api="deapi")

    assert source.api == "deapi"
    assert source._url() == (
        f"{BASE_URL}/services/api/x/dataexporter/api/objects/users_core"
    )
    assert source.REQUESTS_PER_MINUTE[source.api] == 120


def test_throttle_respects_configured_requests_per_minute(monkeypatch):
    """Honor the configured interval and sleep only for its remaining time."""
    # Four requests per minute means request starts must be at least 15 seconds apart.
    monkeypatch.setattr(Cornerstone, "REQUESTS_PER_MINUTE", {"deapi": 4})
    session = MagicMock()
    session.post.return_value = _response(
        {"access_token": "test-token", "expires_in": 3600}
    )
    source = Cornerstone(
        resource="users_core",
        credentials=_credentials(),
        session=session,
    )
    clock = [10.0]
    sleep_durations = []

    def fake_sleep(duration):
        # Advance simulated time.
        sleep_durations.append(duration)
        clock[0] += duration

    monkeypatch.setattr("viadot.sources.cornerstone.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("viadot.sources.cornerstone.time.sleep", fake_sleep)

    source._wait_for_throttle()
    first_request_at = source._last_request_at
    assert first_request_at is not None

    # Exactly one interval later, the next request should not need to wait.
    clock[0] += 15.0
    source._wait_for_throttle()
    second_request_at = source._last_request_at
    assert second_request_at is not None
    assert sleep_durations == []

    # After another second, throttle for the remaining 14 seconds.
    clock[0] += 1.0
    source._wait_for_throttle()

    assert sleep_durations == [14.0]
    assert second_request_at - first_request_at == 15.0
    assert source._last_request_at is not None
    assert source._last_request_at - second_request_at == 15.0


def test_access_token_is_reused_until_shortly_before_expiry(monkeypatch):
    source = _source()
    source._session.post.side_effect = [
        _response({"access_token": "token-1", "expires_in": 100}),
        _response({"access_token": "token-2", "expires_in": 100}),
    ]
    now = [0.0]
    monkeypatch.setattr("viadot.sources.cornerstone.time.monotonic", lambda: now[0])

    assert source._get_access_token() == "token-1"
    assert source._get_access_token() == "token-1"
    assert source._session.post.call_count == 1

    now[0] = 91.0
    assert source._get_access_token() == "token-2"
    assert source._session.post.call_count == 2


@pytest.mark.parametrize(
    "resource",
    [
        "users_core",
        "users_cf_core",
        "address_core",
        "user_ou_pivoted_core",
        "user_ou_core",
        "ou_core",
        "user_cf_enum_local2_core",
        "posmgmt_position",
        "posmgmt_position_user_assignment",
        "posmgmt_position_relation",
        "posmgmt_position_unit_assignment",
        "posmgmt_position_status",
        "posmgmt_position_cf",
        "$metadata",
    ],
)
def test_default_scope_is_all(resource):
    source = _source(resource=resource)

    assert source._credentials.scope == "all"


@pytest.mark.parametrize(
    "resource",
    [
        "users_core",
        "users_cf_core",
        "address_core",
        "user_ou_pivoted_core",
        "user_ou_core",
        "ou_core",
        "user_cf_enum_local2_core",
        "posmgmt_position",
        "posmgmt_position_user_assignment",
        "posmgmt_position_relation",
        "posmgmt_position_unit_assignment",
        "posmgmt_position_status",
        "posmgmt_position_cf",
    ],
)
def test_required_mapping_resources_use_generic_odata_endpoint(resource):
    source = _source(resource=resource)
    source._session.get.return_value = _response({"value": [{"id": 1}]})

    assert source._query_records() == [{"id": 1}]
    source._session.get.assert_called_once()
    assert source._session.get.call_args.args[0] == (
        f"{BASE_URL}/services/api/x/dataexporter/api/objects/{resource}"
    )


def test_odata_pages_are_fetched_lazily_and_follow_next_link():
    source = _source(resource="users_core", query_params={"$top": 5})
    next_link = f"{BASE_URL}/opaque?skiptoken=keep%2Bunchanged"
    source._session.get.side_effect = [
        _response(
            {"value": [{"id": 1}, {"id": 2}, {"id": 3}], "@odata.nextLink": next_link}
        ),
        _response({"value": [{"id": 4}]}),
    ]

    record_batches = source._iter_odata_records(batch_size=2)
    source._session.get.assert_not_called()

    assert [list(batch) for batch in record_batches] == [
        [{"id": 1}, {"id": 2}, {"id": 3}],
        [{"id": 4}],
    ]
    first_call, second_call = source._session.get.call_args_list
    assert first_call.args[0] == (
        f"{BASE_URL}/services/api/x/dataexporter/api/objects/users_core"
    )
    assert first_call.kwargs["params"] == {"$top": 5}
    assert first_call.kwargs["headers"]["Prefer"] == "odata.maxpagesize=2"
    assert second_call.args[0] == next_link
    assert second_call.kwargs["params"] is None


def test_deapi_uses_objects_endpoint_and_caps_page_preference():
    source = _source(resource="users_core")
    source._session.get.return_value = _response({"value": []})

    list(source._to_records(batch_size=25_000))

    assert source._session.get.call_args.args[0] == (
        f"{BASE_URL}/services/api/x/dataexporter/api/objects/users_core"
    )
    assert source._session.get.call_args.kwargs["headers"]["Prefer"] == (
        "odata.maxpagesize=10000"
    )


def test_metadata_resource_requests_and_returns_odata_xml():
    source = _source(resource="$metadata")
    response = _response()
    response.text = '<edmx:Edmx Version="4.0" />'
    source._session.get.return_value = response

    assert source.get_metadata() == '<edmx:Edmx Version="4.0" />'
    source._session.post.assert_called_once()
    assert source._session.post.call_args.kwargs["json"]["scope"] == "all"
    assert source._session.get.call_args.args[0] == (
        f"{BASE_URL}/services/api/x/dataexporter/api/objects/$metadata"
    )
    assert source._session.get.call_args.kwargs["headers"]["Accept"] == (
        "application/xml"
    )


def test_metadata_resource_rejects_record_iteration():
    source = _source(resource="$metadata")

    with pytest.raises(ValueError, match="Use get_metadata"):
        list(source._to_records())


def test_source_implements_main_dataframe_and_query_contract():
    dataframe_source = _source(resource="users_core")
    dataframe_source._session.get.return_value = _response(
        {"value": [{"id": 1, "name": "Ada"}]}
    )

    assert dataframe_source.to_df().to_dict("records") == [{"id": 1, "name": "Ada"}]

    query_source = _source(resource="users_core")
    query_source._session.get.return_value = _response(
        {"value": [{"id": 1, "name": "Ada"}]}
    )

    assert query_source.query() == [(1, "Ada")]


def test_encryption_is_applied_after_all_odata_pages_and_only_to_selected_columns():
    key = Fernet.generate_key()
    source = _source(
        resource="users_core",
        columns_to_encrypt=["name"],
        encryption_key=key.decode("ascii"),
    )
    next_link = f"{BASE_URL}/opaque?skiptoken=second-page"
    source._session.get.side_effect = [
        _response(
            {
                "value": [{"id": 12, "name": "Ada", "active": True}],
                "@odata.nextLink": next_link,
            }
        ),
        _response({"value": [{"id": 13, "name": "Lin", "active": False}]}),
    ]

    encrypted_df = source.to_df()
    fernet = Fernet(key)

    assert source._session.get.call_count == 2
    assert encrypted_df["id"].tolist() == [12, 13]
    assert encrypted_df["active"].tolist() == [True, False]
    assert all(isinstance(value, str) for value in encrypted_df["name"])
    assert [
        json.loads(fernet.decrypt(value.encode("ascii")))
        for value in encrypted_df["name"]
    ] == ["Ada", "Lin"]


def test_encryption_preserves_nulls_and_json_scalar_types():
    key = Fernet.generate_key()
    source = _source(
        columns_to_encrypt=["Id", "is_current_assignment", "middle_name"],
        encryption_key=key.decode("ascii"),
    )
    source._session.get.return_value = _response(
        {
            "value": [
                {
                    "Id": 123456789012345,
                    "is_current_assignment": True,
                    "middle_name": None,
                }
            ]
        }
    )

    encrypted_df = source.to_df()
    fernet = Fernet(key)

    assert (
        json.loads(fernet.decrypt(encrypted_df.at[0, "Id"].encode())) == 123456789012345
    )
    assert (
        json.loads(fernet.decrypt(encrypted_df.at[0, "is_current_assignment"].encode()))
        is True
    )
    assert encrypted_df.at[0, "middle_name"] is None


def test_encryption_is_disabled_without_columns():
    source = _source()
    source._session.get.return_value = _response({"value": [{"name": "Ada"}]})

    assert source.to_df().to_dict("records") == [{"name": "Ada"}]


def test_encryption_rejects_missing_columns_before_returning_dataframe():
    source = _source(
        columns_to_encrypt=["missing"],
        encryption_key=Fernet.generate_key().decode("ascii"),
    )
    source._session.get.return_value = _response({"value": [{"name": "Ada"}]})

    with pytest.raises(ValueError, match="columns are missing"):
        source.to_df()


def test_encryption_fails_closed_for_non_json_scalar_values():
    source = _source(
        columns_to_encrypt=["name"],
        encryption_key=Fernet.generate_key().decode("ascii"),
    )
    source._session.get.return_value = _response({"value": [{"name": {"private": 1}}]})

    with pytest.raises(TypeError, match="Could not encrypt a value") as error:
        source.to_df()

    assert "private" not in str(error.value)


def test_encryption_requires_a_valid_key_before_fetching():
    with pytest.raises(ValueError, match="encryption_key is not a valid Fernet key"):
        _source(columns_to_encrypt=["name"], encryption_key="not-a-fernet-key")


@pytest.mark.parametrize("columns", [[""], ["name", "name"], "name"])
def test_encryption_rejects_invalid_column_configuration(columns):
    with pytest.raises(ValueError, match="columns_to_encrypt"):
        _source(
            columns_to_encrypt=columns, encryption_key="unused-until-columns-validate"
        )


def test_encryption_requires_key_when_columns_are_configured():
    with pytest.raises(ValueError, match="encryption_key is required"):
        _source(columns_to_encrypt=["name"])


def test_429_retries_honoring_retry_after(monkeypatch):
    source = _source()
    source._session.get.side_effect = [
        _response(status_code=429, headers={"Retry-After": "0"}),
        _response({"value": [{"id": 1}]}),
    ]
    sleep = MagicMock()
    monkeypatch.setattr("viadot.sources.cornerstone.time.sleep", sleep)

    assert source._request_json("https://stage.csod.com/api") == {"value": [{"id": 1}]}
    assert source._session.get.call_count == 2
    sleep.assert_called_once_with(0.0)


def test_non_retryable_client_error_is_not_retried():
    source = _source()
    source._session.get.return_value = _response(status_code=400)

    with pytest.raises(requests.HTTPError, match="HTTP 400"):
        source._request_json("https://stage.csod.com/api")

    source._session.get.assert_called_once()


def test_http_failure_logs_endpoint_and_safe_error_without_query_or_secret(caplog):
    source = _source(resource="users_core")
    response = _response(
        {
            "error": {
                "code": "invalid_request",
                "message": "Rejected request containing client-secret",
            }
        },
        status_code=400,
    )
    response.request = MagicMock(
        method="GET",
        url=f"{BASE_URL}/services/api/x/dataexporter/api/objects/users_core?filter=private",
    )
    response.url = response.request.url
    source._session.get.return_value = response

    with (
        caplog.at_level(logging.DEBUG, logger="viadot.sources.base"),
        pytest.raises(requests.HTTPError),
    ):
        source._request_json(
            response.request.url,
            params={"$filter": "private"},
        )

    assert "endpoint=/services/api/x/dataexporter/api/objects/users_core" in caplog.text
    assert "status=400" in caplog.text
    assert "error_code='invalid_request'" in caplog.text
    assert "Rejected request containing [redacted]" in caplog.text
    assert "private" not in caplog.text
    assert "client-secret" not in caplog.text
