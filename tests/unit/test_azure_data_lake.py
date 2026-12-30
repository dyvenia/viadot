import pytest

from viadot.utils import skip_test_on_missing_extra


try:
    from viadot.sources import AzureDataLake
except ImportError:
    skip_test_on_missing_extra(source_name="AzureDataLake", extra="azure")


@pytest.mark.parametrize(
    ("default_path", "path", "expected_path"),
    [
        (None, None, "/"),
        ("container/data", None, "container/data"),
        ("container/data", "container/other", "container/other"),
    ],
)
def test_ls_path_precedence(mocker, default_path, path, expected_path):
    fs = mocker.patch("viadot.sources.azure_data_lake.AzureBlobFileSystem").return_value
    fs.ls.return_value = ["example"]
    credentials = dict.fromkeys(
        ("account_name", "azure_tenant_id", "azure_client_id", "azure_client_secret"),
        "test",
    )
    lake = AzureDataLake(path=default_path, credentials=credentials)

    result = lake.ls() if path is None else lake.ls(path)

    fs.ls.assert_called_once_with(expected_path)
    assert result == ["example"]
