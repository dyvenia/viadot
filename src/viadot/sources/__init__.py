"""Source imports."""

from importlib.util import find_spec

from ._duckdb import DuckDB
from ._trino import Trino
from .azure_sql import AzureSQL
from .bigquery import BigQuery
from .business_core import BusinessCore
from .cloud_for_customers import CloudForCustomers
from .cornerstone import Cornerstone
from .customer_gauge import CustomerGauge
from .ecb import ECBExchangeRates
from .entraid import EntraID
from .epicor import Epicor
from .eurostat import Eurostat
from .exchange_rates import ExchangeRates
from .genesys import Genesys
from .hubspot import Hubspot
from .matomo import Matomo
from .mediatool import Mediatool
from .mindful import Mindful
from .mysql import MySQL
from .onestream import OneStream
from .outlook import Outlook
from .postgres import PostgreSQL
from .power_bi import (
    PowerBIActivityEvents,
    PowerBiAuth,
    PowerBiDefaultReportParser,
    PowerBiWorkspaceInfo,
)
from .salesforce import Salesforce
from .sftp import Sftp
from .sharepoint import Sharepoint, SharepointList
from .smb import SMB
from .smb_client import SMBClient
from .sql_server import SQLServer
from .sqlite import SQLite
from .supermetrics import Supermetrics
from .tm1 import TM1
from .uk_carbon_intensity import UKCarbonIntensity
from .vid_club import VidClub


__all__ = [
    "SAPOBDC",
    "SMB",
    "TM1",
    "AzureSQL",
    "BigQuery",
    "BusinessCore",
    "CloudForCustomers",
    "Cornerstone",
    "CustomerGauge",
    "DuckDB",
    "ECBExchangeRates",
    "EntraID",
    "Epicor",
    "Eurostat",
    "ExchangeRates",
    "Genesys",
    "Hubspot",
    "Matomo",
    "Mediatool",
    "Mindful",
    "MySQL",
    "OneStream",
    "Outlook",
    "PostgreSQL",
    "PowerBIActivityEvents",
    "PowerBiAuth",
    "PowerBiDefaultReportParser",
    "PowerBiWorkspaceInfo",
    "SMBClient",
    "SQLServer",
    "SQLite",
    "Salesforce",
    "Sftp",
    "Sharepoint",
    "SharepointList",
    "Supermetrics",
    "Trino",
    "UKCarbonIntensity",
    "VidClub",
]

if find_spec("adlfs"):
    from viadot.sources.azure_data_lake import AzureDataLake  # noqa: F401

    __all__.extend(["AzureDataLake"])

if find_spec("redshift_connector"):
    from viadot.sources.redshift_spectrum import RedshiftSpectrum  # noqa: F401

    __all__.extend(["RedshiftSpectrum"])

if find_spec("s3fs"):
    from viadot.sources._minio import MinIO  # noqa: F401
    from viadot.sources.s3 import S3  # noqa: F401

    __all__.extend(["S3", "MinIO"])

if find_spec("sap_rfc_connector"):
    from viadot.sources.sap_rfc import SAPRFC  # noqa: F401

    __all__.extend(["SAPRFC"])

if find_spec("pyrfc"):
    from viadot.sources.sap_bw import SAPBW  # noqa: F401

    __all__.extend(["SAPBW"])

if find_spec("pyspark"):
    from viadot.sources.databricks import Databricks  # noqa: F401

    __all__.append("Databricks")

if find_spec("jaydebeapi"):
    from viadot.sources.informix import Informix  # noqa: F401

    __all__.extend(["Informix"])
