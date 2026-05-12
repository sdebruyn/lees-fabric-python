"""
Helpers om data te lezen uit een Microsoft Fabric Lakehouse via OneLake.

Achtergrond
-----------
Microsoft Fabric slaat lakehouse-tabellen op als Delta Lake bestanden in OneLake
(de uniforme opslaglaag van Fabric). OneLake biedt daarnaast een Table API aan
die compatibel is met het Iceberg REST Catalog (IRC) protocol.

Waarom Iceberg en niet Delta?
-----------------------------
De tabellen in dit lakehouse zijn beschikbaar via *Schema Shortcuts*. Shortcuts
zijn virtuele verwijzingen naar tabellen in andere
lakehouses. Het probleem: de Delta-reader (delta-rs / delta-kernel-rs) moet de
``_delta_log/`` directory kunnen listen, en dat mislukt bij shortcuts — directory
listings worden niet doorgestuurd over shortcuts, alleen individuele file reads.

Fabric lost dit op via XTable: het genereert automatisch Iceberg-metadata bovenop
de bestaande Delta-bestanden. De Iceberg REST Catalog API geeft ons de exacte paden
naar de Iceberg metadata-bestanden, en van daaruit verwijzen die naar de Parquet
data-bestanden. Omdat Iceberg altijd met exacte bestandspaden werkt (geen directory
listings nodig), werkt het feilloos over shortcuts heen.

Authenticatie
-------------
We authenticeren via Azure CLI (``az login``). Het token wordt aangevraagd met de
scope ``https://storage.azure.com/.default`` — dezelfde scope die OneLake ook
gebruikt voor zijn DFS/bestandstoegang.

Dit token wordt op twee plekken gebruikt:
- Bij de Iceberg REST Catalog API (om schema's en tabellen op te vragen)
- Bij het lezen van de Parquet-bestanden op OneLake (ADLS-compatibele opslag)

Catalog-configuratie
--------------------
De PyIceberg REST catalog wordt als volgt geconfigureerd:
- ``uri``: het Iceberg API-endpoint van OneLake
- ``warehouse``: de combinatie workspace-ID/lakehouse-ID die bepaalt welk
  lakehouse je aanspreekt
- ``adls.*``: Azure storage-instellingen zodat PyIceberg de Parquet-bestanden
  kan lezen van ``onelake.blob.fabric.microsoft.com``

Voor DuckDB gebruiken we twee secrets:
- Een ICEBERG-secret met het bearer token (voor de catalog-API)
- Een AZURE-secret met hetzelfde token (voor het lezen van Parquet-bestanden)
Daarna ATTACH-en we het lakehouse als Iceberg-catalog, waarna je gewoon SQL
kunt schrijven: ``SELECT * FROM onelake.<schema>.<tabel>``.
"""

import os

from azure.identity import AzureCliCredential
from pyiceberg.catalog import load_catalog
import duckdb

WORKSPACE_ID = os.environ["FABRIC_WORKSPACE_ID"]
LAKEHOUSE_ID = os.environ["FABRIC_LAKEHOUSE_ID"]
ICEBERG_API_URL = "https://onelake.table.fabric.microsoft.com/iceberg"
CATALOG_SCOPE = f"{WORKSPACE_ID}/{LAKEHOUSE_ID}"
STORAGE_SCOPE = "https://storage.azure.com/.default"


def get_credential() -> AzureCliCredential:
    """Maak een credential aan op basis van de actieve Azure CLI-sessie (``az login``)."""
    return AzureCliCredential()


def get_token(credential: AzureCliCredential | None = None) -> str:
    """Vraag een OAuth2 bearer token aan voor de Azure Storage scope.

    Dit token is geldig voor zowel de Iceberg REST Catalog API als voor het
    direct lezen van bestanden op OneLake (ADLS Gen2-compatibel).
    """
    if credential is None:
        credential = get_credential()
    return credential.get_token(STORAGE_SCOPE).token


def get_catalog(
    credential: AzureCliCredential | None = None,
    token: str | None = None,
):
    """Stel een PyIceberg REST-catalog in die verbindt met het OneLake lakehouse.

    PyIceberg praat via het Iceberg REST Catalog (IRC) protocol met de OneLake
    Table API. Dat geeft ons:
    - ``list_namespaces()`` — alle schema's
    - ``list_tables(schema)`` — alle tabellen binnen een schema
    - ``load_table((schema, tabel))`` — metadata + scan/lees mogelijkheid

    De ``adls.*``-parameters configureren de opslagtoegang: PyIceberg gebruikt
    ``adlfs`` (Azure Data Lake Storage fsspec-implementatie) om de Parquet-bestanden
    te lezen waarnaar de Iceberg-metadata verwijst.
    """
    if credential is None:
        credential = get_credential()
    if token is None:
        token = get_token(credential)
    return load_catalog(
        "onelake",
        **{
            "uri": ICEBERG_API_URL,
            "token": token,
            "warehouse": CATALOG_SCOPE,
            "adls.account-name": "onelake",
            "adls.account-host": "onelake.blob.fabric.microsoft.com",
            "adls.credential": credential,
        },
    )


def get_duckdb_connection(token: str | None = None) -> duckdb.DuckDBPyConnection:
    """Maak een DuckDB-verbinding met het OneLake lakehouse als Iceberg-catalog.

    DuckDB heeft drie extensies nodig:
    - ``iceberg``: voor het IRC-protocol en het lezen van Iceberg-metadata
    - ``azure``: voor authenticatie bij Azure/OneLake-opslag
    - ``httpfs``: onderliggend HTTP-transport voor remote bestanden

    Er worden twee secrets aangemaakt:
    1. ``onelake_catalog`` (TYPE ICEBERG) — het bearer token waarmee DuckDB
       de Iceberg REST Catalog API kan aanspreken
    2. ``onelake_storage`` (TYPE AZURE) — hetzelfde token waarmee DuckDB
       de Parquet-bestanden op OneLake kan lezen (account ``onelake``)

    Na de ATTACH kun je direct SQL queries schrijven tegen de tabellen,
    bijvoorbeeld: ``SELECT * FROM onelake.<schema>.<tabel> LIMIT 10``
    """
    if token is None:
        token = get_token()

    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("INSTALL azure; LOAD azure;")
    con.execute("INSTALL httpfs; LOAD httpfs;")

    con.execute(
        "CREATE OR REPLACE SECRET onelake_catalog (TYPE ICEBERG, TOKEN ?);",
        [token],
    )
    con.execute(
        "CREATE OR REPLACE SECRET onelake_storage "
        "(TYPE AZURE, PROVIDER ACCESS_TOKEN, ACCESS_TOKEN ?, ACCOUNT_NAME 'onelake');",
        [token],
    )
    con.execute(
        f"ATTACH '{CATALOG_SCOPE}' AS onelake "
        f"(TYPE ICEBERG, SECRET onelake_catalog, ENDPOINT '{ICEBERG_API_URL}');"
    )
    return con
