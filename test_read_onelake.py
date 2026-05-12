"""
Integratietests voor het lezen van OneLake lakehouse-data.

Deze test suite valideert dat we via vier verschillende engines (DuckDB, PyArrow,
Polars, Pandas) daadwerkelijk rij-data kunnen lezen uit een Fabric lakehouse.

Vereisten
---------
- ``az login`` moet uitgevoerd zijn met een account dat leesrechten heeft op het
  lakehouse
- Internetverbinding naar ``onelake.table.fabric.microsoft.com`` en
  ``onelake.blob.fabric.microsoft.com``
- Omgevingsvariabelen ``FABRIC_WORKSPACE_ID`` en ``FABRIC_LAKEHOUSE_ID`` moeten
  gezet zijn
- ``TEST_SCHEMA`` en ``TEST_TABLE`` bepalen welke tabel getest wordt

Fixtures
--------
Alle dure operaties (token ophalen, catalog opzetten, DuckDB-extensies installeren)
zijn ``scope="session"`` — ze worden eenmalig uitgevoerd en gedeeld over alle tests.
"""

import os

import pytest
import polars as pl
from read_onelake import get_credential, get_token, get_catalog, get_duckdb_connection

TEST_SCHEMA = os.environ.get("TEST_SCHEMA", "dbo")
TEST_TABLE = os.environ.get("TEST_TABLE", "")


# ── fixtures ──


@pytest.fixture(scope="session")
def credential():
    return get_credential()


@pytest.fixture(scope="session")
def token(credential):
    return get_token(credential)


@pytest.fixture(scope="session")
def catalog(credential, token):
    return get_catalog(credential, token)


@pytest.fixture(scope="session")
def duckdb_con(token):
    con = get_duckdb_connection(token)
    yield con
    con.close()


@pytest.fixture(scope="session")
def test_table(catalog):
    if not TEST_TABLE:
        pytest.skip("TEST_TABLE not set")
    return catalog.load_table((TEST_SCHEMA, TEST_TABLE))


# ── auth ──


def test_token_is_jwt(token):
    assert len(token.split(".")) == 3


# ── discovery ──


def test_list_schemas(catalog):
    schemas = catalog.list_namespaces()
    assert len(schemas) > 0, "Expected at least one schema"


def test_list_tables(catalog):
    tables = catalog.list_tables(TEST_SCHEMA)
    assert len(tables) > 0, f"Expected tables in {TEST_SCHEMA}"


# ── DuckDB (Iceberg REST Catalog) ──


def test_duckdb_show_tables(duckdb_con):
    result = duckdb_con.execute("SHOW ALL TABLES").fetchall()
    assert len(result) > 0


@pytest.mark.skipif(not TEST_TABLE, reason="TEST_TABLE not set")
def test_duckdb_read(duckdb_con):
    row = duckdb_con.execute(
        f"SELECT * FROM onelake.{TEST_SCHEMA}.{TEST_TABLE} LIMIT 1"
    ).fetchone()
    assert row is not None, "Expected at least one row"


# ── PyArrow (via PyIceberg) ──


def test_arrow_read(test_table):
    arrow_table = test_table.scan().to_arrow()
    assert arrow_table.num_rows > 0
    assert arrow_table.num_columns > 0


# ── Polars (via PyIceberg) ──


def test_polars_read(test_table):
    arrow_table = test_table.scan().to_arrow()
    df = pl.DataFrame(arrow_table)
    assert df.height > 0
    assert df.width > 0


# ── Pandas (via PyIceberg → Arrow) ──


def test_pandas_read(test_table):
    arrow_table = test_table.scan().to_arrow()
    df = arrow_table.to_pandas()
    assert len(df) > 0
    assert len(df.columns) > 0
