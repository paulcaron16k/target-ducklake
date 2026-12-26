"""The DuckLake catalog spec version the target loads into (DUCKLKD-184).

DuckDB 2.0's ducklake extension writes catalog spec 1.1 and still reads and
writes 1.0. It creates a new catalog as 1.1, which DuckDB 1.5 can't attach,
and leaves an existing 1.0 catalog at 1.0 unless it is attached with
``AUTOMATIC_MIGRATION``. The target never migrates a catalog: every load
method works on a 1.0 catalog and leaves it at 1.0, so readers still on
DuckDB 1.5 keep reading it.
"""

from __future__ import annotations

import io
import json
from typing import TYPE_CHECKING, Any

import duckdb
import pytest

from target_ducklake.target import Targetducklake

if TYPE_CHECKING:
    from tests.catalogs import Lake

SCHEMA = {
    "type": "SCHEMA",
    "stream": "orders",
    "schema": {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "v": {"type": ["null", "string"]},
        },
    },
    "key_properties": ["id"],
}


def _records(rows: list[tuple[int, str]]) -> list[dict]:
    return [
        {"type": "RECORD", "stream": "orders", "record": {"id": i, "v": v}}
        for i, v in rows
    ]


def _run(lake: Lake, rows: list[tuple[int, str]], **config: Any) -> None:
    """Load ``rows`` in one run, with the lake's config and ``config``."""
    messages = [SCHEMA, *_records(rows)]
    target = Targetducklake(config={**lake.config(), **config})
    try:
        target.listen(
            file_input=io.StringIO("".join(json.dumps(m) + "\n" for m in messages))
        )
    finally:
        target.target_connector.close()


def _create_catalog(lake: Lake, version: str) -> None:
    """Create the lake's catalog at spec ``version``, as an older DuckDB would."""
    con = duckdb.connect()
    con.execute(lake.attach_sql()[: -len(")")] + f", DUCKLAKE_VERSION '{version}')")
    con.close()


def _version(lake: Lake) -> str:
    """The catalog's spec version, from its metadata."""
    table = (
        f"__ducklake_metadata_lake.{lake.meta_schema}.ducklake_metadata"
        if lake.kind == "postgres"
        else "__ducklake_metadata_lake.ducklake_metadata"
    )
    rows = lake.query(f"SELECT value FROM {table} WHERE key = 'version'")  # noqa: S608
    return rows[0][0]


def _rows(lake: Lake) -> list[tuple]:
    return lake.query("SELECT id, v FROM lake.s.orders ORDER BY ALL")


@pytest.mark.parametrize("load_method", ["append", "merge", "overwrite"])
def test_a_1_0_catalog_loads_and_stays_1_0(lake: Lake, load_method: str) -> None:
    """Each load method writes to a 1.0 catalog without migrating it."""
    _create_catalog(lake, "1.0")

    _run(lake, [(1, "a"), (2, "b")], load_method=load_method)
    _run(lake, [(2, "c"), (3, "d")], load_method=load_method)

    expected = {
        "append": [(1, "a"), (2, "b"), (2, "c"), (3, "d")],
        "merge": [(1, "a"), (2, "c"), (3, "d")],
        "overwrite": [(2, "c"), (3, "d")],
    }[load_method]
    assert _rows(lake) == expected
    assert _version(lake) == "1.0"


def test_a_new_catalog_is_created_at_1_1(lake: Lake) -> None:
    """Without a catalog, the target's first load creates one at spec 1.1.

    DuckDB 1.5 can't attach it: every reader of a new lake needs DuckDB 2.0.
    """
    _run(lake, [(1, "a")])

    assert _rows(lake) == [(1, "a")]
    assert _version(lake) == "1.1"
