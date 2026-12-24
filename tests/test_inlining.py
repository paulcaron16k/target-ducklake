"""Data inlining (DUCKLKD-39) and its JSON-list workaround (DUCKLKD-110)."""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
from typing import TYPE_CHECKING, Any

import duckdb
import pytest

from target_ducklake.connector import DuckLakeConnector, DuckLakeConnectorError
from target_ducklake.layout import (
    Inlining,
    LayoutError,
    check_layout_config,
    resolve_inlining,
)
from target_ducklake.sinks import _holds_json_list, _unreadable_inlined
from target_ducklake.target import Targetducklake

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalogs import Lake

pytestmark = pytest.mark.ducklake_options

MYSQL_REASON = "STRUCT, list or MAP columns from a MySQL catalog, unchecked on 2.0"
# A property DuckDB types JSON[]: an array of objects without properties.
JSON_LIST = {"type": "array", "items": {"type": "object"}}
LIST_FILES = "SELECT data_file FROM ducklake_list_files('lake', 't', schema => 's')"


def _run(
    lake: Lake,
    records: int,
    props: dict | None = None,
    state: dict | None = None,
    **config: object,
) -> None:
    """Load ``records`` records into s.t, keyed by id."""
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "v": {"type": "string"},
            **(props or {}),
        },
    }
    messages = [
        {"type": "SCHEMA", "stream": "t", "schema": schema, "key_properties": ["id"]},
        *(
            {"type": "RECORD", "stream": "t", "record": {"id": i, "v": f"r{i}"}}
            for i in range(records)
        ),
        *([{"type": "STATE", "value": state}] if state is not None else []),
    ]
    target = Targetducklake(config={**lake.config(), **config})
    try:
        target.listen(
            file_input=io.StringIO("".join(json.dumps(m) + "\n" for m in messages))
        )
    finally:
        target.target_connector.close()


def _inlined(lake: Lake) -> int:
    """How many of s.t's rows are inlined, as the target counts them."""
    connector = DuckLakeConnector(lake.config())
    try:
        return connector.inlined_row_count("s", "t")
    finally:
        connector.close()


def _table_option(lake: Lake) -> list[tuple]:
    return lake.query(
        "SELECT value FROM lake.options() WHERE option_name = "
        "'data_inlining_row_limit' AND scope = 'TABLE' AND scope_entry = 's.t'"
    )


class TestInliningSettings:
    """data_inlining_row_limit and inlined_data_flush_rows, resolved per stream."""

    @pytest.mark.parametrize(
        ("config", "expected"),
        [
            ({}, Inlining(0, 10000)),
            ({"data_inlining_row_limit": 50}, Inlining(50, 10000)),
            (
                {
                    "data_inlining_row_limit": 50,
                    "stream_defaults": {"inlined_data_flush_rows": 0},
                    "stream_overrides": {"t": {"data_inlining_row_limit": 7}},
                },
                Inlining(7, 0),
            ),
            (
                {"stream_overrides": {"other": {"data_inlining_row_limit": 9}}},
                Inlining(0, 10000),
            ),
        ],
        ids=["defaults", "top-level", "defaults-and-override", "other-stream"],
    )
    def test_precedence(self, config: dict, expected: Inlining):
        """Override, then stream_defaults, then the top level, then the default."""
        assert resolve_inlining(config, "t") == expected

    @pytest.mark.parametrize(
        "config",
        [
            {"stream_overrides": {"t": {"data_inlining_row_limit": -1}}},
            {"stream_defaults": {"inlined_data_flush_rows": "many"}},
            {"stream_overrides": {"t": {"data_inlining_row_limit": True}}},
            {"stream_overrides": {"t": {"data_inlining_row_limit": 1.5}}},
            {"data_inlining_row_limit": -3},
        ],
        ids=["negative", "text", "boolean", "fraction", "top-level-negative"],
    )
    def test_a_bad_value_is_rejected_at_startup(self, config: dict):
        """Named, with the setting, for every stream."""
        with pytest.raises(LayoutError, match="must be a whole number of at least 0"):
            check_layout_config(config)

    def test_a_duckdb_catalog_is_attached_without_inlining(self):
        """As every other catalog type: tables opt in (it used DuckLake's default)."""
        connector = DuckLakeConnector(
            {"catalog_url": "x", "data_path": "/x", "catalog_type": "duckdb"}
        )
        assert "(DATA_INLINING_ROW_LIMIT 0, " in connector._build_attach_statement()


class TestInliningThroughListen:
    """Through listen() on a real catalog (SQLite, and Postgres when set)."""

    def test_off_by_default(self, lake: Lake):
        """Every batch is a Parquet file, and the table gets no option."""
        _run(lake, 3)
        assert len(lake.query(LIST_FILES)) == 1
        assert _table_option(lake) == []

    def test_small_inserts_are_inlined(self, lake: Lake):
        """A batch of at most the limit is stored in the catalog: no file."""
        for _ in range(2):  # the second run finds the option set and keeps it
            _run(lake, 3, data_inlining_row_limit=10)
        assert lake.query(LIST_FILES) == []
        assert _table_option(lake) == [("10",)]
        assert lake.query("SELECT id, v FROM lake.s.t ORDER BY id") == [
            (0, "r0"),
            (1, "r1"),
            (2, "r2"),
        ]

    def test_a_batch_over_the_limit_is_a_file(self, lake: Lake):
        """Inlining applies per insert."""
        _run(lake, 5, data_inlining_row_limit=4)
        assert len(lake.query(LIST_FILES)) == 1

    def test_per_stream(self, lake: Lake):
        """stream_overrides turns it on for one stream."""
        _run(lake, 3, stream_overrides={"t": {"data_inlining_row_limit": 10}})
        assert lake.query(LIST_FILES) == []

    def test_inlined_rows_are_flushed_once_they_reach_the_threshold(self, lake: Lake):
        """At the end of the stream, to one Parquet file; below it, they stay."""
        _run(lake, 3, data_inlining_row_limit=10, inlined_data_flush_rows=5)
        assert lake.query(LIST_FILES) == []
        _run(lake, 3, data_inlining_row_limit=10, inlined_data_flush_rows=5)
        # Merged on id: 3 rows, 6 inlined versions, 3 of them current.
        assert len(lake.query(LIST_FILES)) == 0
        _run(lake, 6, data_inlining_row_limit=10, inlined_data_flush_rows=5)
        assert len(lake.query(LIST_FILES)) == 1
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(6,)]

    def test_a_threshold_of_zero_never_flushes(self, lake: Lake):
        """Left to maintenance."""
        _run(lake, 9, data_inlining_row_limit=10, inlined_data_flush_rows=0)
        assert lake.query(LIST_FILES) == []

    def test_turning_inlining_off_flushes_what_was_inlined(self, lake: Lake):
        """The option is set back to 0, and no row stays in the catalog."""
        _run(lake, 3, data_inlining_row_limit=10)
        _run(lake, 2)
        assert _table_option(lake) == [("0",)]
        assert len(lake.query(LIST_FILES)) == 2  # the flushed rows, the new batch
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(3,)]

    @pytest.mark.parametrize(
        "prop",
        [
            {
                "type": "object",
                "properties": {"at": {"type": "string", "format": "date-time"}},
            },
            {"type": "array", "items": {"type": "integer"}},
        ],
        ids=["struct", "list"],
    )
    def test_a_table_with_nested_columns_is_inlined(self, lake: Lake, prop: dict):
        """DuckLake 2.0 reads them back inlined (DUCKLKD-110, DUCKLKD-184)."""
        _run(lake, 3, {"o": prop}, data_inlining_row_limit=10)
        assert lake.query(LIST_FILES) == []
        assert _inlined(lake) == 3
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(3,)]

    def test_a_json_list_keeps_it_off_on_postgres(self, lake: Lake):
        """DuckLake can't read inlined lists of JSON back from Postgres."""
        _run(lake, 3, {"o": JSON_LIST}, data_inlining_row_limit=10)
        assert lake.query(
            "SELECT data_type FROM duckdb_columns() WHERE "
            "table_name = 't' AND column_name = 'o'"
        ) == [("JSON[]",)]
        files, inlined = (1, 0) if lake.kind == "postgres" else (0, 3)
        assert len(lake.query(LIST_FILES)) == files
        assert _inlined(lake) == inlined
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(3,)]

    def test_an_existing_map_of_json_lists_keeps_it_off_on_postgres(self, lake: Lake):
        """The table's own columns count, whatever the stream declares."""
        _run(lake, 1)
        con = duckdb.connect()
        con.execute(lake.attach_sql())
        con.execute("ALTER TABLE lake.s.t ADD COLUMN m MAP(VARCHAR, JSON[])")
        con.close()
        _run(lake, 2, data_inlining_row_limit=10)
        # On Postgres the limit that applies is already 0: no option is written.
        expected = [] if lake.kind == "postgres" else [("10",)]
        assert _table_option(lake) == expected
        assert _inlined(lake) == (0 if lake.kind == "postgres" else 2)

    def test_a_json_list_added_later_turns_inlining_off_on_postgres(self, lake: Lake):
        """The rows inlined before are flushed, then inlining stays off."""
        _run(lake, 3, data_inlining_row_limit=10)
        _run(lake, 2, {"o": JSON_LIST}, data_inlining_row_limit=10)
        if lake.kind == "postgres":
            assert _table_option(lake) == [("0",)]
            assert len(lake.query(LIST_FILES)) == 2
            assert _inlined(lake) == 0
        else:
            assert lake.query(LIST_FILES) == []
            assert _inlined(lake) == 3
        assert lake.query("SELECT count(*), count(o) FROM lake.s.t") == [(3, 0)]


# On DuckDB 2.0, Postgres catalogs still fail to read back an inlined list of
# JSON (probed 2026-12-22); every other nested type DuckLake 1.5.2 failed on
# reads back, on both catalogs. When a DuckDB/DuckLake upgrade fixes the
# Postgres case, its test fails: drop the rest of the workaround in
# ducklakeSink._apply_inlining (DUCKLKD-110).
READ_BACK_INLINED = {
    "struct-timestamptz": (
        "STRUCT(a TIMESTAMPTZ)",
        "{'a': '2024-01-01 12:00:00+00'::TIMESTAMPTZ}",
    ),
    "struct-timestamp": (
        "STRUCT(a TIMESTAMP)",
        "{'a': '2024-01-01 12:00:00'::TIMESTAMP}",
    ),
    "struct-interval": ("STRUCT(a INTERVAL)", "{'a': INTERVAL 1 DAY}"),
    "struct-uuid": ("STRUCT(a UUID)", "{'a': gen_random_uuid()}"),
    "json-list": ("JSON[]", "['{\"a\": 1}'::JSON]"),
    "struct-json-list": ("STRUCT(a JSON[])", "{'a': ['{\"a\": 1}'::JSON]}"),
    "json-list-list": ("JSON[][]", "[['{\"a\": 1}'::JSON]]"),
    "list-of-struct-json": ("STRUCT(a JSON)[]", "[{'a': '{\"a\": 1}'::JSON}]"),
    "map-json-list": ("MAP(VARCHAR, JSON[])", "MAP {'k': ['{\"a\": 1}'::JSON]}"),
    "map-json": ("MAP(VARCHAR, JSON)", "MAP {'k': '{\"a\": 1}'::JSON}"),
}
# The cases a catalog still can't read back inlined: on Postgres, those with
# JSON as a list's element, anywhere in the type (_holds_json_list).
UNREADABLE_ON = {
    "postgres": {"json-list", "struct-json-list", "json-list-list", "map-json-list"},
    "sqlite": set(),
}


@pytest.mark.parametrize("case", list(READ_BACK_INLINED))
def test_the_rule_matches_what_postgres_cant_read(case: str) -> None:
    """A column holds a JSON list exactly when Postgres can't read it inlined."""
    column_type, _ = READ_BACK_INLINED[case]
    assert _holds_json_list(column_type) == (case in UNREADABLE_ON["postgres"])


@pytest.mark.parametrize(
    ("catalog_type", "column_type", "expected"),
    [
        ("postgres", "JSON[]", (["c"], "lists of JSON from a Postgres catalog")),
        ("postgres", "STRUCT(a INTEGER)", None),
        ("sqlite", "JSON[]", None),
        ("duckdb", "JSON[]", None),
        ("mysql", "STRUCT(a INTEGER)", (["c"], MYSQL_REASON)),
        ("mysql", "INTEGER[]", (["c"], MYSQL_REASON)),
        ("mysql", "MAP(VARCHAR, INTEGER)", (["c"], MYSQL_REASON)),
        ("mysql", "JSON", None),
    ],
)
def test_which_catalogs_keep_inlining_off(
    catalog_type: str, column_type: str, expected: object
) -> None:
    """Postgres for JSON lists; MySQL, unchecked on 2.0, for any nested column."""
    assert _unreadable_inlined(catalog_type, {"c": column_type}) == expected


@pytest.mark.parametrize(
    ("column_type", "expected"),
    [
        ('STRUCT("JSON[" INTEGER)', False),
        ("STRUCT(json INTEGER[])", False),
        ("MAP(JSON[], INTEGER)", True),
        ("STRUCT(m MAP(VARCHAR, STRUCT(a JSON[])))", True),
        ("json[]", True),
    ],
)
def test_the_rule_reads_the_type_not_its_names(column_type: str, *, expected: bool):
    """Quoted and unquoted field names that look like a JSON list don't count."""
    assert _holds_json_list(column_type) == expected


# How DuckLake reports the failure.
UNREADABLE_ERROR = r"Failed to read inlined data"


# Run in a child process: on DuckDB 1.5 the failure invalidated the DuckDB
# database on Postgres, which then kept its pooled Postgres connection (and
# its open transaction) until the process ended, blocking the fixture's DROP
# SCHEMA.
_READ_BACK = """
import sys, duckdb
attach, column_type, value = sys.argv[1:4]
con = duckdb.connect()
con.execute(attach)
con.execute(f"CREATE TABLE lake.u (c {column_type})")
con.execute(f"INSERT INTO lake.u VALUES ({value})")
try:
    con.execute("SELECT c::VARCHAR FROM lake.u").fetchall()
except duckdb.Error as error:
    print(f"{type(error).__name__}: {error}")
else:
    print("read back")
"""


@pytest.mark.parametrize("case", list(READ_BACK_INLINED))
def test_which_nested_types_ducklake_reads_back_inlined(lake: Lake, case: str):
    """Pins the upstream bug the JSON-list workaround exists for, and its fix."""
    column_type, value = READ_BACK_INLINED[case]
    attach = lake.attach_sql().replace(
        "DATA_INLINING_ROW_LIMIT 0", "DATA_INLINING_ROW_LIMIT 10"
    )
    result = subprocess.run(  # noqa: S603 (this interpreter, a fixed script)
        [sys.executable, "-c", _READ_BACK, attach, column_type, value],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )
    if case in UNREADABLE_ON[lake.kind]:
        assert re.search(UNREADABLE_ERROR, result.stdout), result.stdout
    else:
        assert result.stdout.strip() == "read back", result.stdout


class TestInliningReview:
    """Cases from the review of PR #114."""

    @pytest.mark.parametrize("scope", ["schema", "global"])
    def test_a_schema_or_global_option_doesnt_inline_against_the_setting(
        self, lake: Lake, scope: str
    ):
        """Finding 1: the effective option is read; the table is set to 0."""
        _run(lake, 1)  # creates s and t
        where = ", schema => 's'" if scope == "schema" else ""
        con = duckdb.connect()
        con.execute(lake.attach_sql())
        con.execute(f"CALL lake.set_option('data_inlining_row_limit', 50{where})")
        con.close()
        _run(lake, 2, data_inlining_row_limit=0)
        assert _table_option(lake) == [("0",)]
        assert _inlined(lake) == 0
        _run(lake, 3)  # default config: inlining off, whatever the schema says
        assert _inlined(lake) == 0
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(3,)]

    def test_a_failed_threshold_flush_warns_and_the_run_succeeds(
        self,
        lake: Lake,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ):
        """Finding 2: the rows are committed; STATE must still be written."""

        def fail(*_args: object, **_kwargs: object) -> int:
            msg = "flush failed"
            raise DuckLakeConnectorError(msg)

        monkeypatch.setattr(DuckLakeConnector, "flush_inlined_data", fail)
        _run(
            lake,
            3,
            state={"bookmarks": {"t": {"at": 3}}},
            data_inlining_row_limit=10,
            inlined_data_flush_rows=1,
        )
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(3,)]
        assert '"bookmarks": {"t": {"at": 3}}' in capsys.readouterr().out

    def test_turning_inlining_off_sets_the_option_before_flushing(
        self, lake: Lake, monkeypatch: pytest.MonkeyPatch
    ):
        """Finding 3: no writer can inline between the flush and the option."""
        _run(lake, 3, data_inlining_row_limit=10)
        calls: list[str] = []
        flush = DuckLakeConnector.flush_inlined_data
        set_limit = DuckLakeConnector.set_table_inlining_limit

        def recording_flush(self: DuckLakeConnector, *args: str, **kwargs: Any) -> None:
            calls.append("flush")
            flush(self, *args, **kwargs)

        def recording_set(self: DuckLakeConnector, *args: object) -> None:
            calls.append("set")
            set_limit(self, *args)  # type: ignore[arg-type]

        monkeypatch.setattr(DuckLakeConnector, "flush_inlined_data", recording_flush)
        monkeypatch.setattr(
            DuckLakeConnector, "set_table_inlining_limit", recording_set
        )
        _run(lake, 1)
        assert calls == ["set", "flush"]

    def test_overwrite_with_inlining_and_a_flush(self, lake: Lake):
        """Finding 5: the replace commits, then the flush writes one file."""
        _run(
            lake,
            3,
            load_method="overwrite",
            data_inlining_row_limit=10,
            inlined_data_flush_rows=2,
        )
        _run(
            lake,
            2,
            load_method="overwrite",
            data_inlining_row_limit=10,
            inlined_data_flush_rows=2,
        )
        assert lake.query("SELECT id FROM lake.s.t ORDER BY id") == [(0,), (1,)]
        assert _inlined(lake) == 0

    def test_a_partitioned_sorted_table_with_a_flush(self, lake: Lake):
        """Finding 5: the flushed file follows the layout."""
        layout = {
            "t": {
                "partition": [
                    {"column": "id", "transform": "bucket", "num_buckets": 2}
                ],
                "sort_order": ["v"],
            }
        }
        _run(
            lake,
            4,
            data_inlining_row_limit=10,
            inlined_data_flush_rows=4,
            stream_overrides=layout,
        )
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(4,)]
        assert lake.query(LIST_FILES) != []

    def test_a_failed_flush_on_turning_off_is_retried_next_run(
        self, lake: Lake, monkeypatch: pytest.MonkeyPatch
    ):
        """Round 2: the option goes back, so the next run flushes the rows."""
        _run(lake, 3, data_inlining_row_limit=10)
        flush = DuckLakeConnector.flush_inlined_data

        def fail(*_args: object, **_kwargs: object) -> int:
            msg = "flush failed"
            raise DuckLakeConnectorError(msg)

        monkeypatch.setattr(DuckLakeConnector, "flush_inlined_data", fail)
        with pytest.raises(DuckLakeConnectorError, match="flush failed"):
            _run(lake, 1)
        assert _table_option(lake) == [("10",)]
        monkeypatch.setattr(DuckLakeConnector, "flush_inlined_data", flush)
        _run(lake, 1)
        assert _table_option(lake) == [("0",)]
        assert _inlined(lake) == 0


def test_a_duckdb_catalog_runs_end_to_end_without_inlining(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Finding 5: catalog_type duckdb writes files by default, and inlines when set."""
    monkeypatch.chdir(tmp_path)  # its catalog is metadata.ducklake, in the cwd
    config = {
        "catalog_type": "duckdb",
        "catalog_url": "unused",
        "data_path": str(tmp_path / "data") + "/",
        "storage_type": "local",
        "default_target_schema": "s",
        "temp_file_dir": str(tmp_path / "staging") + "/",
    }

    class DuckDBLake:
        def config(self) -> dict:
            return config

    _run(DuckDBLake(), 2)  # type: ignore[arg-type]
    con = duckdb.connect()
    con.execute(
        "ATTACH 'ducklake:metadata.ducklake' AS lake (DATA_INLINING_ROW_LIMIT 0)"
    )
    assert len(con.execute(LIST_FILES).fetchall()) == 1
    con.close()


# DuckLake 1.5 failed on a column name over 63 characters in an inlined-data
# table on Postgres (ducklake#619), so the target truncates names for a
# Postgres catalog (max_column_length). DuckLake 2.0 doesn't inline such a
# table on Postgres, and writes its rows to a file: the truncation still keeps
# the table inlinable, and existing tables keep their names (DUCKLKD-184).
_LONG_NAME = """
import sys, duckdb
attach, name = sys.argv[1:3]
con = duckdb.connect()
con.execute(attach)
con.execute(f'CREATE TABLE lake.u (id INTEGER, "{name}" INTEGER)')
con.execute("INSERT INTO lake.u VALUES (1, 2)")
print(con.execute(f'SELECT "{name}" FROM lake.u').fetchall())
"""


def test_ducklake_reads_back_a_long_column_name_inlined(lake: Lake) -> None:
    """Pins ducklake#619's fix: a 70-character name loads, inlined but on Postgres."""
    attach = lake.attach_sql().replace(
        "DATA_INLINING_ROW_LIMIT 0", "DATA_INLINING_ROW_LIMIT 10"
    )
    result = subprocess.run(  # noqa: S603 (this interpreter, a fixed script)
        [sys.executable, "-c", _LONG_NAME, attach, "c" * 70],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )
    assert result.stdout.strip() == "[(2,)]", result.stdout
    assert _inlined_tables(lake) == (0 if lake.kind == "postgres" else 1)


def _inlined_tables(lake: Lake) -> int:
    """How many inlined-data tables the catalog has."""
    meta = "__ducklake_metadata_lake" + (
        f".{lake.meta_schema}" if lake.kind == "postgres" else ""
    )
    return lake.query(f"SELECT count(*) FROM {meta}.ducklake_inlined_data_tables")[0][0]  # noqa: S608
