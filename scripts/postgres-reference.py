"""Exercise the DuckLake and PostgreSQL extensions in a dedicated test schema."""

import json
import os
import re
import sys

import duckdb


def read(db, snapshot):
    result = db.execute("SELECT * FROM lake.orders AT (VERSION => ?) ORDER BY id", [int(snapshot)])
    names = [col[0] for col in result.description]
    return [dict(zip(names, row)) for row in result.fetchall()]


schema, before, current = sys.argv[1:]
if not re.fullmatch(r"ducklake_ref_[0-9a-f]{32}", schema):
    raise ValueError("Expected a temporary reference schema")

config = {}
if directory := os.getenv("DUCKDB_EXTENSION_DIRECTORY"):
    config["extension_directory"] = directory

with duckdb.connect(config=config) as db:
    db.execute("LOAD postgres; LOAD ducklake")
    db.execute(
        "ATTACH 'ducklake:postgres:application_name=ducklake_reference' AS lake "
        f"(METADATA_SCHEMA '{schema}', DATA_INLINING_ROW_LIMIT 2)"
    )
    result = {
        "outbox": db.execute(
            "SELECT label, hex(payload), price::VARCHAR, seq::VARCHAR FROM lake.outbox"
        ).fetchall(),
        "before": read(db, before),
        "current": read(db, current),
        "rowIds": db.execute("SELECT id, rowid FROM lake.orders ORDER BY id").fetchall(),
    }
    db.execute("INSERT INTO lake.orders (id, region, label) VALUES (4, 'west', 'fourth')")
    db.execute("CREATE TABLE lake.inbox (label VARCHAR, payload BLOB, amount DECIMAL(20,3), seq BIGINT)")
    db.execute(
        "INSERT INTO lake.inbox VALUES "
        "('café' || chr(0) || 'east', from_hex('00ff'), 123.456, 9007199254740993)"
    )
    print(json.dumps(result))
