"""Run the official DuckLake extension against a temporary SQLite catalog."""

import json
import os
import sqlite3
import sys

import duckdb


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def read(db, snapshot=None, sql="SELECT * FROM lake.orders"):
    params = []
    if snapshot is not None:
        sql += " AT (VERSION => ?)"
        params.append(snapshot)
    cursor = db.execute(sql + " ORDER BY id", params)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def roundtrip(db, catalog, snapshot):
    db.execute(f"ATTACH {catalog} AS lake (DATA_INLINING_ROW_LIMIT 0)")
    before = read(db, int(snapshot))
    current = read(db)
    db.execute("INSERT INTO lake.orders (id, label) VALUES (4, 'four')")
    return {"before": before, "current": current, "after": read(db)}


def partitioned(db, catalog):
    db.execute(f"ATTACH {catalog} AS lake (READ_ONLY)")
    latest = db.execute("SELECT id FROM lake.current_snapshot()").fetchone()[0]
    # Preserve every digit across the JSON boundary.
    sql = """SELECT rowid, * REPLACE (id::VARCHAR AS id, amount::VARCHAR AS amount)
             FROM lake.sales.orders"""
    return {
        "history": [read(db, version, sql) for version in range(1, latest + 1)],
        "batch": read(db, 1, "SELECT * FROM lake.sales.batches"),
        "commit": db.execute(
            "SELECT author, commit_message FROM lake.snapshots() WHERE snapshot_id = 1"
        ).fetchone(),
        "regions": db.execute(
            "SELECT region, count(*) FROM lake.sales.orders GROUP BY region ORDER BY region NULLS LAST"
        ).fetchall(),
        "west": read(db, sql=sql + " WHERE region = 'west'"),
    }


def create(db, catalog, path):
    db.execute(
        f"ATTACH {catalog} AS lake (DATA_PATH {literal(path + '.files')}, "
        "DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 2)"
    )
    for sql in [
        "CREATE TABLE lake.orders (id INTEGER NOT NULL, name VARCHAR)",
        "INSERT INTO lake.orders VALUES (1,'one'),(2,NULL),(3,'three'),(4,'four'),(5,'five')",
        "DELETE FROM lake.orders WHERE id <= 3",
        "INSERT INTO lake.orders VALUES (6,'six'),(7,'seven')",
        "ALTER TABLE lake.orders RENAME COLUMN name TO label",
        "ALTER TABLE lake.orders ADD COLUMN region VARCHAR DEFAULT 'east'",
        "INSERT INTO lake.orders VALUES (8,'eight','west'),(9,NULL,'east'),(10,'ten',NULL)",
        "DELETE FROM lake.orders WHERE id IN (6,9)",
    ]:
        db.execute(sql)

    latest = db.execute("SELECT id FROM lake.current_snapshot()").fetchone()[0]
    history = [read(db, version) for version in range(1, latest + 1)]
    db.execute("DETACH lake")
    # Keep both storage paths covered if reference defaults change.
    with sqlite3.connect(path) as metadata:
        for table in ["data_file", "delete_file", "inlined_data_1_1", "inlined_delete_1"]:
            if not metadata.execute(f"SELECT 1 FROM ducklake_{table} LIMIT 1").fetchone():
                raise RuntimeError(f"Reference fixture has no rows in ducklake_{table}")
    return history


mode, path, *args = sys.argv[1:]
config = {}
if directory := os.getenv("DUCKDB_EXTENSION_DIRECTORY"):
    config["extension_directory"] = directory
with duckdb.connect(config=config) as db:
    db.execute("LOAD sqlite; LOAD ducklake")
    catalog = literal("ducklake:sqlite:" + path)
    if mode == "roundtrip":
        result = roundtrip(db, catalog, *args)
    elif mode == "float":
        db.execute(f"ATTACH {catalog} AS lake (DATA_PATH {literal(path + '.files')}, DATA_INLINING_ROW_LIMIT 0)")
        db.execute("CREATE TABLE lake.samples (value FLOAT)")
        db.execute("INSERT INTO lake.samples VALUES (0.1)")
        result = db.execute("SELECT value FROM lake.samples").fetchone()[0]
    elif mode == "verify_float":
        db.execute(f"ATTACH {catalog} AS lake (READ_ONLY)")
        result = [db.execute("SELECT value FROM lake.samples WHERE value = ?", [float(n)]).fetchall() for n in args]
    elif mode == "calendar":
        db.execute(f"ATTACH {catalog} AS lake (DATA_PATH {literal(path + '.files')}, DATA_INLINING_ROW_LIMIT 0)")
        db.execute("CREATE TABLE lake.precise (ts TIMESTAMP_NS)")
        db.execute("ALTER TABLE lake.precise SET PARTITIONED BY (year(ts), month(ts), day(ts), hour(ts))")
        db.execute("INSERT INTO lake.precise VALUES (make_timestamp_ns(-500)), (make_timestamp_ns(-499)), "
                   "(make_timestamp_ns(86399999999500))")
        db.execute("CREATE TABLE lake.events (id INTEGER, ts TIMESTAMP)")
        db.execute("ALTER TABLE lake.events SET PARTITIONED BY (year(ts), month(ts), day(ts), hour(ts))")
        db.execute("INSERT INTO lake.events VALUES (1, '2024-02-29 23:59:59.999999'), (2, NULL)")
        result = db.execute("SELECT id FROM lake.current_snapshot()").fetchone()[0]
    elif mode == "verify_calendar":
        db.execute(f"ATTACH {catalog} AS lake (DATA_INLINING_ROW_LIMIT 0)")
        sql = "SELECT id, ts::VARCHAR AS ts FROM lake.events"
        result = [read(db, int(args[0]), sql), read(db, sql=sql)]
        db.execute("INSERT INTO lake.epochs VALUES (6, '1970-01-01 00:00:00')")
        result.append(read(db, sql="SELECT id, ts::VARCHAR AS ts FROM lake.epochs"))
    elif mode == "arrow":
        db.execute(f"ATTACH {catalog} AS lake (READ_ONLY)")
        result = db.execute("SELECT amount::VARCHAR, epoch_ns(instant)::VARCHAR, epoch_us(wall) "
                            "FROM lake.ledger ORDER BY instant").fetchall()
    elif mode == "partitioned":
        result = partitioned(db, catalog)
    elif mode == "mixed":
        db.execute(f"ATTACH {catalog} AS lake (READ_ONLY)")
        latest = db.execute("SELECT id FROM lake.current_snapshot()").fetchone()[0]
        result = [read(db, version) for version in range(1, latest + 1)]
    elif mode == "create":
        result = create(db, catalog, path)
    else:
        raise ValueError(f"Unknown mode {mode}")
    print(json.dumps(result))
