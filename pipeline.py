import os
import json
import csv
import sqlite3
import hashlib
import datetime
import traceback

# optional deps - pipeline will skip sources it can't load
try:
    import pandas as pd
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False
    print("warning: pandas not installed, parquet support disabled")

try:
    import pyarrow.parquet as pq
    HAS_PARQUET = True
except ImportError:
    HAS_PARQUET = False

# -------------------------------------------------------
# config - change these to point at your actual files
# -------------------------------------------------------

CONFIG = {
    "sources": [
        {"type": "csv",     "path": "sources/users.csv",       "name": "users"},
        {"type": "json",    "path": "sources/orders.json",     "name": "orders"},
        {"type": "parquet", "path": "sources/products.parquet","name": "products"},
        {"type": "sql",     "path": "sources/warehouse.db",    "name": "inventory",
         "query": "SELECT * FROM inventory"},
    ],
    "output_db":   "output/warehouse_out.db",
    "lineage_log": "logs/lineage.json",
    "run_log":     "logs/run.log",
}

# schemas - column name -> expected type as string
# just add None if you dont care about a column's type
SCHEMAS = {
    "users": {
        "id":    "int",
        "name":  "str",
        "email": "str",
    },
    "orders": {
        "order_id":   "int",
        "user_id":    "int",
        "total":      "float",
        "status":     "str",
    },
    "products": {
        "product_id": "int",
        "sku":        "str",
        "price":      "float",
    },
    "inventory": {
        "product_id": "int",
        "qty":        "int",
    },
}

# -------------------------------------------------------
# logging - nothing fancy, just writes to a file + prints
# -------------------------------------------------------

_logfile = None

def setup_log(path):
    global _logfile
    os.makedirs(os.path.dirname(path), exist_ok=True)
    _logfile = open(path, "a", encoding="utf-8")
    log(f"=== pipeline run started at {now()} ===")

def log(msg):
    line = f"[{now()}] {msg}"
    print(line)
    if _logfile:
        _logfile.write(line + "\n")
        _logfile.flush()

def now():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# -------------------------------------------------------
# lineage tracker
# keeps a record of where every table came from,
# what happened to it, row counts, checksums etc
# -------------------------------------------------------

class LineageTracker:
    def __init__(self, path):
        self.path = path
        self.entries = []
        os.makedirs(os.path.dirname(path), exist_ok=True)

    def record(self, source_name, source_type, source_path, rows, columns, checksum, errors=None, status="ok"):
        entry = {
            "timestamp":   now(),
            "source_name": source_name,
            "source_type": source_type,
            "source_path": source_path,
            "rows":        rows,
            "columns":     columns,
            "checksum":    checksum,
            "status":      status,
            "errors":      errors or [],
        }
        self.entries.append(entry)
        log(f"lineage recorded -> {source_name} | {rows} rows | status={status}")

    def save(self):
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(self.entries, f, indent=2)
        log(f"lineage saved to {self.path}")

    def print_summary(self):
        print("\n--- lineage summary ---")
        for e in self.entries:
            errs = f" | {len(e['errors'])} errors" if e["errors"] else ""
            print(f"  {e['source_name']:15s}  {e['source_type']:8s}  {e['rows']:>6} rows{errs}  [{e['status']}]")
        print()

# -------------------------------------------------------
# schema validator
# returns list of error strings, empty = all good
# -------------------------------------------------------

TYPE_MAP = {
    "int":   (int,),
    "float": (int, float),   # ints are fine where float expected
    "str":   (str,),
    "bool":  (bool,),
}

def validate_schema(rows, schema, source_name):
    errors = []

    if not rows:
        errors.append(f"{source_name}: no rows to validate")
        return errors

    # check all expected columns exist
    first = rows[0]
    for col in schema:
        if col not in first:
            errors.append(f"{source_name}: missing column '{col}'")

    # check types on every row - stops after 50 errors so it doesnt spam
    for i, row in enumerate(rows):
        if len(errors) >= 50:
            errors.append("... too many errors, stopping early")
            break
        for col, expected_type in schema.items():
            if col not in row:
                continue
            val = row[col]
            if val is None:
                continue  # nulls are ok unless you want to change this
            expected_py = TYPE_MAP.get(expected_type)
            if expected_py and not isinstance(val, expected_py):
                errors.append(
                    f"{source_name} row {i}: column '{col}' expected {expected_type}, "
                    f"got {type(val).__name__} (value={repr(val)})"
                )

    return errors

# -------------------------------------------------------
# checksum - just md5 the whole rows list as json
# good enough for lineage purposes
# -------------------------------------------------------

def checksum(rows):
    try:
        raw = json.dumps(rows, sort_keys=True, default=str).encode()
        return hashlib.md5(raw).hexdigest()
    except Exception:
        return "checksum_failed"

# -------------------------------------------------------
# extractors - one per source type
# all return list of dicts
# -------------------------------------------------------

def extract_csv(path):
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            # csv gives everything as strings so try to coerce numbers
            rows.append(coerce_types(dict(row)))
    log(f"csv: read {len(rows)} rows from {path}")
    return rows

def extract_json(path):
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    # handle both top-level list and {"data": [...]} style
    if isinstance(data, list):
        rows = data
    elif isinstance(data, dict):
        # try common wrapper keys
        for key in ("data", "rows", "records", "results", "items"):
            if key in data and isinstance(data[key], list):
                rows = data[key]
                break
        else:
            # just flatten whatever is there
            rows = [data]
    else:
        rows = [{"value": data}]
    log(f"json: read {len(rows)} rows from {path}")
    return rows

def extract_parquet(path):
    if not HAS_PANDAS or not HAS_PARQUET:
        log("parquet: skipping - pandas/pyarrow not installed")
        return []
    df = pd.read_parquet(path)
    rows = df.to_dict(orient="records")
    log(f"parquet: read {len(rows)} rows from {path}")
    return rows

def extract_sql(path, query):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute(query)
    rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    log(f"sql: read {len(rows)} rows from {path} using query: {query[:60]}")
    return rows

# -------------------------------------------------------
# type coercion helper for csv (everything comes in as str)
# -------------------------------------------------------

def coerce_types(row):
    out = {}
    for k, v in row.items():
        if v == "" or v is None:
            out[k] = None
            continue
        # try int first, then float, then leave as string
        try:
            out[k] = int(v)
            continue
        except (ValueError, TypeError):
            pass
        try:
            out[k] = float(v)
            continue
        except (ValueError, TypeError):
            pass
        out[k] = v
    return out

# -------------------------------------------------------
# loader - dumps everything into sqlite tables
# -------------------------------------------------------

def load_to_sqlite(all_data, db_path):
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)

    for table_name, rows in all_data.items():
        if not rows:
            log(f"load: skipping {table_name} - no rows")
            continue

        # figure out columns from the first row
        cols = list(rows[0].keys())

        # drop and recreate table each run
        conn.execute(f"DROP TABLE IF EXISTS [{table_name}]")
        col_defs = ", ".join(f"[{c}] TEXT" for c in cols)  # just TEXT, sqlite is flexible
        conn.execute(f"CREATE TABLE [{table_name}] ({col_defs})")

        placeholders = ", ".join("?" for _ in cols)
        insert_sql = f"INSERT INTO [{table_name}] VALUES ({placeholders})"

        batch = []
        for row in rows:
            batch.append(tuple(str(row.get(c, "")) if row.get(c) is not None else None for c in cols))
            if len(batch) >= 500:  # commit in chunks so big datasets dont OOM
                conn.executemany(insert_sql, batch)
                batch = []
        if batch:
            conn.executemany(insert_sql, batch)

        conn.commit()
        log(f"load: wrote {len(rows)} rows to table '{table_name}' in {db_path}")

    conn.close()

# -------------------------------------------------------
# main pipeline
# -------------------------------------------------------

EXTRACTORS = {
    "csv":     lambda s: extract_csv(s["path"]),
    "json":    lambda s: extract_json(s["path"]),
    "parquet": lambda s: extract_parquet(s["path"]),
    "sql":     lambda s: extract_sql(s["path"], s.get("query", "SELECT * FROM data")),
}

def run_pipeline(config=None):
    if config is None:
        config = CONFIG

    setup_log(config["run_log"])
    tracker = LineageTracker(config["lineage_log"])

    all_data = {}
    had_errors = False

    for source in config["sources"]:
        name  = source["name"]
        stype = source["type"]
        spath = source["path"]

        log(f"--- extracting source: {name} ({stype}) ---")

        # skip if file doesnt exist - useful when testing without all sources
        if stype != "sql" and not os.path.exists(spath):
            log(f"  source file not found, skipping: {spath}")
            tracker.record(name, stype, spath, 0, [], "n/a", ["file not found"], status="skipped")
            continue

        try:
            extractor = EXTRACTORS.get(stype)
            if not extractor:
                raise ValueError(f"unknown source type: {stype}")

            rows = extractor(source)
            cols = list(rows[0].keys()) if rows else []
            cs   = checksum(rows)

            # validate schema if one is defined for this source
            schema = SCHEMAS.get(name, {})
            errors = []
            if schema:
                errors = validate_schema(rows, schema, name)
                if errors:
                    had_errors = True
                    log(f"  schema errors in {name}:")
                    for e in errors[:10]:  # dont print 500 errors
                        log(f"    {e}")

            tracker.record(name, stype, spath, len(rows), cols, cs, errors,
                           status="ok" if not errors else "schema_errors")
            all_data[name] = rows

        except Exception as ex:
            log(f"  failed to extract {name}: {ex}")
            traceback.print_exc()
            tracker.record(name, stype, spath, 0, [], "n/a", [str(ex)], status="error")
            had_errors = True
            continue

    log("--- loading to output db ---")
    try:
        load_to_sqlite(all_data, config["output_db"])
    except Exception as ex:
        log(f"load step failed: {ex}")
        traceback.print_exc()
        had_errors = True

    tracker.save()
    tracker.print_summary()

    log(f"=== pipeline finished | had_errors={had_errors} ===")
    return not had_errors   # returns True if clean run


if __name__ == "__main__":
    run_pipeline()
