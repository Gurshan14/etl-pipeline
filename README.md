# etl-pipeline

multi-source ETL pipeline that pulls from CSV, JSON, Parquet, and SQLite, validates schemas, and tracks lineage. built for my own use but feel free to use it.

---

## what it does

- **extracts** data from 4 source types (csv, json, parquet, sql)
- **validates** each source against a schema you define
- **loads** everything into a single sqlite output database
- **tracks lineage** - logs every source, row count, checksum, and any errors to a json file

---

## setup

```bash
pip install pandas pyarrow   # only needed for parquet support, everything else is stdlib
```

no other dependencies. csv, json, sqlite3, hashlib - all in stdlib.

---

## quickstart

```bash
# generate sample data to test with
python generate_samples.py

# run the pipeline
python pipeline.py
```

output goes to `output/warehouse_out.db`, lineage log to `logs/lineage.json`, run log to `logs/run.log`.

---

## project layout

```
etl-pipeline/
├── pipeline.py          # main pipeline - extract, validate, load
├── generate_samples.py  # creates sample source files for testing
├── sources/             # put your input files here
│   ├── users.csv
│   ├── orders.json
│   ├── products.parquet
│   └── warehouse.db
├── output/              # sqlite output db ends up here
└── logs/                # lineage.json and run.log end up here
```

---

## configuring your own sources

edit the `CONFIG` dict at the top of `pipeline.py`:

```python
CONFIG = {
    "sources": [
        {"type": "csv",  "path": "sources/myfile.csv", "name": "my_table"},
        {"type": "json", "path": "sources/data.json",  "name": "another_table"},
        {"type": "sql",  "path": "sources/some.db",    "name": "from_db",
         "query": "SELECT id, amount FROM sales WHERE active = 1"},
    ],
    "output_db":   "output/warehouse_out.db",
    "lineage_log": "logs/lineage.json",
    "run_log":     "logs/run.log",
}
```

then define a schema for each source in the `SCHEMAS` dict:

```python
SCHEMAS = {
    "my_table": {
        "id":    "int",
        "name":  "str",
        "score": "float",
    },
}
```

supported types: `int`, `float`, `str`, `bool`. columns not in the schema are ignored but still loaded.

---

## lineage log format

each run appends entries to `logs/lineage.json`:

```json
[
  {
    "timestamp":   "2024-01-15 10:32:01",
    "source_name": "users",
    "source_type": "csv",
    "source_path": "sources/users.csv",
    "rows":        20,
    "columns":     ["id", "name", "email"],
    "checksum":    "a3f2c1...",
    "status":      "ok",
    "errors":      []
  }
]
```

status is `ok`, `schema_errors`, `skipped` (file missing), or `error` (extraction failed).

---

## json source format

handles both bare arrays and wrapped objects:

```json
[{"id": 1, "name": "alice"}]
```

```json
{"data": [{"id": 1, "name": "alice"}]}
```

wrapper keys tried: `data`, `rows`, `records`, `results`, `items`.

---

## notes

- csv values are auto-coerced to int/float where possible (csv gives everything as strings)
- null/missing values are allowed by default - change `validate_schema` if you want strict not-null checks
- schema validation stops reporting after 50 errors per source so it doesn't spam the log
- the output sqlite uses TEXT columns for everything - sqlite's flexible typing handles it fine downstream
- pipeline keeps running if one source fails, just logs the error and moves on

# released to github after working on it for a while
