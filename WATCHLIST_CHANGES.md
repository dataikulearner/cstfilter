# scope_b Watchlist perimeter — new code only

Request (the business owner, B1): new scope_b perimeter "Watchlist" = counterparties with `IND_CLIENT_SOUS_SURV_XBTX = "1"`. The
field is in `counterparty_reference`, joined to `facility_lines` on `ID_TIERS`.

Design: a fourth scope_b perimeter (next to all lines, Sain, Douteux), computed as its own run
`riskflow_scope_b_latest_watchlist`, `perimeters_list` = `Watchlist`. Only this run reads `counterparty_reference`: the
perimeter declares a **reference join**, applied to the raw partition before its `source_filters`.

Join rules:
- same quarter and version as the source partition (`2026q2|v3x1` → `counterparty_reference` `2026q2|v3x1`), so each
  quarter of the history uses the watchlist of that quarter; a missing reference partition fails the run;
- LEFT join on the trimmed `id_tiers`: a line without counterparty or without match is NOT in the Watchlist, and the
  number of lines never changes;
- `id_tiers` must be unique in the reference partition: checked at each run (a duplicate would count the EAD twice);
  `"on_duplicate": "max"` keeps one row per counterparty instead, if SCOPE_B confirms duplicates are expected.

Notebook results (2026-12-11): `ind_client_sous_surv_xbtx` is a string, values `'0'`, `'1'`, NULL; 76 partitions,
like `facility_lines` → `"partition": "{period_lower}|{version}"`. Duplicates seen on the whole table (10.3 M ids)
are the same counterparty in different partitions; uniqueness per partition is checked by the code.

No recipe change: `compute_SP_agg`, `SP_toplines_cumul` and the display recipe already loop on
`ap.scope_perimeters` / `ap.list_run_sets` and build the enrichment kwargs from `pp.DEFAULTS`.

## 1. `flows/riskflow/params.py`

**Constants** — after `PERIMETER_DEFINITIONS = [...]`:

```python
# Reference joins of a perimeter (scope_b Watchlist): columns of another DSS dataset joined to the RAW partition on a key,
# before the perimeter's source_filters, which can then use them:
#   [{"name": str, "dataset": DSS dataset, "key": join column (same name on both sides),
#     "columns": [columns to add], "partition": "{period_lower}|{version}" | "{period_lower}" | null (not partitioned),
#     "version": "same" (version of the source partition, default) | "latest" (latest version of the quarter),
#     "on_duplicate": "error" (default) | "max" (one row per key, max of each column)}]
# The key must be unique in the reference partition: checked, a duplicate would multiply the lines and their EAD
REFERENCE_JOINS_KEY = "reference_joins"
REFERENCE_VERSION_MODES = ["same", "latest"]
REFERENCE_DUPLICATE_MODES = ["error", "max"]
```

**`perimeter_errors`** — right after the check `if len(defined) > 1: ...`:

```python
        errors += ["{}: {}".format(where, e) for e in reference_join_errors(perimeter.get(REFERENCE_JOINS_KEY))]
```

In the same function, inside the `if defined == [COMPLEMENT_KEY]:` block, before its `continue`:

```python
            if REFERENCE_JOINS_KEY in perimeter:
                errors.append("{}: a complement uses the {} of the perimeter it complements".format(
                    where, REFERENCE_JOINS_KEY))
```

and right after that block (before `filters = perimeter.get("filters") or {}`):

```python
        if REFERENCE_JOINS_KEY in perimeter and defined != [SOURCE_FILTERS_KEY]:
            errors.append("{}: {} needs a perimeter defined by {} (raw values)".format(
                where, REFERENCE_JOINS_KEY, SOURCE_FILTERS_KEY))
```

**New function** — after `source_filter_errors`:

```python
def reference_join_errors(joins) -> list:
    """Problems of a reference_joins list (see REFERENCE_JOINS_KEY); None = no join"""
    if joins is None:
        return []
    if not isinstance(joins, list) or not joins:
        return ["{} must be a non-empty list".format(REFERENCE_JOINS_KEY)]
    errors, names = [], set()
    for i, join in enumerate(joins):
        where = "{}[{}]".format(REFERENCE_JOINS_KEY, i)
        if not isinstance(join, dict):
            errors.append("{} must be a dict".format(where))
            continue
        for key in ("name", "dataset", "key"):
            if not isinstance(join.get(key), str) or not join[key].strip():
                errors.append("{}: '{}' is missing".format(where, key))
        if join.get("name") in names:
            errors.append("{}: name {!r} used twice".format(where, join.get("name")))
        names.add(join.get("name"))
        columns = join.get("columns")
        if not isinstance(columns, list) or not columns or not all(isinstance(c, str) and c.strip() for c in columns):
            errors.append("{}: 'columns' must be a non-empty list of column names".format(where))
        elif join.get("key") in columns:
            errors.append("{}: the key {!r} is already joined on, do not list it in 'columns'".format(where, join["key"]))
        partition = join.get("partition")
        if partition is not None and (not isinstance(partition, str) or "{period" not in partition):
            errors.append("{}: 'partition' must be null or a template with {{period}} / {{period_lower}}".format(where))
        if join.get("version", "same") not in REFERENCE_VERSION_MODES:
            errors.append("{}: 'version' must be one of {}".format(where, REFERENCE_VERSION_MODES))
        if join.get("on_duplicate", "error") not in REFERENCE_DUPLICATE_MODES:
            errors.append("{}: 'on_duplicate' must be one of {}".format(where, REFERENCE_DUPLICATE_MODES))
    return errors
```

**`resolve_run_params`** — one line in each branch of `if COMPLEMENT_KEY in block_p:`:

```python
    if COMPLEMENT_KEY in block_p:
        flat["perimeter_filters"] = list(perimeters[block_p[COMPLEMENT_KEY]][SOURCE_FILTERS_KEY])
        flat["perimeter_negate"] = True
        # the complement needs the same joined columns to evaluate the same conditions
        flat[REFERENCE_JOINS_KEY] = list(perimeters[block_p[COMPLEMENT_KEY]].get(REFERENCE_JOINS_KEY) or [])   # NEW
    else:
        flat["perimeter_filters"] = list(block_p.get(SOURCE_FILTERS_KEY) or [])
        flat["perimeter_negate"] = False
        flat[REFERENCE_JOINS_KEY] = list(block_p.get(REFERENCE_JOINS_KEY) or [])                               # NEW
```

## 2. `flows/riskflow/pre_processing.py`

**Import** — replace the params import by:

```python
from flows.riskflow.params import reference_join_errors, source_filter_errors
```

**`DEFAULTS`** — add before `"line_filters": {}` (the key name must be exactly `reference_joins`):

```python
    # Reference joins of the run (scope_b Watchlist), set by params.resolve_run_params from the perimeter
    "reference_joins": [],
```

**`resolve_config`** — after `errors.append("perimeter_negate needs perimeter_filters")` (before `if errors:`):

```python
    errors += reference_join_errors(cfg["reference_joins"] or None)
```

and before `return cfg`:

```python
    cfg["reference_joins"] = list(cfg["reference_joins"] or [])
```

**New functions** — before `def apply_source_filters(`:

```python
def reference_partition(join: dict, period: str, version: str, partition_ids: list):
    """Partition of the reference dataset to read for a source partition (period, version); None = not partitioned
    Raises:
        ValueError when the partition does not exist (no silent fallback to another quarter)"""
    template = join.get("partition")
    if template is None:
        return None
    if "{version}" in template and join.get("version", "same") == "latest":
        prefix = template.split("{version}")[0].format(period=period, period_lower=period.lower())
        versions = [pid[len(prefix):] for pid in partition_ids if pid.startswith(prefix)]
        version = pick_latest_version(versions)
    pid = template.format(period=period, period_lower=period.lower(), version=version)
    if pid not in partition_ids:
        raise ValueError("riskflow: reference {!r}: no partition {} in {}".format(join["name"], pid, join["dataset"]))
    return pid


def read_reference(spark_sess: SparkSession, join: dict, period: str, version: str) -> pyspark.sql.DataFrame:
    """Key and columns of a reference join, one row per key (trimmed text key), for the source partition"""
    dataset = join["dataset"]
    pid = reference_partition(join, period, version, _list_partitions(dataset) if join.get("partition") else [])
    if pid is None:
        import dataiku
        import dataiku.spark as dkuspark
        from pyspark.sql import SQLContext
        ref = dkuspark.get_dataframe(SQLContext(spark_sess.sparkContext), dataiku.Dataset(dataset, ignore_flow=True))
        ref = ref.toDF(*[c.lower() for c in ref.columns])
    else:
        ref = _read_partition(spark_sess, dataset, pid)
    return prepare_reference(ref, join, "{} {}".format(dataset, pid or "(all)"))


def prepare_reference(ref: pyspark.sql.DataFrame, join: dict, context: str) -> pyspark.sql.DataFrame:
    """Reference rows reduced to (_ref_key, columns): key as trimmed text, empty keys dropped, uniqueness checked
    Raises:
        ValueError when a column is missing, or when a key is duplicated and on_duplicate is "error" """
    key, columns = join["key"].lower(), [c.lower() for c in join["columns"]]
    missing = [c for c in [key] + columns if c not in ref.columns]
    if missing:
        raise ValueError("riskflow: reference {!r}: columns {} missing in {}".format(join["name"], missing, context))
    ref = (ref.select(F.trim(F.col(key).cast("string")).alias("_ref_key"), *[F.col(c) for c in columns])
           .filter(F.col("_ref_key").isNotNull() & (F.col("_ref_key") != "")))
    if join.get("on_duplicate", "error") == "max":
        return ref.groupBy("_ref_key").agg(*[F.max(c).alias(c) for c in columns])
    dup = ref.groupBy("_ref_key").count().filter("count > 1").limit(5).collect()
    if dup:
        raise ValueError("riskflow: reference {!r}: key {} not unique in {}, e.g. {} (a join would multiply the "
                         "lines; set on_duplicate to \"max\" if that is expected)".format(
                             join["name"], key, context, [(r["_ref_key"], r["count"]) for r in dup]))
    return ref


def apply_reference_joins(df: pyspark.sql.DataFrame, refs: list, context: str) -> pyspark.sql.DataFrame:
    """LEFT join of each prepared reference on its key: a line without match (or without key) gets NULL columns,
    and keeps its place: the number of lines never changes
    refs: list of (join, prepared reference DataFrame)"""
    for join, ref in refs:
        key = join["key"].lower()
        if key not in df.columns:
            raise ValueError("riskflow: reference {!r}: key {} missing in {}".format(join["name"], key, context))
        clash = [c.lower() for c in join["columns"] if c.lower() in df.columns]
        if clash:
            raise ValueError("riskflow: reference {!r}: columns {} already in {}".format(join["name"], clash, context))
        df = (df.withColumn("_ref_key", F.trim(F.col(key).cast("string")))
              .join(ref, on="_ref_key", how="left")
              .drop("_ref_key"))
    return df
```

**`enrich_data_period_riskflow`** — right after `check_required_columns(...)`, BEFORE `if cfg["source_filters"]:`:

```python
    if cfg["reference_joins"]:
        # Before the filters that use the joined columns (scope_b Watchlist: ind_client_sous_surv_xbtx)
        refs = [(join, read_reference(spark_sess, join, period, version)) for join in cfg["reference_joins"]]
        df = apply_reference_joins(df, refs, "{} {}".format(table_path, pid))
        logger.info("riskflow: reference joins {}".format([join["name"] for join in cfg["reference_joins"]]))
```

## 3. Params file

Add to `scopes.scope_b.perimeters` of `parameters_folder/flows/riskflow_params.json`:

```json
"watchlist": {
  "label": "Watchlist",
  "reference_joins": [
    {
      "name": "tiers",
      "dataset": "counterparty_reference",
      "key": "id_tiers",
      "columns": [
        "ind_client_sous_surv_xbtx"
      ],
      "partition": "{period_lower}|{version}",
      "version": "same",
      "on_duplicate": "error"
    }
  ],
  "source_filters": [
    {
      "name": "WATCHLIST: ind_client_sous_surv_xbtx = '1'",
      "keep": "ind_client_sous_surv_xbtx <=> '1'"
    }
  ]
}
```

## 4. Test and deploy (DEV first)

| # | Step | How | Expected |
|---|---|---|---|
| 1 | Pure tests | `python -m unittest tests.test_scope_b_watchlist_params -v` (with `config/riskflow_scope_b_watchlist.json`) | 7 tests OK |
| 2 | Library | add the blocks of 1 and 2 | library imports; the check below prints `[]` |
| 3 | Spark tests | `python -m unittest tests.test_reference_joins -v` in a DSS notebook | 7 tests OK |
| 4 | Params | add the JSON of 3; no build before step 5 | recipes start without "riskflow params:" error |
| 5 | Real data | notebook `rag/check_watchlist.py` on 2–3 partitions | `lines_kept_by_join` True; Watchlist lines, counterparties and EAD per partition |
| 6 | SCOPE_B validation | send the Watchlist lines / counterparties / EAD to the business owner | OK |
| 7 | Build scope_b | `SP_agg` (all periods) → `SP_toplines_cumul` → focus → anomalies → display | logs `riskflow: reference joins ['tiers']` then `perimeter  ['WATCHLIST...']` on the watchlist runs only |
| 8 | Outputs | SQL below | new run `riskflow_scope_b_latest_watchlist`; `perimeters_list` = `Watchlist`; other scope_b runs unchanged |
| 9 | Dashboard | the dashboard developer adds `Watchlist` to the perimeter selector | — |

```python
# step 2: the new keys and functions are there
from flows.riskflow import pre_processing as pp, params as ap
print([k for k in ("reference_joins", "perimeter_filters", "perimeter_negate") if k not in pp.DEFAULTS])
print([f for f in ("reference_partition", "read_reference", "prepare_reference", "apply_reference_joins")
       if not hasattr(pp, f)], hasattr(ap, "reference_join_errors"))
```

```sql
-- step 8
SELECT id_set_parameters_clone, COUNT(*) FROM SP_agg WHERE scope_clone = 'scope_b' GROUP BY 1;
SELECT perimeters_list, COUNT(*) FROM SP_top_seg WHERE id_set_parameters_clone = 'scope_b' GROUP BY 1;
```

Cost: the Watchlist run reads one `counterparty_reference` partition per quarter (about 2 M rows) and checks its keys;
the other scope_b runs and scope_a do not read it.
