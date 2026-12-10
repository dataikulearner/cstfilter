# RiskFlow — scope_a perimeters CST / non-CST

## 1. What changes

- scope_a is split into two perimeters, computed as two runs (same mechanism as the scope_b Sain / Douteux perimeters):
  - **CST** = the lines for which the five business filters BUSINESS_FILTER_1..5 are all TRUE (Spark SQL on the RAW values);
  - **non-CST** = every other line, NULL conditions included (`NOT coalesce(cond, false)`), so CST + non-CST = the whole partition.
- scope_a has no run on all lines any more (`all_lines: false`): run ids `riskflow_scope_a_<version>_cst` and
  `riskflow_scope_a_<version>_non_cst`; in the display, `perimeters_list` = `CST` or `non-CST`, never NULL.
- scope_b and the core are unchanged. Blocks marked **(A)** = scope-level `source_filters` (skip if
  `source_filter_errors` / `apply_source_filters` already exist in your copy); **(B)** = CST / non-CST.
- Names in this README are generic: use the module, flow and scope names of your project.

## 2. New code, file by file

Add these blocks to the files already deployed (the version with the scope_b Sain / Douteux perimeters).
Module path in this repository: `flows.riskflow`; use the module name of your project.
Blocks marked **(A)** belong to the scope-level `source_filters`: if `source_filter_errors` and
`apply_source_filters` already exist in your copy, skip them. Blocks marked **(B)** are the CST / non-CST perimeters.

### 2.1 `flows/riskflow/params.py`

**(B) Constants** — after `PERIMETERS_KEY = "perimeters"`, add `ALL_LINES_KEY` and add it to `SCOPE_ONLY_KEYS`:

```python
ALL_LINES_KEY = "all_lines"          # scope: False = no run on all lines, only the perimeters (scope_a CST / non-CST)
SCOPE_ONLY_KEYS = ["label", RUNS_KEY, PERIMETERS_KEY, ALL_LINES_KEY]
```

**(A)+(B) Constants** — after `OPERATORS_VALUES = {...}`:

```python
# Source filters: applied to the RAW partition before any cleaning, in order: [{"name": str, "keep": Spark SQL}]
SOURCE_FILTERS_KEY = "source_filters"                                    # (A)
# A perimeter is defined by exactly one of:                              # (B)
#   "filters"        simple column filters on cleaned values (scope_b Sain / Douteux)
#   "source_filters" Spark SQL conditions on the RAW values, all TRUE (scope_a CST)
#   "complement_of"  the name of a source_filters perimeter of the scope: every other line (scope_a non-CST)
COMPLEMENT_KEY = "complement_of"
PERIMETER_DEFINITIONS = ["filters", SOURCE_FILTERS_KEY, COMPLEMENT_KEY]
```

**`validate_params`** — inside the `for scope, block in scopes.items():` loop, right after
`errors += perimeter_errors(scope, block.get(PERIMETERS_KEY) or {})`:

```python
        if block.get(ALL_LINES_KEY, True) is False and not block.get(PERIMETERS_KEY):                       # (B)
            errors.append("scope '{}': {} is false but no perimeter is defined".format(scope, ALL_LINES_KEY))
        errors += ["scope '{}': {}".format(scope, e) for e in source_filter_errors(block.get(SOURCE_FILTERS_KEY))]  # (A)
```

**(B) `perimeter_errors`** — inside the `for name, perimeter in perimeters.items():` loop, right after the
`'label' is missing` check and BEFORE `filters = perimeter.get("filters") or {}`:

```python
        defined = [key for key in PERIMETER_DEFINITIONS if key in perimeter]
        if len(defined) > 1:
            errors.append("{}: define it with one of {}, not {}".format(where, PERIMETER_DEFINITIONS, defined))
        if defined == [SOURCE_FILTERS_KEY]:
            errors += ["{}: {}".format(where, e) for e in source_filter_errors(perimeter[SOURCE_FILTERS_KEY])]
            if not perimeter[SOURCE_FILTERS_KEY]:
                errors.append("{}: '{}' is empty".format(where, SOURCE_FILTERS_KEY))
            continue
        if defined == [COMPLEMENT_KEY]:
            ref = perimeters.get(perimeter[COMPLEMENT_KEY])
            if not isinstance(ref, dict) or SOURCE_FILTERS_KEY not in ref:
                errors.append("{}: {} must name a perimeter of the scope defined by {}".format(
                    where, COMPLEMENT_KEY, SOURCE_FILTERS_KEY))
            continue
```

**(A) New function** — after `perimeter_errors`:

```python
def source_filter_errors(filters) -> list:
    """Problems of a source_filters list: [{"name": non-empty str, unique, "keep": non-empty str}]; None = no filter"""
    if filters is None:
        return []
    if not isinstance(filters, list):
        return ["{} must be a list".format(SOURCE_FILTERS_KEY)]
    errors, names = [], set()
    for i, flt in enumerate(filters):
        name = flt.get("name") if isinstance(flt, dict) else None
        keep = flt.get("keep") if isinstance(flt, dict) else None
        if not isinstance(name, str) or not name.strip():
            errors.append("{}[{}]: 'name' is missing".format(SOURCE_FILTERS_KEY, i))
        elif name in names:
            errors.append("{}[{}]: name {!r} used twice".format(SOURCE_FILTERS_KEY, i, name))
        names.add(name)
        if not isinstance(keep, str) or not keep.strip():
            errors.append("{}[{}]: 'keep' (Spark SQL condition) is missing".format(SOURCE_FILTERS_KEY, i))
    return errors
```

**(B) New function** — after `list_runs`:

```python
def scope_perimeters(params: dict, scope: str) -> list:
    """Perimeters computed for a scope, None = all lines (first, unless the scope sets all_lines to false)
    e.g. scope_b: [None, "sain", "douteux"]; scope_a: ["cst", "non_cst"]"""
    block = params[SCOPES_KEY][scope]
    return ([None] if block.get(ALL_LINES_KEY, True) is not False else []) + list(block.get(PERIMETERS_KEY) or {})
```

**(B) `list_run_sets`** — replace its loop on the perimeters (`[None] + list(...)`) by:

```python
    return [(scope, version, perimeter)
            for scope, version in list_runs(params)
            for perimeter in scope_perimeters(params, scope)]
```

**(B) `resolve_run_params`** — right after `flat[LINE_FILTERS_KEY] = dict(block_p.get("filters") or {})`:

```python
    # Raw-value perimeter (scope_a CST / non-CST): the conditions, and whether the run keeps their complement
    if COMPLEMENT_KEY in block_p:
        flat["perimeter_filters"] = list(perimeters[block_p[COMPLEMENT_KEY]][SOURCE_FILTERS_KEY])
        flat["perimeter_negate"] = True
    else:
        flat["perimeter_filters"] = list(block_p.get(SOURCE_FILTERS_KEY) or [])
        flat["perimeter_negate"] = False
```

### 2.2 `flows/riskflow/pre_processing.py`

**(A) Import** — with the other imports:

```python
from flows.riskflow.params import source_filter_errors
```

**`DEFAULTS`** — add these keys (before `"line_filters": {}`):

```python
    # (A) business perimeter of the scope: [{"name", "keep": Spark SQL}], on the RAW partition; [] = no filter
    "source_filters": [],
    # (B) raw-value perimeter of the run (scope_a CST / non-CST), set by params.resolve_run_params;
    # perimeter_negate True keeps every OTHER line (non-CST), NULL included
    "perimeter_filters": [],
    "perimeter_negate": False,
```

**`resolve_config`** — right after `cfg["line_filters"] = resolve_line_filters(...)`, before `return cfg`:

```python
    errors = source_filter_errors(cfg["source_filters"])                                          # (A)
    errors += ["perimeter_filters: " + e for e in source_filter_errors(cfg["perimeter_filters"])]  # (B)
    if cfg["perimeter_negate"] and not cfg["perimeter_filters"]:                                   # (B)
        errors.append("perimeter_negate needs perimeter_filters")
    if errors:
        raise ValueError("riskflow: " + "; ".join(errors))
    cfg["source_filters"] = list(cfg["source_filters"] or [])
    cfg["perimeter_filters"] = list(cfg["perimeter_filters"] or [])
```

**New functions** — in the "Spark steps" section, e.g. after `_cache_put`:

```python
def apply_source_filters(df, filters, context):                                                    # (A)
    """Keep the lines for which every source filter is TRUE, in order; names the filter that fails"""
    for flt in filters:
        try:
            df = df.filter(F.expr(flt["keep"]))
        except Exception as exc:                       # ParseException, AnalysisException: say which filter
            raise ValueError("riskflow: source filter {!r} on {}: {}".format(flt["name"], context, exc)) from exc
    return df


def perimeter_condition(filters, negate=False):                                                    # (B)
    """IN when every condition is TRUE (NULL counts as FALSE); negate=True gives exactly the other lines"""
    inside = F.lit(True)
    for flt in filters:
        inside = inside & F.coalesce(F.expr(flt["keep"]), F.lit(False))
    return ~inside if negate else inside


def apply_perimeter_filters(df, filters, negate, context):                                         # (B)
    """Keep the lines of a raw-value perimeter (or of its complement)"""
    try:
        return df.filter(perimeter_condition(filters, negate))
    except Exception as exc:                           # ParseException, AnalysisException
        raise ValueError("riskflow: perimeter filters {} on {}: {}".format(
            [flt["name"] for flt in filters], context, exc)) from exc


def source_filter_report(df, filters, measures=None):                                              # (B)
    """Lines (and sums of measures) left after each filter, cumulative, in ONE Spark job:
    [{"step", "n_lines", <measure>}], first step "source" = the whole partition"""
    measures = list(measures or [])
    conditions = [F.lit(True)]
    for flt in filters:
        conditions.append(conditions[-1] & F.coalesce(F.expr(flt["keep"]), F.lit(False)))
    aggs = []
    for i, kept in enumerate(conditions):
        aggs.append(F.sum(F.when(kept, 1).otherwise(0)).alias("n{}".format(i)))
        aggs += [F.sum(F.when(kept, F.col(m).cast("double"))).alias("m{}_{}".format(i, j))
                 for j, m in enumerate(measures)]
    row = df.agg(*aggs).collect()[0]
    names = ["source"] + [flt["name"] for flt in filters]
    return [dict([("step", name), ("n_lines", row["n{}".format(i)] or 0)]
                 + [(m, row["m{}_{}".format(i, j)]) for j, m in enumerate(measures)])
            for i, name in enumerate(names)]
```

**`enrich_data_period_riskflow`** — right after `check_required_columns(...)` and BEFORE `df = _select_and_cast(df, cfg)`:

```python
    if cfg["source_filters"]:                                                                       # (A)
        # Before _select_and_cast: on the raw values, and the filter columns need not be in the registry
        df = apply_source_filters(df, cfg["source_filters"], "{} {}".format(table_path, pid))
    if cfg["perimeter_filters"]:                                                                    # (B)
        # Raw values too: the CST conditions, or every other line (non-CST)
        df = apply_perimeter_filters(df, cfg["perimeter_filters"], cfg["perimeter_negate"],
                                     "{} {}".format(table_path, pid))
        logger.info("riskflow: perimeter {} {}".format("NOT" if cfg["perimeter_negate"] else "",
                                                       [flt["name"] for flt in cfg["perimeter_filters"]]))
```

No change to `_cache_key`: it already reads every key of `DEFAULTS`, so CST and non-CST get different cache entries.

### 2.3 Recipe `compute_SP_agg`

**(B)** Replace the loop on the perimeters (`for perimeter in [None] + list(...):`) by:

```python
        for perimeter in ap.scope_perimeters(params, scope):
```

Check that the enrichment kwargs are built from `DEFAULTS` (then `perimeter_filters` / `perimeter_negate` are passed):

```python
    kwargs = {k: run[k] for k in pp.DEFAULTS if k in run}
```

Same two checks in every other recipe that builds runs (script A3 lists them).

### 2.4 Params file

**(B)** Add these two keys to the `scope_a` block of `parameters_folder/flows/riskflow_params.json`
(`scopes.scope_a`); nothing else changes in the file:

```json
{
  "all_lines": false,
  "perimeters": {
    "cst": {
      "label": "CST",
      "source_filters": [
        {
          "name": "F1 substitution inflow/outflow",
          "keep": "NOT (ind_substi_inflow_outflow <=> 'Y')"
        },
        {
          "name": "F2 classe expo and sous-type risque",
          "keep": "NOT (cd_classe_expo <=> 'Dduct_EL-P') AND (cd_sous_type_risque IN ('SR_CC', 'SR_AAR', 'SR_CVA', 'SR_EQ') OR ((cd_sous_type_risque <=> 'SR_TITRI') AND (trim(ind_ven_csv) IN ('0') OR ind_ven_csv IS NULL) AND (trim(ind_transfert_risque) IN ('1', '2') OR ind_transfert_risque IS NULL)))"
        },
        {
          "name": "F3 transfert de risque RCCB4 / TITB4",
          "keep": "NOT (((cd_type_fichier_encours <=> 'RCCB4') AND (ind_transfert_risque IN ('1', '2') AND ind_transfert_risque IS NOT NULL)) OR ((cd_type_fichier_encours <=> 'TITB4') AND NOT (cd_uds_source_detail <=> 'MOD_SAISIE') AND (cd_sous_type_risque <=> 'SR_CC') AND (ind_transfert_risque IN ('1', '2') AND ind_transfert_risque IS NOT NULL)))"
        },
        {
          "name": "F4 titrisation, CVA, EQ, deductions",
          "keep": "NOT ((cd_sous_type_risque IN ('SR_TITRI', 'SR_CVA', 'SR_EQ') OR cd_sous_type_risque IS NULL) OR cd_classe_expo IN ('Dduct_EL-P', 'B_EQ'))"
        },
        {
          "name": "F5 extra filter RMSEC4",
          "keep": "NOT (cd_type_fichier_encours <=> 'RMSEC4')"
        }
      ]
    },
    "non_cst": {
      "label": "non-CST",
      "complement_of": "cst"
    }
  }
}
```

## 3. Test and deploy (DEV, then PROD)

Scripts A1–A4 are in the appendix (click to open). Run every DSS notebook with the PySpark kernel and the code
environment of the flow.

| # | Step | How | Expected |
|---|---|---|---|
| 0 | Backup | copy `params.py`, `pre_processing.py`, the params file and the code of `compute_SP_agg`; in a notebook paste A4 and call `snapshot()`; copy one scope_b partition of `SP_agg` and `SP_top_seg` | dataset `SP_agg_scope_a_before` created |
| 1 | Pure test, anywhere | save A1 as `test_scope_a_filters_sqlite.py` next to a `config/riskflow_scope_a_perimeters.json` holding the JSON of 2.4, run `python -m unittest test_scope_a_filters_sqlite -v` (adapt the config path in the script if needed) | `Ran 6 tests ... OK`: CST = rows 1, 5, 7, 9; 12 → 4 lines; EAD 780 → 220 |
| 2 | Library | add the blocks of 2.1 and 2.2 to the project library | the library imports without error |
| 3 | Recipes | paste A3 in a notebook and run it; apply 2.3 to every recipe it flags | every recipe that builds runs shows `uses scope_perimeters / list_run_sets (OK)` and none `hardcoded all-lines run` |
| 4 | Params | add the JSON of 2.4 to the scope_a block. **No build between steps 4 and 7** | the params validate (recipes start without "riskflow params:" error) |
| 5 | Filters on real data | paste A2, set `PARTITIONS` (one per version, plus the oldest period), run | `CST + non-CST ... -> OK` and `CST cd_sous_type_risque = ['SR_AAR', 'SR_CC'] -> OK` for every partition |
| 6 | Business validation | send the `= CST` lines, EAD, RWA per partition to the business owner | written OK |
| 7 | Build scope_a | `SP_agg` for every period of both scope_a runs, then `SP_toplines_cumul`, `SP_agg_focus_model`, `SP_anomalies`, display recipe, for the current `period_run` | builds green; `SP_agg` logs `perimeter  [...]` and `perimeter NOT [...]`; about twice the read time of scope_a |
| 8 | Reconciliation | A4, call `check()` | runs end with `_cst` / `_non_cst` only, then `RECONCILIATION OK` |
| 9 | scope_b unchanged | rebuild one scope_b partition, compare with the copy of step 0 | identical |
| 10 | Outputs | SQL below | only `_cst` / `_non_cst` ids; `perimeters_list` = `CST` / `non-CST`, no NULL |
| 11 | Dashboard | perimeter selector CST / non-CST for scope_a; older `period_run` display partitions still hold scope_a rows with a NULL perimeter: rebuild them or filter them in the dashboard | agreed with the dashboard developer |
| 12 | PROD | steps 0–11 again, after the DEV validation and the business owner's OK | — |

```sql
-- step 10
SELECT id_set_parameters_clone, COUNT(*) FROM SP_agg WHERE scope_clone = 'scope_a' GROUP BY 1;
SELECT perimeters_list, version_clone, COUNT(*) FROM SP_top_seg WHERE id_set_parameters_clone = 'scope_a' GROUP BY 1, 2;
```

**Rollback**: restore the files of step 0 (library, params, recipe code) and rebuild the scope_a partitions.

## Appendix — scripts

<details>
<summary><b>A1 — pure test of the filters (SQLite, runs anywhere)</b></summary>

```python
# Pure check of the business owner's scope_a filters (config/riskflow_scope_a_perimeters.json) without Spark: the Spark SQL
# conditions are run in SQLite on the same 12 rows as tests/test_riskflow_source_filters.py.
# Only translation: Spark null-safe equality "a <=> b" is SQLite "a IS b"; NOT / IN / IS NULL / trim are the same.
# CST     = every filter TRUE (NULL counts as FALSE), as pre_processing.perimeter_condition(filters)
# non-CST = NOT CST, as pre_processing.perimeter_condition(filters, negate=True)
# Run anywhere:  python -m unittest tests.test_scope_a_filters_sqlite -v
import json
import os
import sqlite3
import unittest

HERE = os.path.dirname(__file__)
CONFIG = json.load(open(os.path.join(HERE, "..", "config", "riskflow_scope_a_perimeters.json")))
FILTERS = CONFIG["perimeters"]["cst"]["source_filters"]
COLS = ["id", "ind_substi_inflow_outflow", "cd_classe_expo", "cd_sous_type_risque", "ind_ven_csv",
        "ind_transfert_risque", "cd_type_fichier_encours", "cd_uds_source_detail", "mt_cal_ead_tot"]
ROWS = [
    (1, None, "X", "SR_CC", None, None, "X", None),              # kept
    (2, "Y", "X", "SR_CC", None, None, "X", None),               # F1 substitution
    (3, None, None, "SR_CC", None, None, "X", None),             # F4: NULL classe expo -> NULL -> not CST
    (4, None, "X", "SR_TITRI", "0", None, "X", None),            # kept by F2, dropped by F4
    (5, None, "X", "SR_AAR", None, None, "X", None),             # kept
    (6, None, "X", "SR_CC", None, "1", "RCCB4", None),           # F3 RCCB4 + transfert
    (7, None, "X", "SR_CC", None, " 1", "RCCB4", None),          # kept: F3 does not trim
    (8, None, "X", "SR_CC", None, "2", "TITB4", "X"),            # F3 TITB4 + SR_CC + transfert
    (9, None, "X", "SR_CC", None, "2", "TITB4", "MOD_SAISIE"),   # kept: MOD_SAISIE
    (10, None, "X", "SR_CC", None, None, "RMSEC4", None),        # F5
    (11, None, "B_EQ", "SR_CC", None, None, "X", None),          # F4 B_EQ
    (12, None, "X", None, None, None, "X", None),                # F2: NULL sous-type -> NULL -> not CST
]
CST_IDS, NON_CST_IDS = [1, 5, 7, 9], [2, 3, 4, 6, 8, 10, 11, 12]


def sqlite(expr):
    return expr.replace("<=>", "IS")


class ScopeAFiltersSqliteTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.db = sqlite3.connect(":memory:")
        cls.db.execute("CREATE TABLE src ({})".format(", ".join(COLS)))
        cls.db.executemany("INSERT INTO src VALUES ({})".format(", ".join("?" * len(COLS))),
                           [r + (10.0 * r[0],) for r in ROWS])                  # EAD = 10 x id

    def ids(self, where):
        return [r[0] for r in self.db.execute("SELECT id FROM src WHERE {} ORDER BY id".format(where))]

    def cst_condition(self):
        return " AND ".join("COALESCE(({}), 0)".format(sqlite(f["keep"])) for f in FILTERS)

    def test_five_filters_in_order(self):
        self.assertEqual([f["name"][:2] for f in FILTERS], ["F1", "F2", "F3", "F4", "F5"])

    def test_cst(self):
        self.assertEqual(self.ids(self.cst_condition()), CST_IDS)

    def test_non_cst_is_every_other_line(self):
        self.assertEqual(self.ids("NOT ({})".format(self.cst_condition())), NON_CST_IDS)
        self.assertEqual(sorted(CST_IDS + NON_CST_IDS), list(range(1, 13)))       # nothing lost, nothing twice

    def test_cumulative_report(self):
        """Same numbers as source_filter_report: lines and EAD after each filter"""
        counts, eads, cond = [], [], "1"
        for f in [None] + FILTERS:
            if f:
                cond += " AND COALESCE(({}), 0)".format(sqlite(f["keep"]))
            n, ead = self.db.execute("SELECT COUNT(*), SUM(mt_cal_ead_tot) FROM src WHERE " + cond).fetchone()
            counts.append(n)
            eads.append(ead)
        self.assertEqual(counts, [12, 11, 10, 8, 5, 4])
        self.assertEqual((eads[0], eads[-1]), (780.0, 220.0))

    def test_cst_only_sr_cc_and_sr_aar(self):
        """the business owner 2026-12-04: CST holds only SR_CC and SR_AAR"""
        values = {r[0] for r in self.db.execute(
            "SELECT DISTINCT cd_sous_type_risque FROM src WHERE " + self.cst_condition())}
        self.assertEqual(values, {"SR_CC", "SR_AAR"})

    def test_config(self):
        self.assertIs(CONFIG["all_lines"], False)
        self.assertEqual(CONFIG["perimeters"]["non_cst"], {"label": "non-CST", "complement_of": "cst"})


if __name__ == "__main__":
    unittest.main()
```

</details>

<details>
<summary><b>A2 — DSS notebook: the filters on real partitions</b></summary>

```python
# DSS notebook (PySpark): check the scope_a perimeters before rebuilding the scope_a history
#   CST     = lines for which the business owner's BUSINESS_FILTER_1..5 are all TRUE, on the RAW source
#   non-CST = every other line (NULL conditions included)
#   For each partition: lines and EAD / RWA after each filter (cumulative), then CST, non-CST and their sum, which
#   must equal the whole partition. Run it on each version of the runs (v2x1 and v3x1): a filter that uses a column
#   absent from a version fails here, with its name, instead of failing in SP_agg
import json

import dataiku
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flows.riskflow import params as ap
from flows.riskflow import pre_processing as pp

CONFIG_FOLDER, PARAMS_PATH = "parameters_folder", "flows/riskflow_params.json"
TABLE_PATH = "facility_lines"
SCOPE, CST, NON_CST = "scope_a", "cst", "non_cst"
PARTITIONS = ["2026q2|v3x1", "2026q2|v2x1"]            # dt_closing|uds_version, one per version to check
MEASURES = ["mt_cal_ead_tot", "mt_cal_rwa_tot"]

spark = SparkSession.builder.getOrCreate()
with dataiku.Folder(CONFIG_FOLDER).get_download_stream(PARAMS_PATH) as stream:
    params = json.load(stream)
ap.validate_params(params)
version = params[ap.SCOPES_KEY][SCOPE][ap.RUNS_KEY][0]["uds_version"]
cst = ap.resolve_run_params(params, SCOPE, version, CST)
non_cst = ap.resolve_run_params(params, SCOPE, version, NON_CST)
filters = cst["perimeter_filters"]
print("{}: runs {}; CST filters {}".format(SCOPE, ap.scope_perimeters(params, SCOPE), [f["name"] for f in filters]))


def totals(df, label, pid):
    row = df.agg(*[F.count(F.lit(1)).alias("n_lines")] +
                 [F.sum(F.col(m).cast("double")).alias(m) for m in MEASURES]).collect()[0]
    return dict(row.asDict(), partition=pid, step=label)


rows = []
for pid in PARTITIONS:
    raw = pp._read_partition(spark, TABLE_PATH, pid)
    in_cst = pp.apply_perimeter_filters(raw, filters, cst["perimeter_negate"], pid)        # fails fast
    out_cst = pp.apply_perimeter_filters(raw, filters, non_cst["perimeter_negate"], pid)
    rows += [dict(r, partition=pid) for r in pp.source_filter_report(raw, filters, MEASURES)]  # step by step
    rows += [totals(in_cst, "= CST", pid), totals(out_cst, "= non-CST", pid)]

report = pd.DataFrame(rows)[["partition", "step", "n_lines"] + MEASURES]
pd.set_option("display.width", 200)
pd.set_option("display.float_format", "{:,.2f}".format)
print(report.to_string(index=False))

# CST + non-CST must give back the whole partition: no line lost, none counted twice
for pid, part in report.groupby("partition"):
    whole = part[part["step"] == "source"].iloc[0]
    split = part[part["step"].isin(["= CST", "= non-CST"])][["n_lines"] + MEASURES].sum()
    print("{}: source {:,} lines, CST + non-CST {:,} lines -> {}".format(
        pid, whole["n_lines"], int(split["n_lines"]), "OK" if whole["n_lines"] == split["n_lines"] else "MISMATCH"))

# the business owner (2026-12-04): CST holds only SR_CC and SR_AAR, all five filters kept for alignment
for pid in PARTITIONS:
    raw = pp._read_partition(spark, TABLE_PATH, pid)
    in_cst = pp.apply_perimeter_filters(raw, filters, False, pid)
    values = sorted(r[0] for r in in_cst.select("cd_sous_type_risque").distinct().collect())
    print("{}: CST cd_sous_type_risque = {} -> {}".format(
        pid, values, "OK" if set(values) <= {"SR_CC", "SR_AAR"} else "UNEXPECTED VALUES"))
# Compare the "= CST" line of each partition with the business owner's figures (lines, EAD) before rebuilding the history
```

</details>

<details>
<summary><b>A3 — DSS notebook: recipes that build runs</b></summary>

```python
# DSS notebook: list every code recipe of the project that builds RiskFlow runs, to make sure all of them use
# ap.scope_perimeters / ap.list_run_sets (scope_a has no run on all lines any more). A recipe that writes
# "[None] +" or iterates the perimeters itself would still compute riskflow_scope_a_<version> on all lines.
import re

import dataiku

PATTERNS = {
    "hardcoded all-lines run": r"\[None\]\s*\+",
    "own loop on perimeters": r"PERIMETERS_KEY|\[\s*[\"']perimeters[\"']\s*\]",
    "uses scope_perimeters / list_run_sets (OK)": r"scope_perimeters|list_run_sets",
    "builds runs": r"resolve_run_params|id_set_params\(",
    "calls the enrichment": r"enrich_data_period_riskflow|prepare_top_lines|prepare_agg",
    "kwargs from pp.DEFAULTS (OK)": r"\bDEFAULTS\b",
    "passes perimeter_filters (OK)": r"perimeter_filters",
}

project = dataiku.api_client().get_default_project()
for item in project.list_recipes():
    name = item["name"] if isinstance(item, dict) else item.name
    recipe = project.get_recipe(name)
    try:
        code = recipe.get_settings().get_code()
    except Exception:
        continue                                       # visual recipe
    hits = {label: len(re.findall(p, code or "")) for label, p in PATTERNS.items()}
    if any(hits.values()):
        print("{:45s} {}".format(name, {k: v for k, v in hits.items() if v}))
# Expected after the change: every recipe with "builds runs" also shows "uses scope_perimeters / list_run_sets";
# every recipe that "calls the enrichment" shows "kwargs from pp.DEFAULTS" or "passes perimeter_filters";
# none shows "hardcoded all-lines run" or "own loop on perimeters".
```

</details>

<details>
<summary><b>A4 — DSS notebook: snapshot before / reconciliation after</b></summary>

```python
# DSS notebook (pandas): after the scope_a rebuild, SP_agg CST + SP_agg non-CST must give back the scope_a SP_agg on all
# lines computed BEFORE the change, segment by segment, for every additive aggregate.
#   Before the deployment: copy the scope_a SP_agg partitions to the dataset SP_agg_scope_a_before (step 0 of the
#   install guide, cell "SNAPSHOT" below). After the rebuild: run the cell "CHECK".
# Additive aggregates only: counts and sums (seg_agg1..4, t_agg1 count, t_agg4 sum). t_agg5 (weighted average) is
# not additive (and NULL when |sum of weights| <= 1), so it is not part of the identity.
# Lines without approach are dropped after the perimeter split, in both runs: the identity holds exactly.
import dataiku
import numpy as np
import pandas as pd

SCOPE = "scope_a"
KEY = ["seg_axes", "seg_axes_value", "t_variable_clone", "period_clone", "uds_version_clone"]
ADDITIVE = ["seg_agg1", "seg_agg2", "seg_agg3", "seg_agg4", "t_agg1", "t_agg4"]
RTOL, ATOL = 1e-9, 1e-6


def version_of(id_set):
    """riskflow_scope_a_v3x1 / riskflow_scope_a_v3x1_cst / riskflow_scope_a_v3x1_non_cst -> v3x1"""
    return id_set.split("_")[2]


# ---- SNAPSHOT (before deploying) -------------------------------------------------------------------------------
def snapshot():
    df = dataiku.Dataset("SP_agg").get_dataframe()
    df = df[df["scope_clone"] == SCOPE]
    dataiku.Dataset("SP_agg_scope_a_before").write_with_schema(df)
    print("snapshot: {} rows, runs {}".format(len(df), sorted(df["id_set_parameters_clone"].unique())))


# ---- CHECK (after the rebuild) ---------------------------------------------------------------------------------
def check():
    before = dataiku.Dataset("SP_agg_scope_a_before").get_dataframe()
    after = dataiku.Dataset("SP_agg").get_dataframe()
    after = after[after["scope_clone"] == SCOPE]
    runs = sorted(after["id_set_parameters_clone"].unique())
    print("after: runs {}".format(runs))
    assert all(r.endswith(("_cst", "_non_cst")) for r in runs), "a scope_a run on all lines is still written"
    cols = [c for c in ADDITIVE if c in before.columns and c in after.columns]
    split = after.groupby(KEY, dropna=False)[cols].sum(min_count=1).reset_index()
    old = before.groupby(KEY, dropna=False)[cols].sum(min_count=1).reset_index()
    m = old.merge(split, on=KEY, how="outer", suffixes=("_before", "_split"), indicator=True)
    report = {"segments_before": len(old), "segments_after": len(split),
              "only_before": int((m["_merge"] == "left_only").sum()),
              "only_after": int((m["_merge"] == "right_only").sum())}
    both = m[m["_merge"] == "both"]
    for c in cols:
        a, b = both[c + "_before"].astype(float).fillna(0), both[c + "_split"].astype(float).fillna(0)
        report[c] = int((~np.isclose(a, b, rtol=RTOL, atol=ATOL)).sum())
    print(report)
    # every segment of "before" must be found in CST + non-CST with the same counts and sums, and no new segment
    ok = report["only_before"] == 0 and report["only_after"] == 0 and all(report[c] == 0 for c in cols)
    print("RECONCILIATION", "OK" if ok else "MISMATCH")
    if not ok:
        bad = m[(m["_merge"] != "both") | ~np.isclose(m["seg_agg2_before"].astype(float).fillna(0),
                                                       m["seg_agg2_split"].astype(float).fillna(0))]
        print(bad[KEY + ["_merge", "seg_agg2_before", "seg_agg2_split"]].head(20).to_string())
    target = sorted(after["t_variable_clone"].unique())[0]
    print("Lines (seg_agg1 of {}) and EAD per run, entity axes:".format(target))
    print(after[(after["seg_axes"] == "entity") & (after["t_variable_clone"] == target)].groupby(
        ["uds_version_clone", "period_clone", "id_set_parameters_clone"])[["seg_agg1", "seg_agg2"]].sum().to_string())


# snapshot()      # step 0, before deploying
# check()         # step 8, after the rebuild
```

</details>

