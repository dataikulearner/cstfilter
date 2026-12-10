# RiskFlow — scope_a perimeters CST / non-CST

Status: code ready, tested off-DSS (pure Python + SQLite), Spark tests and notebooks to run on DSS DEV.
Scope of the change: **scope_a only**. scope_b, the core and the other flows are unchanged.

## 1. Requirement (the business owner, confirmed 2026-12-04)

- scope_a is split into two perimeters, shown in the dashboard column `perimeters_list`:
  - **CST** = the lines for which the business owner's five filters BUSINESS_FILTER_1..5 are all TRUE;
  - **non-CST** = every other line.
- scope_a keeps **no run on all lines**: `perimeters_list` is never NULL for scope_a.
- CST must contain only `cd_sous_type_risque` ∈ {SR_CC, SR_AAR}. All five filters are kept anyway, so that the
  logic stays aligned with the business owner's.

## 2. Design

### Decisions

| Decision | Reason |
|---|---|
| CST / non-CST are **perimeters computed as runs**, the same mechanism as scope_b Sain / Douteux | SP_agg → focus → anomalies → display already handle several runs per scope (id `riskflow_<scope>_<version>_<perimeter>`); nothing to change downstream |
| Filters written as **Spark SQL on RAW values**, before any cleaning | the business owner's conditions use columns outside the column registry, and compare raw codes (`' 1'` is not `'1'`) |
| non-CST = **`NOT coalesce(cond, false)`** of the same filters (`complement_of`) | CST + non-CST = the whole partition, NULL conditions included (a NULL goes to non-CST): no line lost, none counted twice |
| `all_lines: false` on scope_a | no third run on all lines |
| Filters stored in the params file, not in code | the business owner can change a condition without a code change |

### Architecture

```
parameters_folder/flows/riskflow_params.json
  scopes.scope_a = { ..., "all_lines": false,
                  "perimeters": { "cst":     {"label": "CST", "source_filters": [F1..F5]},
                                  "non_cst": {"label": "non-CST", "complement_of": "cst"} } }
        │
        ▼  flows/riskflow/params.py (library)
  scope_perimeters(scope_a) = ["cst", "non_cst"]            scope_b: [None, "sain", "douteux"] (unchanged)
  resolve_run_params(scope_a, v3x1, cst)     -> perimeter_filters = F1..F5, perimeter_negate = False
  resolve_run_params(scope_a, v3x1, non_cst) -> perimeter_filters = F1..F5, perimeter_negate = True
        │
        ▼  recipe compute_SP_agg (and every recipe that builds runs): for perimeter in ap.scope_perimeters(...)
        │
        ▼  flows/riskflow/pre_processing.py  enrich_data_period_riskflow(**run)
  1 read partition facility_lines "2026q2|v3x1"      2 check required columns
  3 scope source_filters (none for scope_a)              4 PERIMETER: filter(perimeter_condition(F1..F5, negate))
  5 select + cast registry columns                    6 exclude lines without approach
  7 line_filters (scope_b Sain / Douteux)                8 derived axes / measures, entity, NULL axes, uds_version
        │
        ▼
  SP_agg rows: id_set_parameters_clone = riskflow_scope_a_v3x1_cst / riskflow_scope_a_v3x1_non_cst
        │
        ▼  focus model, anomalies (per id_set_parameters_clone), compute_SP_display (labels from list_run_sets)
  SP_top_seg / SP_display_seg / SP_display_toplines:
     id_set_parameters_clone = scope_a, version_clone = latest | NULL, perimeters_list = "CST" | "non-CST"
```

### Run ids before / after

| | Before | After |
|---|---|---|
| scope_a v2x1 | `riskflow_scope_a_v2x1` | `riskflow_scope_a_v2x1_cst`, `riskflow_scope_a_v2x1_non_cst` |
| scope_a v3x1 | `riskflow_scope_a_v3x1` | `riskflow_scope_a_v3x1_cst`, `riskflow_scope_a_v3x1_non_cst` |
| scope_b | `riskflow_scope_b_latest`, `_sain`, `_douteux` | unchanged |

## 3. Implementation

| File | Change |
|---|---|
| `flows/riskflow/params.py` (library) | `ALL_LINES_KEY`, perimeter definitions `filters` / `source_filters` / `complement_of` (exactly one), validation of every problem at once, `scope_perimeters()`, `list_run_sets()` uses it, `resolve_run_params()` sets `perimeter_filters` / `perimeter_negate` |
| `flows/riskflow/pre_processing.py` (library) | `DEFAULTS` `perimeter_filters` / `perimeter_negate`, `perimeter_condition()`, `apply_perimeter_filters()`, `source_filter_report()`; step 4 of the enrichment |
| recipe `compute_SP_agg` (DSS) | one line: `for perimeter in ap.scope_perimeters(params, scope):` instead of `[None] + list(perimeters)` |
| other recipes that build runs (DSS) | same line if they loop on perimeters themselves (see install step 3) |
| `riskflow_params.json` (parameters_folder) | merge `config/riskflow_scope_a_perimeters.json` into the `scope_a` block |

Key code (pre_processing.py):

```python
def perimeter_condition(filters, negate=False):
    """IN when every condition is TRUE (NULL counts as FALSE); negate gives exactly the other lines"""
    inside = F.lit(True)
    for flt in filters:
        inside = inside & F.coalesce(F.expr(flt["keep"]), F.lit(False))
    return ~inside if negate else inside

# enrich_data_period_riskflow, right after the partition read and the column check:
if cfg["perimeter_filters"]:
    df = apply_perimeter_filters(df, cfg["perimeter_filters"], cfg["perimeter_negate"], context)
```

the business owner's filters (Spark SQL, `<=>` = null-safe equality), in `config/riskflow_scope_a_perimeters.json`:

| Filter | Keeps the line when |
|---|---|
| F1 substitution | `NOT (ind_substi_inflow_outflow <=> 'Y')` |
| F2 classe expo / sous-type | not `Dduct_EL-P`, and sous-type SR_CC / SR_AAR / SR_CVA / SR_EQ, or SR_TITRI with `ind_ven_csv` 0 or NULL and transfert 1 / 2 or NULL |
| F3 transfert de risque | not (RCCB4 with transfert 1 / 2) and not (TITB4, not MOD_SAISIE, SR_CC, transfert 1 / 2) |
| F4 titrisation, CVA, EQ | not SR_TITRI / SR_CVA / SR_EQ / NULL sous-type, not `Dduct_EL-P` / `B_EQ` |
| F5 RMSEC4 | `NOT (cd_type_fichier_encours <=> 'RMSEC4')` |

Net effect: F2 then F4 leave only SR_CC and SR_AAR in CST (the business owner's confirmation).

## 4. Tests

| Test | Where | What it proves | Expected |
|---|---|---|---|
| `tests/test_riskflow_params.py` (13) | anywhere | perimeter validation, `scope_perimeters`, CST / complement resolution | OK |
| `tests/test_scope_a_runs.py` (5) | anywhere | merged params valid; scope_a ids `_cst` / `_non_cst`; labels CST / non-CST; scope_b ids, labels and filters unchanged | OK |
| `tests/test_scope_a_filters_sqlite.py` (6) | anywhere | the JSON filters themselves on 12 crafted rows: CST = 1, 5, 7, 9; non-CST = the 8 others; cumulative 12 → 11 → 10 → 8 → 5 → 4 lines, EAD 780 → 220; CST ⊆ {SR_CC, SR_AAR} | OK |
| `tests/test_riskflow_source_filters.py` | DSS (Spark) | same rows through `apply_perimeter_filters` / `source_filter_report` | same numbers |
| `tests/test_riskflow_line_filters.py` | DSS (Spark) | scope_b line filters unchanged | OK |
| `rag/check_source_filters.py` | DSS notebook | real partitions v2x1 / v3x1: lines, EAD, RWA after each filter; CST + non-CST = partition; CST sous-types | `OK` twice per partition |
| `rag/find_perimeter_loops.py` | DSS notebook | every recipe that builds runs uses `scope_perimeters` / `list_run_sets` | no "hardcoded all-lines run" |
| `rag/check_scope_a_spagg_reconciliation.py` | DSS notebook | after the rebuild: SP_agg CST + non-CST = scope_a SP_agg before, per segment, for every count and sum | `RECONCILIATION OK` |
| `tools/parity_check.py` | DSS notebook | scope_b outputs before / after identical | `OK: True` |

Off DSS (here): 24 pure tests OK. Spark tests and notebooks: to run on DEV.

## 5. Installation (DEV, then PROD)

0. **Backup and snapshot**
   - copy `flows/riskflow/params.py`, `flows/riskflow/pre_processing.py`, `riskflow_params.json` and the code of
     `compute_SP_agg` (and of any recipe found at step 3);
   - run `snapshot()` of `rag/check_scope_a_spagg_reconciliation.py` → dataset `SP_agg_scope_a_before`;
   - keep a copy of one scope_b partition of `SP_agg` and `SP_top_seg` for the scope_b parity.
1. **Library**: replace `flows/riskflow/params.py` and `flows/riskflow/pre_processing.py` in the project library.
   scope_b is unaffected: no perimeter filter on scope_b, `scope_perimeters(scope_b)` = `[None, sain, douteux]`.
2. **Unit tests** in a DSS notebook (Spark code env): `test_riskflow_params`, `test_scope_a_runs`,
   `test_scope_a_filters_sqlite`, `test_riskflow_source_filters`, `test_riskflow_line_filters` → all OK.
3. **Recipes**: run `rag/find_perimeter_loops.py`. Expected recipes building runs: `compute_SP_agg`,
   `SP_toplines_cumul`, `compute_SP_display`. For each one flagged "hardcoded all-lines run" or "own loop on
   perimeters": replace the loop by `for perimeter in ap.scope_perimeters(params, scope):` (or use
   `ap.list_run_sets(params)`). Check also how the recipe builds the kwargs of the enrichment: `compute_SP_agg` takes
   `{k: run[k] for k in pp.DEFAULTS if k in run}`, so `perimeter_filters` / `perimeter_negate` reach it; a recipe
   that lists the kwargs by hand must add these two keys, otherwise CST and non-CST both get all the lines.
   `compute_SP_display` must build its labels from `ap.list_run_sets` (an unknown run id makes it fail with
   "Unknown id_set_parameters_clone", which is the expected safety net).
4. **Params**: merge `config/riskflow_scope_a_perimeters.json` into `scopes.scope_a` of
   `parameters_folder/flows/riskflow_params.json` (keys `all_lines` and `perimeters`). No build between 4 and 7.
5. **Check the filters on real data**: `rag/check_source_filters.py` on `2026q2|v3x1` and `2026q2|v2x1`
   (and the oldest period of `periods_str`: a column missing in an old partition fails here with the filter name).
   Expected: "CST + non-CST … OK" and "CST cd_sous_type_risque = ['SR_AAR', 'SR_CC'] -> OK".
6. **the business owner validation**: send him the "= CST" lines, EAD and RWA per partition; continue only with his OK.
7. **Rebuild scope_a** (scenario or explicit partitions): `SP_agg` for every period of the scope_a runs (v2x1 and v3x1),
   then `SP_toplines_cumul`, `SP_agg_focus_model`, `SP_anomalies`, `compute_SP_display` for the current
   `period_run`. scope_a reads each partition twice (CST, non-CST): expect about twice the read time of scope_a SP_agg.
8. **Reconciliation**: `check()` of `rag/check_scope_a_spagg_reconciliation.py` → `RECONCILIATION OK`.
9. **scope_b non-regression**: rebuild one scope_b partition, `tools/parity_check.py` against the copy of step 0 → equal.
10. **Outputs**: in `SP_top_seg` / `SP_display_seg` / `SP_display_toplines` for scope_a: `perimeters_list` ∈
    {CST, non-CST}, no NULL; `version_clone` = latest on the newest version of each quarter; no row with
    `riskflow_scope_a_v3x1` (all lines).
11. **Dashboard (the dashboard developer)**: scope_a now has a perimeter selector CST / non-CST and no "all lines" view.
    Display partitions of older `period_run` still hold the old scope_a rows (NULL perimeter): rebuild them, or
    filter them out in Tableau.
12. **PROD**: same steps 0–11 after the DEV validation and the business owner's OK.

### Rollback

Restore the files of step 0 (library, params, recipe code), rebuild the scope_a partitions. scope_b is not touched.

## 6. Points still open

- Code of the DSS recipes `SP_toplines_cumul` and `compute_SP_display` not seen: step 3 decides whether they need
  the one-line change.
- Display history of older `period_run` (step 11): rebuild or Tableau filter, to agree with the dashboard developer.

## 7. Changes to apply — new code only

Add these blocks to the files already deployed (the version with the scope_b Sain / Douteux perimeters).
Module path in this repository: `flows.riskflow`; use the module name of your project.
Blocks marked **(A)** belong to the scope-level `source_filters`: if `source_filter_errors` and
`apply_source_filters` already exist in your copy, skip them. Blocks marked **(B)** are the CST / non-CST perimeters.

### 7.1 `flows/riskflow/params.py`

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

### 7.2 `flows/riskflow/pre_processing.py`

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

### 7.3 Recipe `compute_SP_agg`

**(B)** Replace the loop on the perimeters (`for perimeter in [None] + list(...):`) by:

```python
        for perimeter in ap.scope_perimeters(params, scope):
```

Check that the enrichment kwargs are built from `DEFAULTS` (then `perimeter_filters` / `perimeter_negate` are passed):

```python
    kwargs = {k: run[k] for k in pp.DEFAULTS if k in run}
```

Same two checks in every other recipe that builds runs (`rag/find_perimeter_loops.py` lists them).

### 7.4 Params file

**(B)** Merge `config/riskflow_scope_a_perimeters.json` into `scopes.scope_a` of the params file: keys `all_lines` and
`perimeters` (the five `source_filters` of CST, and `non_cst` = `complement_of: cst`).

### 7.5 New files (copy as they are)

| File | Role |
|---|---|
| `config/riskflow_scope_a_perimeters.json` | CST filters and non-CST complement |
| `tests/test_scope_a_runs.py`, `tests/test_scope_a_filters_sqlite.py` | pure tests (run anywhere) |
| `tests/test_riskflow_source_filters.py` | Spark tests of the filters |
| `rag/check_source_filters.py` | notebook: filters on real partitions |
| `rag/find_perimeter_loops.py` | notebook: recipes to update |
| `rag/check_scope_a_spagg_reconciliation.py` | notebook: CST + non-CST = before |
| `rag/run_tests.py` | notebook: runs the unit tests on DSS |

## 8. How to test and run

### 8.1 On a laptop (pure tests, no Spark needed)

```bash
git clone https://github.com/dataikulearner/cstfilter && cd cstfilter
python -m unittest tests.test_riskflow_params tests.test_scope_a_runs tests.test_scope_a_filters_sqlite -v
```

Expected: `Ran 24 tests ... OK`. These check the params logic and the JSON filters themselves (run in SQLite).

Spark tests too (needs Java 8/11/17 and `pip install "pyspark==3.5.*"`):

```bash
python -m unittest discover -s tests -p "test_*.py" -v
```

Expected: every test OK. Without pyspark, the two Spark modules fail on `import pyspark`: that is not a code error.

### 8.2 On DSS DEV (unit tests, before touching the flow)

1. Project library (Lib > Python): add `tests/` (with an empty `__init__.py`) and `config/riskflow_scope_a_perimeters.json`
   next to `flows/`. The library files `flows/riskflow/params.py` and `pre_processing.py` must already contain the
   changes of section 7.
2. New Python notebook, PySpark kernel, code environment of the flow. Paste `rag/run_tests.py` and run it.
3. Expected last line: `RESULT: OK - 40 run, 0 failures, 0 errors, 0 skipped` (24 pure + 16 Spark tests).
   A failure names the test and the assertion: fix before going further.

### 8.3 On DSS DEV (real data, in this order)

| # | When | Notebook / action | Expected output |
|---|---|---|---|
| 1 | before any change | `rag/check_scope_a_spagg_reconciliation.py`, call `snapshot()` | `snapshot: N rows, runs [..._v2x1, ..._v3x1]`; dataset `SP_agg_scope_a_before` created |
| 2 | after the library update | `rag/run_tests.py` (8.2) | `RESULT: OK` |
| 3 | after the library update | `rag/find_perimeter_loops.py` | every recipe that builds runs shows `uses scope_perimeters / list_run_sets (OK)`; none shows `hardcoded all-lines run` |
| 4 | after merging the params (7.4) | `rag/check_source_filters.py` (set `PARTITIONS` to the partitions to check) | table of lines / EAD / RWA per filter, then `CST + non-CST ... -> OK` and `CST cd_sous_type_risque = ['SR_AAR', 'SR_CC'] -> OK` for each partition |
| 5 | | send the `= CST` lines and EAD to the business owner | written OK before step 6 |
| 6 | | build the flow for scope_a (8.4) | builds green |
| 7 | after the build | `rag/check_scope_a_spagg_reconciliation.py`, call `check()` | runs end with `_cst` / `_non_cst` only, then `RECONCILIATION OK` |
| 8 | after the build | rebuild one scope_b partition, compare with the previous output | identical (scope_b is not changed) |

### 8.4 Running the flow

Build, for scope_a and the current `period_run`, in this order (a scenario with these build steps, or a recursive
build of the last dataset):

1. `SP_agg`: every `period` partition of the scope_a runs (all periods of `periods_str`, both versions);
2. `SP_toplines_cumul`;
3. `SP_agg_focus_model`;
4. `SP_anomalies`;
5. display recipe: `SP_top_seg`, `SP_display_seg`, `SP_display_toplines`.

Checks on the outputs (Explore or a SQL notebook):

```sql
-- runs written for scope_a: only the CST / non-CST ids
SELECT id_set_parameters_clone, COUNT(*) FROM SP_agg WHERE scope_clone = 'scope_a' GROUP BY 1;
-- display: perimeters_list never NULL for scope_a, two values
SELECT perimeters_list, version_clone, COUNT(*) FROM SP_top_seg
WHERE id_set_parameters_clone = 'scope_a' GROUP BY 1, 2;
```

Expected: `SP_agg` holds `riskflow_scope_a_<version>_cst` and `_non_cst` only; `perimeters_list` is `CST` or `non-CST`.
In the run logs of `SP_agg`, every scope_a partition logs `perimeter  [F1 ..]` (CST) and `perimeter NOT [F1 ..]` (non-CST).
