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
