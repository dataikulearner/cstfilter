# DSS notebook (PySpark): scope_a CST / non-CST figures (for the email to the business)
#   For one quarter and each scope_a run version, enrich the scope_a lines exactly like compute_SP_agg:
#   - all scope_a lines (perimeter None, even if scope_a has all_lines: false: computed here for the check only)
#   - CST, non-CST
#   then count the lines, and check CST + non-CST = all scope_a lines and CST ∩ non-CST = 0 (row hash key).
import json

import dataiku
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flows.riskflow import params as ap
from flows.riskflow import pre_processing as pp

CONFIG_FOLDER, PARAMS_PATH, REGISTRY_PATH = "parameters_folder", "flows/riskflow_params.json", "column_registry.json"
TABLE_PATH = "facility_lines"
SCOPE, PERIOD = "scope_a", "2026Q2"                         # quarter to check
PERIMETERS = [None, "cst", "non_cst"]                    # None = all scope_a lines

spark = SparkSession.builder.getOrCreate()
folder = dataiku.Folder(CONFIG_FOLDER)
with folder.get_download_stream(PARAMS_PATH) as s:
    params = json.load(s)
with folder.get_download_stream(REGISTRY_PATH) as s:
    registry = json.load(s)["riskflow"]
ap.validate_params(params)
versions = [v for s, v in ap.list_runs(params) if s == SCOPE]
print("scope_a versions:", versions, "| perimeters:", ap.scope_perimeters(params, SCOPE))


def enriched(version, perimeter):
    """Enriched partition of one scope_a run, built exactly like compute_SP_agg"""
    run = ap.resolve_run_params(params, SCOPE, version, perimeter)
    kwargs = {k: run[k] for k in pp.DEFAULTS if k in run}
    kwargs["columns"] = registry
    kwargs["used_columns"] = sorted({a for axes in run["axes_str"].split("/") for a in axes.split("___")}
                                    - {pp.ENTITY_COL}
                                    | set(run["target_variables"]) | set(run["segment_vars"].values())
                                    | set(run["weight_vars"].values()))
    return pp.enrich_data_period_riskflow(spark, TABLE_PATH, PERIOD, **kwargs)


rows = []
for version in versions:
    try:
        dfs = {(p or "all_lines"): enriched(version, p) for p in PERIMETERS}
    except ValueError as e:                              # e.g. no partition of this version for the quarter
        print("{} {}: skipped ({})".format(PERIOD, version, e))
        continue
    names = list(dfs)
    common = sorted(set.intersection(*[set(d.columns) for d in dfs.values()]))
    # Lines per key and perimeter (identical lines share a key: overlaps use min(count_a, count_b))
    keyed = None
    for n, d in dfs.items():
        k = d.select(F.xxhash64(*common).alias("k")).groupBy("k").agg(F.count(F.lit(1)).alias(n))
        keyed = k if keyed is None else keyed.join(k, "k", "full_outer")
    r = keyed.fillna(0).agg(
        *[F.sum(n).alias(n) for n in names],
        F.sum(F.least("cst", "non_cst")).alias("cst_and_non_cst"),
        F.sum(F.greatest(F.col("cst") + F.col("non_cst") - F.col("all_lines"), F.lit(0))).alias("outside_all_lines"),
        F.sum(F.greatest(F.col("all_lines") - F.col("cst") - F.col("non_cst"), F.lit(0))).alias("in_neither"),
    ).collect()[0].asDict()
    r["version"] = dfs["all_lines"].select("uds_version").first()[0]
    r["run_version"] = version
    rows.append(r)
    pp.clear_cache()

res = pd.DataFrame(rows).set_index("run_version")
res["cst_pct"] = (100 * res["cst"] / res["all_lines"]).round(1)
res["non_cst_pct"] = (100 * res["non_cst"] / res["all_lines"]).round(1)
res["cst_plus_non_cst_ok"] = res["cst"] + res["non_cst"] == res["all_lines"]
cols = ["version", "all_lines", "cst", "cst_pct", "non_cst", "non_cst_pct",
        "cst_and_non_cst", "in_neither", "outside_all_lines", "cst_plus_non_cst_ok"]
pd.set_option("display.width", 250)
print(res[cols].T.to_string())
# Expected: cst_and_non_cst = 0, in_neither = 0, outside_all_lines = 0, cst_plus_non_cst_ok True
