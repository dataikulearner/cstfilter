# DSS notebook (PySpark): do the scope_b perimeters overlap? One line can belong to several perimeters.
#   For one quarter, enrich the partition once per scope_b perimeter (same code path as compute_SP_agg).
#   The registry line-id columns are empty for scope_b (countDistinct = 0), so a line is identified by a 64-bit hash
#   of ALL its enriched columns; identical lines share a key, so overlaps use min(count_a, count_b) per key.
# Expected by design:
#   - every line is in "all lines" (perimeter None); Sain, Douteux, Watchlist are subsets of it
#   - Sain and Douteux do not overlap (check below)
#   - Watchlist overlaps Sain / Douteux: it is a separate view, not a split
import json

import dataiku
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flows.riskflow import params as ap
from flows.riskflow import pre_processing as pp

CONFIG_FOLDER, PARAMS_PATH, REGISTRY_PATH = "parameters_folder", "flows/riskflow_params.json", "column_registry.json"
TABLE_PATH = "facility_lines"
SCOPE, VERSION, PERIOD = "scope_b", "latest", "2026Q2"      # quarter to check
DISJOINT = [("sain", "douteux")]                         # pairs that must not overlap

spark = SparkSession.builder.getOrCreate()
folder = dataiku.Folder(CONFIG_FOLDER)
with folder.get_download_stream(PARAMS_PATH) as s:
    params = json.load(s)
with folder.get_download_stream(REGISTRY_PATH) as s:
    registry = json.load(s)["riskflow"]
ap.validate_params(params)

id_cols = pp.line_id_columns(pp.resolve_columns(registry))


def enriched(perimeter):
    """Enriched partition of one scope_b run, built exactly like compute_SP_agg"""
    run = ap.resolve_run_params(params, SCOPE, VERSION, perimeter)
    kwargs = {k: run[k] for k in pp.DEFAULTS if k in run}
    kwargs["columns"] = registry
    kwargs["used_columns"] = sorted({a for axes in run["axes_str"].split("/") for a in axes.split("___")}
                                    - {pp.ENTITY_COL}
                                    | set(run["target_variables"]) | set(run["segment_vars"].values())
                                    | set(run["weight_vars"].values()))
    return pp.enrich_data_period_riskflow(spark, TABLE_PATH, PERIOD, **kwargs)


dfs = {(p or "all_lines"): enriched(p) for p in ap.scope_perimeters(params, SCOPE)}
names = list(dfs)
common = sorted(set.intersection(*[set(d.columns) for d in dfs.values()]))

# 0. Why the line ids cannot be used: non-NULL values per registry line-id column
print("line id columns:", id_cols)
print(dfs["all_lines"].agg(*[F.count(c).alias(c) for c in id_cols]).collect()[0].asDict())
print("key = hash of {} columns".format(len(common)), "\n")

# Lines per key and perimeter: one row per key, one count column per perimeter
keyed = None
for n, d in dfs.items():
    k = d.select(F.xxhash64(*common).alias("k")).groupBy("k").agg(F.count(F.lit(1)).alias(n))
    keyed = k if keyed is None else keyed.join(k, "k", "full_outer")
keyed = keyed.fillna(0).cache()

# 1. Lines per perimeter (must equal the run's lines) and identical lines inside each perimeter
tot = keyed.agg(*[F.sum(n).alias(n) for n in names],
                *[F.sum(F.when(F.col(n) > 1, F.col(n) - 1).otherwise(0)).alias(n + "_dup") for n in names]
                ).collect()[0].asDict()
print(pd.DataFrame({"lines": [tot[n] for n in names], "identical_lines": [tot[n + "_dup"] for n in names]},
                   index=names).to_string(), "\n")

# 2. Lines per combination of perimeters (counted on the all_lines lines)
label = F.concat_ws(" + ", *[F.when(F.col(n) > 0, F.lit(n)) for n in names])
combos = (keyed.groupBy(label.alias("perimeters")).agg(F.sum(names[0]).alias("lines"))
          .orderBy(F.desc("lines")).toPandas())
print(combos.to_string(index=False), "\n")

# 3. Overlap matrix: lines shared by each pair of perimeters
row = keyed.agg(*[F.sum(F.least(a, b)).alias(a + "|" + b) for a in names for b in names]).collect()[0].asDict()
matrix = pd.DataFrame([[row[a + "|" + b] for b in names] for a in names], index=names, columns=names)
print(matrix.to_string(), "\n")

# 4. Checks
for a, b in DISJOINT:
    if a in names and b in names:
        print("{} ∩ {} = {} lines (expected 0)".format(a, b, matrix.loc[a, b]))
for n in names[1:]:
    print("{} lines outside all_lines: {} (expected 0)".format(n, tot[n] - matrix.loc[n, "all_lines"]))
if {"sain", "douteux"} <= set(names):
    print("all_lines in neither sain nor douteux: {}".format(
        tot["all_lines"] - matrix.loc["all_lines", "sain"] - matrix.loc["all_lines", "douteux"]
        + matrix.loc["sain", "douteux"]))
keyed.unpersist()
pp.clear_cache()
