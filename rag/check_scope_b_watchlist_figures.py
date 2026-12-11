# DSS notebook (PySpark): Watchlist figures of the scope_b SCOPE (for the validation email to the business)
#   check_watchlist.py reads the whole facility_lines partition (every entity, no filter); this notebook starts from
#   the scope_b "all lines" run, enriched exactly like compute_SP_agg, then applies the Watchlist reference join.
# Expected: lines = scope_b all lines; watchlist_lines = lines of the riskflow_scope_b_latest_watchlist run
import json

import dataiku
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flows.riskflow import params as ap
from flows.riskflow import pre_processing as pp

CONFIG_FOLDER, PARAMS_PATH, REGISTRY_PATH = "parameters_folder", "flows/riskflow_params.json", "column_registry.json"
TABLE_PATH = "facility_lines"
SCOPE, VERSION, PERIOD = "scope_b", "latest", "2026Q2"      # quarter to check
EAD = "mt_cal_ead_tot"                                   # EAD column after enrichment
FLAG = "ind_client_sous_surv_xbtx"

spark = SparkSession.builder.getOrCreate()
folder = dataiku.Folder(CONFIG_FOLDER)
with folder.get_download_stream(PARAMS_PATH) as s:
    params = json.load(s)
with folder.get_download_stream(REGISTRY_PATH) as s:
    registry = json.load(s)["riskflow"]
ap.validate_params(params)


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


all_lines = enriched(None)
if EAD not in all_lines.columns:
    raise ValueError("EAD column {} not found, candidates: {}".format(EAD, [c for c in all_lines.columns if "ead" in c]))

# Same reference join as the Watchlist run, applied to every scope_b line
join = ap.resolve_run_params(params, SCOPE, VERSION, "watchlist")["reference_joins"][0]
version = all_lines.select("uds_version").first()[0]           # version actually read, e.g. v3x1
ref = pp.read_reference(spark, join, PERIOD, version)
j = pp.apply_reference_joins(all_lines, [(join, ref)], "{} {} scope_b".format(PERIOD, version))

flag = F.col(FLAG)
inside = flag.eqNullSafe("1")
has_id = F.col("id_tiers").isNotNull()
r = j.agg(
    F.count(F.lit(1)).alias("lines"),
    F.sum(F.col(EAD)).alias("total_ead"),
    F.sum(F.when(~has_id, 1).otherwise(0)).alias("no_id_lines"),
    F.sum(F.when(~has_id, F.col(EAD))).alias("no_id_ead"),
    F.sum(F.when(has_id & flag.isNull(), 1).otherwise(0)).alias("id_not_found_or_flag_null_lines"),
    F.sum(F.when(has_id & flag.isNull(), F.col(EAD))).alias("id_not_found_or_flag_null_ead"),
    F.sum(F.when(flag.eqNullSafe("0"), 1).otherwise(0)).alias("flag_0_lines"),
    F.sum(F.when(inside, 1).otherwise(0)).alias("watchlist_lines"),
    F.countDistinct(F.when(inside, F.col("id_tiers"))).alias("watchlist_counterparties"),
    F.sum(F.when(inside, F.col(EAD))).alias("watchlist_ead"),
).collect()[0].asDict()
r["watchlist_ead_pct"] = 100 * (r["watchlist_ead"] or 0) / r["total_ead"]

print("scope_b {} | facilities {} | reference {}".format(PERIOD, version, join["dataset"]))
for k, v in r.items():
    print("{:35s} {:,.2f}".format(k, v) if isinstance(v, float) else "{:35s} {:,}".format(k, v))
pp.clear_cache()
