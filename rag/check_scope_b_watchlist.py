# DSS notebook (PySpark): check the scope_b Watchlist perimeter on real partitions BEFORE building the flow
#   - counterparty_reference: partition scheme, the partition read for each source partition, id_tiers unique in it
#   - join coverage: lines of facility_lines whose id_tiers is found in the reference
#   - Watchlist = ind_client_sous_surv_xbtx = '1': lines, counterparties, EAD; Watchlist + the rest = whole partition
import json

import dataiku
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flows.riskflow import params as ap
from flows.riskflow import pre_processing as pp

CONFIG_FOLDER, PARAMS_PATH = "parameters_folder", "flows/riskflow_params.json"
TABLE_PATH = "facility_lines"
PARTITIONS = ["2026q2|v3x1", "2026q1|v2x1"]          # source partitions to check (dt_closing|uds_version)
EAD = "mt_cal_ead_tot"

spark = SparkSession.builder.getOrCreate()
with dataiku.Folder(CONFIG_FOLDER).get_download_stream(PARAMS_PATH) as stream:
    params = json.load(stream)
ap.validate_params(params)
run = ap.resolve_run_params(params, "scope_b", "latest", "watchlist")
join, filters = run["reference_joins"][0], run["perimeter_filters"]
print("reference partitions, e.g.:", sorted(pp._list_partitions(join["dataset"]))[-6:])

rows = []
for pid in PARTITIONS:
    period, version = pid.split("|")
    raw = pp._read_partition(spark, TABLE_PATH, pid)
    ref = pp.read_reference(spark, join, period.upper(), version)            # fails if id_tiers is not unique
    joined = pp.apply_reference_joins(raw, [(join, ref)], pid)
    inside = pp.perimeter_condition(filters)
    r = joined.agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.when(F.trim(F.col("id_tiers")) != "", 1).otherwise(0)).alias("lines_with_id_tiers"),
        F.sum(F.when(F.col(join["columns"][0]).isNotNull(), 1).otherwise(0)).alias("lines_with_flag"),
        F.sum(F.when(inside, 1).otherwise(0)).alias("watchlist_lines"),
        F.countDistinct(F.when(inside, F.col("id_tiers"))).alias("watchlist_counterparties"),
        F.sum(F.when(inside, F.col(EAD).cast("double"))).alias("watchlist_ead"),
        F.sum(F.col(EAD).cast("double")).alias("total_ead")).collect()[0].asDict()
    r["partition"], r["reference_rows"] = pid, ref.count()
    r["lines_kept_by_join"] = r["lines"] == raw.count()                       # left join: same number of lines
    rows.append(r)

pd.set_option("display.width", 250)
pd.set_option("display.float_format", "{:,.2f}".format)
print(pd.DataFrame(rows).set_index("partition").T.to_string())
# Expected: lines_kept_by_join True; watchlist_lines > 0; send watchlist lines / counterparties / EAD to SCOPE_B
