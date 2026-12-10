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
