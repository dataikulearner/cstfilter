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
