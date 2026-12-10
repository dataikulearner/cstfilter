# Pure check of the scope_a runs once config/riskflow_scope_a_perimeters.json is merged into the scope_a block of
# riskflow_params.json: run ids, labels (perimeters_list), filters given to enrich, scope_b unchanged
# Run anywhere:  python -m unittest tests.test_scope_a_runs -v
import copy
import json
import os
import unittest

from flows.riskflow import params as ap

HERE = os.path.dirname(__file__)
SCOPE_A_PERIMETERS = json.load(open(os.path.join(HERE, "..", "config", "riskflow_scope_a_perimeters.json")))
SCOPE_KEYS = {k: {} for k in ap.SCOPE_REQUIRED_KEYS}
SCOPE_KEYS.update(entity_col="cd_pole_pmas", axes_str="entity", target_variables=["mt_cal_ead_tot"])
RUN = {"periods_str": "2026Q2/2026Q1", "nb_past_quarters": 8}
SCOPE_B = dict(SCOPE_KEYS, runs=[dict(RUN, uds_version="latest")], perimeters={
    "sain": {"label": "Sain", "filters": {"cd_note_tiers_cal": {"operator": "NOT_IN", "values": ["11", "12"]}}},
    "douteux": {"label": "Douteux", "filters": {"cd_note_tiers_cal": {"operator": "IN", "values": ["11", "12"]}}}})
SCOPE_A_BEFORE = dict(SCOPE_KEYS, runs=[dict(RUN, uds_version="v2x1"), dict(RUN, uds_version="v3x1")])


def params(with_cst=True):
    scope_a = dict(copy.deepcopy(SCOPE_A_BEFORE), **copy.deepcopy(SCOPE_A_PERIMETERS)) if with_cst else SCOPE_A_BEFORE
    return {"flow_type": "riskflow", "scopes": {"scope_a": scope_a, "scope_b": copy.deepcopy(SCOPE_B)}}


class ScopeARunsTest(unittest.TestCase):

    def test_merged_params_are_valid(self):
        ap.validate_params(params())

    def test_scope_a_run_ids_change_scope_b_unchanged(self):
        before = [ap.id_set_params(*rs) for rs in ap.list_run_sets(params(False))]
        after = [ap.id_set_params(*rs) for rs in ap.list_run_sets(params())]
        self.assertEqual(before, ["riskflow_scope_a_v2x1", "riskflow_scope_a_v3x1", "riskflow_scope_b_latest",
                                  "riskflow_scope_b_latest_sain", "riskflow_scope_b_latest_douteux"])
        self.assertEqual(after, ["riskflow_scope_a_v2x1_cst", "riskflow_scope_a_v2x1_non_cst",
                                 "riskflow_scope_a_v3x1_cst", "riskflow_scope_a_v3x1_non_cst", "riskflow_scope_b_latest",
                                 "riskflow_scope_b_latest_sain", "riskflow_scope_b_latest_douteux"])

    def test_labels_no_null_perimeter_for_scope_a(self):
        p = params()
        labels = {ap.id_set_params(s, v, per): ap.resolve_run_params(p, s, v, per)["perimeter_label"]
                  for s, v, per in ap.list_run_sets(p)}
        self.assertEqual({k: v for k, v in labels.items() if "scope_a" in k},
                         {"riskflow_scope_a_v2x1_cst": "CST", "riskflow_scope_a_v2x1_non_cst": "non-CST",
                          "riskflow_scope_a_v3x1_cst": "CST", "riskflow_scope_a_v3x1_non_cst": "non-CST"})
        self.assertIsNone(labels["riskflow_scope_b_latest"])                       # scope_b all lines unchanged

    def test_filters_given_to_enrich(self):
        p = params()
        cst = ap.resolve_run_params(p, "scope_a", "v3x1", "cst")
        non = ap.resolve_run_params(p, "scope_a", "v3x1", "non_cst")
        self.assertEqual((len(cst["perimeter_filters"]), cst["perimeter_negate"]), (5, False))
        self.assertEqual((non["perimeter_filters"], non["perimeter_negate"]), (cst["perimeter_filters"], True))
        self.assertEqual((cst["line_filters"], non["line_filters"]), ({}, {}))
        scope_b = ap.resolve_run_params(p, "scope_b", "latest", "sain")
        self.assertEqual((scope_b["perimeter_filters"], scope_b["perimeter_negate"]), ([], False))   # scope_b unchanged

    def test_all_runs_resolve(self):
        p = params()
        for s, v, per in ap.list_run_sets(p):
            ap.resolve_run_params(p, s, v, per)


if __name__ == "__main__":
    unittest.main()
