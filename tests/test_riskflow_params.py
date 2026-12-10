# Tests for the perimeters of flows/riskflow/params.py (pure Python)
# Run from the project root:  python -m unittest tests.test_riskflow_params -v
import copy
import unittest

from flows.riskflow import params as ap

SCOPE_KEYS = {k: {} for k in ap.SCOPE_REQUIRED_KEYS}
SCOPE_KEYS.update(entity_col="cd_pole_pmas", axes_str="entity", target_variables=["mt_cal_ead_tot"])
RUN = {"periods_str": "2026Q2/2026Q1", "nb_past_quarters": 2}
PERIMETERS = {
    "sain": {"label": "Sain",
             "filters": {"cd_note_tiers_cal": {"operator": "NOT_IN", "values": ["11", "12"], "allow_null": False}}},
    "douteux": {"label": "Douteux", "filters": {"cd_note_tiers_cal": {"operator": "IN", "values": ["11", "12"]}}},
}
PARAMS = {"flow_type": "riskflow", "scopes": {
    "scope_a": dict(SCOPE_KEYS, runs=[dict(RUN, uds_version="v2x1"), dict(RUN, uds_version="v3x1")]),
    "scope_b": dict(SCOPE_KEYS, runs=[dict(RUN, uds_version="latest")], perimeters=PERIMETERS),
}}


class PerimeterTest(unittest.TestCase):

    def test_valid_params(self):
        ap.validate_params(PARAMS)

    def test_list_runs_unchanged(self):
        self.assertEqual(ap.list_runs(PARAMS), [("scope_a", "v2x1"), ("scope_a", "v3x1"), ("scope_b", "latest")])

    def test_list_run_sets(self):
        self.assertEqual(ap.list_run_sets(PARAMS), [
            ("scope_a", "v2x1", None), ("scope_a", "v3x1", None),
            ("scope_b", "latest", None), ("scope_b", "latest", "sain"), ("scope_b", "latest", "douteux")])

    def test_id_set_params(self):
        self.assertEqual(ap.id_set_params("scope_b", "latest"), "riskflow_scope_b_latest")
        self.assertEqual(ap.id_set_params("scope_b", "latest", "sain"), "riskflow_scope_b_latest_sain")

    def test_resolve_all_lines(self):
        run = ap.resolve_run_params(PARAMS, "scope_b", "latest")
        self.assertEqual((run["perimeter"], run["perimeter_label"], run[ap.LINE_FILTERS_KEY]), (None, None, {}))
        self.assertNotIn(ap.PERIMETERS_KEY, run)
        self.assertEqual(run["scopes"], {"scope_b": {"label": "scope_b", "filters": {}}})     # core: still no filter

    def test_resolve_perimeter(self):
        run = ap.resolve_run_params(PARAMS, "scope_b", "latest", "douteux")
        self.assertEqual(run["id_set_params"], "riskflow_scope_b_latest_douteux")
        self.assertEqual(run["perimeter_label"], "Douteux")
        self.assertEqual(run[ap.LINE_FILTERS_KEY]["cd_note_tiers_cal"]["values"], ["11", "12"])
        self.assertEqual(run["scopes"]["scope_b"]["filters"], {})

    def test_unknown_perimeter_raises(self):
        with self.assertRaises(ValueError):
            ap.resolve_run_params(PARAMS, "scope_a", "v2x1", "sain")

    def test_invalid_perimeters_reported_at_once(self):
        bad = copy.deepcopy(PARAMS)
        bad["scopes"]["scope_b"]["perimeters"] = {
            "a": {"filters": {"cd_note_tiers": {"operator": "IN", "values": []}}},
            "b": {"label": "B", "filters": {"cd_note_tiers": {"operator": "LIKE", "value": "1%"}}},
            "c": {"label": "C", "filters": {}}}
        with self.assertRaises(ValueError) as ctx:
            ap.validate_params(bad)
        msg = str(ctx.exception)
        for part in ["'a': 'label' is missing", "'a': cd_note_tiers IN needs 'values'", "operator 'LIKE'",
                     "'c': 'filters' is empty"]:
            self.assertIn(part, msg)


class SourceFilterTest(unittest.TestCase):

    def test_scope_a_source_filters_valid_and_resolved(self):
        params = copy.deepcopy(PARAMS)
        params["scopes"]["scope_a"]["source_filters"] = [{"name": "F1", "keep": "NOT (a <=> 'Y')"}]
        ap.validate_params(params)
        run = ap.resolve_run_params(params, "scope_a", "v3x1")
        self.assertEqual(run["source_filters"], [{"name": "F1", "keep": "NOT (a <=> 'Y')"}])
        self.assertNotIn("source_filters", ap.resolve_run_params(params, "scope_b", "latest"))

    def test_source_filter_errors_reported_at_once(self):
        errors = ap.source_filter_errors([{"name": "F1", "keep": "x = 1"}, {"name": "F1", "keep": " "}, {"keep": "y"}])
        self.assertEqual(len(errors), 3)
        self.assertIn("used twice", errors[0])
        self.assertEqual(ap.source_filter_errors(None), [])
        self.assertEqual(ap.source_filter_errors({"name": "F1"}), ["source_filters must be a list"])
        params = copy.deepcopy(PARAMS)
        params["scopes"]["scope_a"]["source_filters"] = [{"name": "F1"}]
        with self.assertRaisesRegex(ValueError, "scope 'scope_a': source_filters\\[0\\]: 'keep'"):
            ap.validate_params(params)


class CstPerimeterTest(unittest.TestCase):
    """scope_a: no run on all lines, CST = the business owner's raw-value filters, non-CST = every other line"""

    def params(self):
        params = copy.deepcopy(PARAMS)
        params["scopes"]["scope_a"].update({
            "all_lines": False,
            "perimeters": {"cst": {"label": "CST", "source_filters": [{"name": "F1", "keep": "NOT (a <=> 'Y')"}]},
                           "non_cst": {"label": "non-CST", "complement_of": "cst"}}})
        return params

    def test_runs_without_all_lines(self):
        params = self.params()
        ap.validate_params(params)
        self.assertEqual(ap.scope_perimeters(params, "scope_a"), ["cst", "non_cst"])
        self.assertEqual(ap.scope_perimeters(params, "scope_b"), [None, "sain", "douteux"])
        scope_a = [r for r in ap.list_run_sets(params) if r[0] == "scope_a"]
        self.assertEqual(scope_a, [("scope_a", "v2x1", "cst"), ("scope_a", "v2x1", "non_cst"),
                                ("scope_a", "v3x1", "cst"), ("scope_a", "v3x1", "non_cst")])

    def test_resolved_cst_and_complement(self):
        params = self.params()
        cst = ap.resolve_run_params(params, "scope_a", "v3x1", "cst")
        non = ap.resolve_run_params(params, "scope_a", "v3x1", "non_cst")
        self.assertEqual((cst["id_set_params"], cst["perimeter_label"], cst["perimeter_negate"]),
                         ("riskflow_scope_a_v3x1_cst", "CST", False))
        self.assertEqual((non["id_set_params"], non["perimeter_label"], non["perimeter_negate"]),
                         ("riskflow_scope_a_v3x1_non_cst", "non-CST", True))
        self.assertEqual(non["perimeter_filters"], cst["perimeter_filters"])
        self.assertEqual((cst["line_filters"], non["line_filters"]), ({}, {}))
        self.assertNotIn("all_lines", cst)
        sain = ap.resolve_run_params(params, "scope_b", "latest", "sain")
        self.assertEqual((sain["perimeter_filters"], sain["perimeter_negate"]), ([], False))

    def test_invalid_definitions_reported_at_once(self):
        params = self.params()
        params["scopes"]["scope_a"]["perimeters"].update({
            "x": {"label": "X", "complement_of": "unknown"},
            "y": {"label": "Y", "source_filters": [], "filters": {"c": {"operator": "IN", "values": ["1"]}}},
            "z": {"label": "Z", "source_filters": []}})
        params["scopes"]["scope_b"]["all_lines"] = False
        params["scopes"]["scope_b"]["perimeters"] = {}
        with self.assertRaises(ValueError) as ctx:
            ap.validate_params(params)
        msg = str(ctx.exception)
        for part in ["'x': complement_of must name", "'y': define it with one of", "'z': 'source_filters' is empty",
                     "scope 'scope_b': all_lines is false but no perimeter"]:
            self.assertIn(part, msg)


if __name__ == "__main__":
    unittest.main()
