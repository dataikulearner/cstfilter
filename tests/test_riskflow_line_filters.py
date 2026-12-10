# Tests for the perimeter line filters of flows/riskflow/pre_processing.py
# Run on DSS (Spark available):  python -m unittest tests.test_riskflow_line_filters -v
import unittest

from pyspark.sql import SparkSession

from flows.riskflow import pre_processing as pp

REGISTRY = {
    "approach_col": "cd_tp_approche",
    "columns": {
        "cd_tp_approche": {"role": "axis", "type": "string"},
        "cd_note_tiers_cal": {"role": "axis", "type": "string"},
        "mt_cal_expo_tot": {"role": "measure", "type": "double"},
    },
}
SAIN = {"cd_note_tiers_cal": {"operator": "NOT_IN", "values": ["11", "12"], "allow_null": False}}
DOUTEUX = {"cd_note_tiers_cal": {"operator": "IN", "values": [11, "12"]}}
ROWS = [("NI_C", "05", 1.0), ("NI_C", "11", 2.0), ("NI_F", "12", 4.0), ("AS", None, 8.0), ("AS", " 07 ", 16.0)]


def spec():
    return pp.resolve_columns(REGISTRY)


class ResolveTest(unittest.TestCase):

    def test_values_as_trimmed_text(self):
        self.assertEqual(pp.resolve_line_filters(DOUTEUX, spec())["cd_note_tiers_cal"],
                         {"operator": "IN", "values": ["11", "12"], "allow_null": False})

    def test_errors_reported_at_once(self):
        bad = {"unknown_col": {"operator": "IN", "values": ["1"]},
               "cd_note_tiers_cal": {"operator": "LIKE", "value": "1%"},
               "cd_tp_approche": {"operator": "IN", "values": []}}
        with self.assertRaises(ValueError) as ctx:
            pp.resolve_line_filters(bad, spec())
        for part in ["'unknown_col': column not declared", "operator 'LIKE'", "IN needs 'values'"]:
            self.assertIn(part, str(ctx.exception))

    def test_filter_column_must_exist_in_source(self):
        cfg = pp.resolve_config({"columns": REGISTRY, "uds_version": "v3x1", "line_filters": SAIN,
                                 "used_columns": ["mt_cal_expo_tot"]})
        self.assertIn("cd_note_tiers_cal", pp.needed_source_columns(cfg))
        with self.assertRaises(ValueError):
            pp.check_required_columns(["cd_tp_approche", "mt_cal_expo_tot"], cfg, "2024q2|v3x1")

    def test_no_filter_by_default(self):
        cfg = pp.resolve_config({"columns": REGISTRY, "uds_version": "v3x1"})
        self.assertEqual(cfg["line_filters"], {})


class ConditionTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").getOrCreate()
        df = cls.spark.createDataFrame(ROWS, ["cd_tp_approche", "cd_note_tiers_cal", "mt_cal_expo_tot"])
        cfg = pp.resolve_config({"columns": REGISTRY, "uds_version": "v3x1"})
        cls.df = pp._select_and_cast(df, cfg)                  # trims " 07 " as in the real flow

    def total(self, filters):
        kept = self.df.filter(pp.line_filter_condition(pp.resolve_line_filters(filters, spec())))
        return sum(r.mt_cal_expo_tot for r in kept.collect())

    def test_sain_excludes_11_12_and_null(self):
        self.assertEqual(self.total(SAIN), 1.0 + 16.0)

    def test_douteux_keeps_11_12_only(self):
        self.assertEqual(self.total(DOUTEUX), 2.0 + 4.0)

    def test_sain_douteux_and_null_cover_every_line(self):
        null_only = 8.0
        self.assertEqual(self.total(SAIN) + self.total(DOUTEUX) + null_only, 31.0)

    def test_allow_null(self):
        self.assertEqual(self.total({"cd_note_tiers_cal": dict(SAIN["cd_note_tiers_cal"], allow_null=True)}),
                         1.0 + 8.0 + 16.0)


if __name__ == "__main__":
    unittest.main()
