# Spark tests of the scope_a perimeters CST (the business owner's BUSINESS_FILTER_1..5) and non-CST (every other line)
# in flows/riskflow/pre_processing.py
# Run on DSS (Spark available):  python -m unittest tests.test_riskflow_source_filters -v
import json
import os
import unittest

from pyspark.sql import SparkSession

from flows.riskflow import pre_processing as pp

CONFIG = json.load(open(os.path.join(os.path.dirname(__file__), "..", "config", "riskflow_scope_a_perimeters.json")))
FILTERS = CONFIG["perimeters"]["cst"]["source_filters"]
COLS = ["id", "ind_substi_inflow_outflow", "cd_classe_expo", "cd_sous_type_risque", "ind_ven_csv",
        "ind_transfert_risque", "cd_type_fichier_encours", "cd_uds_source_detail"]
ROWS = [
    (1, None, "X", "SR_CC", None, None, "X", None),              # kept
    (2, "Y", "X", "SR_CC", None, None, "X", None),               # F1 substitution
    (3, None, None, "SR_CC", None, None, "X", None),             # F4: NULL classe expo -> NULL -> dropped
    (4, None, "X", "SR_TITRI", "0", None, "X", None),            # kept by F2, dropped by F4
    (5, None, "X", "SR_AAR", None, None, "X", None),             # kept
    (6, None, "X", "SR_CC", None, "1", "RCCB4", None),           # F3 RCCB4 + transfert
    (7, None, "X", "SR_CC", None, " 1", "RCCB4", None),          # kept: F3 does not trim
    (8, None, "X", "SR_CC", None, "2", "TITB4", "X"),            # F3 TITB4 + SR_CC + transfert
    (9, None, "X", "SR_CC", None, "2", "TITB4", "MOD_SAISIE"),   # kept: MOD_SAISIE
    (10, None, "X", "SR_CC", None, None, "RMSEC4", None),        # F5
    (11, None, "B_EQ", "SR_CC", None, None, "X", None),          # F4 B_EQ
    (12, None, "X", None, None, None, "X", None),                # F2: NULL sous-type -> NULL -> dropped
]


class SourceFilterTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").getOrCreate()
        cls.df = cls.spark.createDataFrame(ROWS, COLS)

    def test_kept_lines(self):
        out = pp.apply_source_filters(self.df, FILTERS, "test")
        self.assertEqual(sorted(r["id"] for r in out.collect()), [1, 5, 7, 9])

    def test_report_counts_per_step(self):
        report = pp.source_filter_report(self.df, FILTERS)
        self.assertEqual([r["n_lines"] for r in report], [12, 11, 10, 8, 5, 4])
        self.assertEqual(report[0]["step"], "source")

    def test_report_sums_a_measure(self):
        df = self.df.withColumn("mt_cal_ead_tot", self.df["id"] * 10.0)
        report = pp.source_filter_report(df, FILTERS, ["mt_cal_ead_tot"])
        self.assertEqual(report[0]["mt_cal_ead_tot"], 780.0)                 # 10 x (1 + ... + 12)
        self.assertEqual(report[-1]["mt_cal_ead_tot"], 220.0)                # ids 1, 5, 7, 9 kept

    def test_missing_column_names_the_filter(self):
        with self.assertRaisesRegex(ValueError, "F5 extra filter RMSEC4"):
            pp.apply_source_filters(self.df.drop("cd_type_fichier_encours"), FILTERS[-1:], "test")

    def test_equivalent_simplified_condition(self):
        """Net effect of the 5 filters (checked on every combination of values, three-valued logic)"""
        simplified = ("(ind_substi_inflow_outflow IS NULL OR ind_substi_inflow_outflow <> 'Y') "
                      "AND cd_sous_type_risque IN ('SR_CC', 'SR_AAR') "
                      "AND cd_classe_expo IS NOT NULL AND cd_classe_expo NOT IN ('Dduct_EL-P', 'B_EQ') "
                      "AND NOT (cd_type_fichier_encours <=> 'RCCB4' AND ind_transfert_risque <=> '1' "
                      "OR cd_type_fichier_encours <=> 'RCCB4' AND ind_transfert_risque <=> '2') "
                      "AND NOT (cd_type_fichier_encours <=> 'TITB4' AND NOT (cd_uds_source_detail <=> 'MOD_SAISIE') "
                      "AND cd_sous_type_risque <=> 'SR_CC' AND coalesce(ind_transfert_risque IN ('1', '2'), false)) "
                      "AND NOT (cd_type_fichier_encours <=> 'RMSEC4')")
        out = pp.apply_source_filters(self.df, [{"name": "net", "keep": simplified}], "test")
        self.assertEqual(sorted(r["id"] for r in out.collect()), [1, 5, 7, 9])

    def test_cst_and_non_cst_split_every_line(self):
        cst = pp.apply_perimeter_filters(self.df, FILTERS, False, "test")
        non = pp.apply_perimeter_filters(self.df, FILTERS, True, "test")
        self.assertEqual(sorted(r["id"] for r in cst.collect()), [1, 5, 7, 9])
        # lines whose condition is NULL (3: NULL classe expo, 12: NULL sous-type) go to non-CST, none is lost
        self.assertEqual(sorted(r["id"] for r in non.collect()), [2, 3, 4, 6, 8, 10, 11, 12])

    def test_config_non_cst_is_the_complement(self):
        self.assertEqual(CONFIG["all_lines"], False)
        self.assertEqual(CONFIG["perimeters"]["non_cst"], {"label": "non-CST", "complement_of": "cst"})

    def test_missing_column_in_perimeter(self):
        with self.assertRaisesRegex(ValueError, "perimeter filters"):
            pp.apply_perimeter_filters(self.df.drop("cd_type_fichier_encours"), FILTERS, True, "test")


if __name__ == "__main__":
    unittest.main()
