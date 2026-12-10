# Pure check of the business owner's scope_a filters (config/riskflow_scope_a_perimeters.json) without Spark: the Spark SQL
# conditions are run in SQLite on the same 12 rows as tests/test_riskflow_source_filters.py.
# Only translation: Spark null-safe equality "a <=> b" is SQLite "a IS b"; NOT / IN / IS NULL / trim are the same.
# CST     = every filter TRUE (NULL counts as FALSE), as pre_processing.perimeter_condition(filters)
# non-CST = NOT CST, as pre_processing.perimeter_condition(filters, negate=True)
# Run anywhere:  python -m unittest tests.test_scope_a_filters_sqlite -v
import json
import os
import sqlite3
import unittest

HERE = os.path.dirname(__file__)
CONFIG = json.load(open(os.path.join(HERE, "..", "config", "riskflow_scope_a_perimeters.json")))
FILTERS = CONFIG["perimeters"]["cst"]["source_filters"]
COLS = ["id", "ind_substi_inflow_outflow", "cd_classe_expo", "cd_sous_type_risque", "ind_ven_csv",
        "ind_transfert_risque", "cd_type_fichier_encours", "cd_uds_source_detail", "mt_cal_ead_tot"]
ROWS = [
    (1, None, "X", "SR_CC", None, None, "X", None),              # kept
    (2, "Y", "X", "SR_CC", None, None, "X", None),               # F1 substitution
    (3, None, None, "SR_CC", None, None, "X", None),             # F4: NULL classe expo -> NULL -> not CST
    (4, None, "X", "SR_TITRI", "0", None, "X", None),            # kept by F2, dropped by F4
    (5, None, "X", "SR_AAR", None, None, "X", None),             # kept
    (6, None, "X", "SR_CC", None, "1", "RCCB4", None),           # F3 RCCB4 + transfert
    (7, None, "X", "SR_CC", None, " 1", "RCCB4", None),          # kept: F3 does not trim
    (8, None, "X", "SR_CC", None, "2", "TITB4", "X"),            # F3 TITB4 + SR_CC + transfert
    (9, None, "X", "SR_CC", None, "2", "TITB4", "MOD_SAISIE"),   # kept: MOD_SAISIE
    (10, None, "X", "SR_CC", None, None, "RMSEC4", None),        # F5
    (11, None, "B_EQ", "SR_CC", None, None, "X", None),          # F4 B_EQ
    (12, None, "X", None, None, None, "X", None),                # F2: NULL sous-type -> NULL -> not CST
]
CST_IDS, NON_CST_IDS = [1, 5, 7, 9], [2, 3, 4, 6, 8, 10, 11, 12]


def sqlite(expr):
    return expr.replace("<=>", "IS")


class ScopeAFiltersSqliteTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.db = sqlite3.connect(":memory:")
        cls.db.execute("CREATE TABLE src ({})".format(", ".join(COLS)))
        cls.db.executemany("INSERT INTO src VALUES ({})".format(", ".join("?" * len(COLS))),
                           [r + (10.0 * r[0],) for r in ROWS])                  # EAD = 10 x id

    def ids(self, where):
        return [r[0] for r in self.db.execute("SELECT id FROM src WHERE {} ORDER BY id".format(where))]

    def cst_condition(self):
        return " AND ".join("COALESCE(({}), 0)".format(sqlite(f["keep"])) for f in FILTERS)

    def test_five_filters_in_order(self):
        self.assertEqual([f["name"][:2] for f in FILTERS], ["F1", "F2", "F3", "F4", "F5"])

    def test_cst(self):
        self.assertEqual(self.ids(self.cst_condition()), CST_IDS)

    def test_non_cst_is_every_other_line(self):
        self.assertEqual(self.ids("NOT ({})".format(self.cst_condition())), NON_CST_IDS)
        self.assertEqual(sorted(CST_IDS + NON_CST_IDS), list(range(1, 13)))       # nothing lost, nothing twice

    def test_cumulative_report(self):
        """Same numbers as source_filter_report: lines and EAD after each filter"""
        counts, eads, cond = [], [], "1"
        for f in [None] + FILTERS:
            if f:
                cond += " AND COALESCE(({}), 0)".format(sqlite(f["keep"]))
            n, ead = self.db.execute("SELECT COUNT(*), SUM(mt_cal_ead_tot) FROM src WHERE " + cond).fetchone()
            counts.append(n)
            eads.append(ead)
        self.assertEqual(counts, [12, 11, 10, 8, 5, 4])
        self.assertEqual((eads[0], eads[-1]), (780.0, 220.0))

    def test_cst_only_sr_cc_and_sr_aar(self):
        """the business owner 2026-12-04: CST holds only SR_CC and SR_AAR"""
        values = {r[0] for r in self.db.execute(
            "SELECT DISTINCT cd_sous_type_risque FROM src WHERE " + self.cst_condition())}
        self.assertEqual(values, {"SR_CC", "SR_AAR"})

    def test_config(self):
        self.assertIs(CONFIG["all_lines"], False)
        self.assertEqual(CONFIG["perimeters"]["non_cst"], {"label": "non-CST", "complement_of": "cst"})


if __name__ == "__main__":
    unittest.main()
