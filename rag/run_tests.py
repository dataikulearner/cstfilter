# DSS notebook (PySpark kernel, code env of the flow): run the unit tests from the project library.
# Library layout expected (Lib > Python):  flows/riskflow/..., tests/..., config/riskflow_scope_a_perimeters.json
# The tests read ../config/riskflow_scope_a_perimeters.json relative to the tests folder.
import unittest

PURE = ["tests.test_riskflow_params", "tests.test_scope_a_runs", "tests.test_scope_a_filters_sqlite"]
SPARK = ["tests.test_riskflow_source_filters", "tests.test_riskflow_line_filters"]

suite = unittest.defaultTestLoader.loadTestsFromNames(PURE + SPARK)
result = unittest.TextTestRunner(verbosity=2).run(suite)
print("\nRESULT:", "OK" if result.wasSuccessful() else "FAILED",
      "- {} run, {} failures, {} errors, {} skipped".format(
          result.testsRun, len(result.failures), len(result.errors), len(result.skipped)))
