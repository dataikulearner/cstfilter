# DSS notebook: list every code recipe of the project that builds RiskFlow runs, to make sure all of them use
# ap.scope_perimeters / ap.list_run_sets (scope_a has no run on all lines any more). A recipe that writes
# "[None] +" or iterates the perimeters itself would still compute riskflow_scope_a_<version> on all lines.
import re

import dataiku

PATTERNS = {
    "hardcoded all-lines run": r"\[None\]\s*\+",
    "own loop on perimeters": r"PERIMETERS_KEY|\[\s*[\"']perimeters[\"']\s*\]",
    "uses scope_perimeters / list_run_sets (OK)": r"scope_perimeters|list_run_sets",
    "builds runs": r"resolve_run_params|id_set_params\(",
    "calls the enrichment": r"enrich_data_period_riskflow|prepare_top_lines|prepare_agg",
    "kwargs from pp.DEFAULTS (OK)": r"\bDEFAULTS\b",
    "passes perimeter_filters (OK)": r"perimeter_filters",
}

project = dataiku.api_client().get_default_project()
for item in project.list_recipes():
    name = item["name"] if isinstance(item, dict) else item.name
    recipe = project.get_recipe(name)
    try:
        code = recipe.get_settings().get_code()
    except Exception:
        continue                                       # visual recipe
    hits = {label: len(re.findall(p, code or "")) for label, p in PATTERNS.items()}
    if any(hits.values()):
        print("{:45s} {}".format(name, {k: v for k, v in hits.items() if v}))
# Expected after the change: every recipe with "builds runs" also shows "uses scope_perimeters / list_run_sets";
# every recipe that "calls the enrichment" shows "kwargs from pp.DEFAULTS" or "passes perimeter_filters";
# none shows "hardcoded all-lines run" or "own loop on perimeters".
