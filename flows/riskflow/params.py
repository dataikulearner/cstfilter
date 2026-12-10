import json


SCOPES_KEY = "scopes"
RUNS_KEY = "runs"
PERIMETERS_KEY = "perimeters"
ALL_LINES_KEY = "all_lines"          # scope: False = no run on all lines, only the perimeters (scope_a CST / non-CST)
SCOPE_ONLY_KEYS = ["label", RUNS_KEY, PERIMETERS_KEY, ALL_LINES_KEY]

# Perimeters: subsets of lines computed as runs of their own, e.g. scope_b "sain" / "douteux"
# Filter format of the reference flow scopes: {column: {"operator": ..., "value(s)": ..., "allow_null": bool}}
LINE_FILTERS_KEY = "line_filters"
OPERATORS_VALUES = {"IN": "values", "NOT_IN": "values", "EQUALS": "value", "NOT_EQUALS": "value"}

# Source filters: business perimeter of a scope given by the client (e.g. scope_a, the business owner), applied to the RAW
# partition before any cleaning, in order: [{"name": str, "keep": Spark SQL condition}]
SOURCE_FILTERS_KEY = "source_filters"
# A perimeter is defined by exactly one of:
#   "filters"        simple column filters (IN / NOT_IN / EQUALS / NOT_EQUALS), on cleaned values (scope_b Sain / Douteux)
#   "source_filters" Spark SQL conditions on the RAW values, all TRUE (scope_a CST = the business owner's BUSINESS_FILTER_1..5)
#   "complement_of"  the name of a source_filters perimeter of the scope: every other line (scope_a non-CST)
COMPLEMENT_KEY = "complement_of"
PERIMETER_DEFINITIONS = ["filters", SOURCE_FILTERS_KEY, COMPLEMENT_KEY]

# Keys every scope must define, on top of the common keys of the file
SCOPE_REQUIRED_KEYS = [
    "entity_col", "axes_str", "target_variables", "target_detection_mapping", "thresholds_segment_anomaly",
    "thresholds_segment_materiality", "thresholds_line_anomaly", "thresholds_negligibility",
]
RUN_REQUIRED_KEYS = ["uds_version", "periods_str", "nb_past_quarters"]


def load_params(path: str) -> dict:
    """Read the RiskFlow params file and validate its structure"""
    with open(path) as f:
        params = json.load(f)
    validate_params(params)
    return params


def validate_params(params: dict):
    """Check the scopes and their runs; raise listing every problem found"""
    errors = []
    scopes = params.get(SCOPES_KEY) or {}
    if not scopes:
        errors.append("no scope defined")
    for scope, block in scopes.items():
        for key in SCOPE_REQUIRED_KEYS:
            if key not in block:
                errors.append("scope '{}': '{}' is missing".format(scope, key))
        runs = block.get(RUNS_KEY) or []
        if not runs:
            errors.append("scope '{}': no run defined".format(scope))
        versions = [run.get("uds_version") for run in runs]
        if len(versions) != len(set(versions)):
            errors.append("scope '{}': uds_version defined twice".format(scope))
        for run in runs:
            for key in RUN_REQUIRED_KEYS:
                if key not in run:
                    errors.append("scope '{}', run {}: '{}' is missing".format(scope, run.get("uds_version"), key))
        errors += perimeter_errors(scope, block.get(PERIMETERS_KEY) or {})
        if block.get(ALL_LINES_KEY, True) is False and not block.get(PERIMETERS_KEY):
            errors.append("scope '{}': {} is false but no perimeter is defined".format(scope, ALL_LINES_KEY))
        errors += ["scope '{}': {}".format(scope, e) for e in source_filter_errors(block.get(SOURCE_FILTERS_KEY))]
        overlap = [k for k in block if k in params and k != SCOPES_KEY]
        if overlap:
            errors.append("scope '{}': keys {} are also defined at file level".format(scope, overlap))
    if errors:
        raise ValueError("riskflow params: " + "; ".join(errors))


def perimeter_errors(scope: str, perimeters: dict) -> list:
    """Problems of the perimeters of a scope (label, definition, filters, operators)"""
    errors = []
    for name, perimeter in perimeters.items():
        where = "scope '{}', perimeter '{}'".format(scope, name)
        if not perimeter.get("label"):
            errors.append("{}: 'label' is missing".format(where))
        defined = [key for key in PERIMETER_DEFINITIONS if key in perimeter]
        if len(defined) > 1:
            errors.append("{}: define it with one of {}, not {}".format(where, PERIMETER_DEFINITIONS, defined))
        if defined == [SOURCE_FILTERS_KEY]:
            errors += ["{}: {}".format(where, e) for e in source_filter_errors(perimeter[SOURCE_FILTERS_KEY])]
            if not perimeter[SOURCE_FILTERS_KEY]:
                errors.append("{}: '{}' is empty".format(where, SOURCE_FILTERS_KEY))
            continue
        if defined == [COMPLEMENT_KEY]:
            ref = perimeters.get(perimeter[COMPLEMENT_KEY])
            if not isinstance(ref, dict) or SOURCE_FILTERS_KEY not in ref:
                errors.append("{}: {} must name a perimeter of the scope defined by {}".format(
                    where, COMPLEMENT_KEY, SOURCE_FILTERS_KEY))
            continue
        filters = perimeter.get("filters") or {}
        if not filters:
            errors.append("{}: 'filters' is empty".format(where))
        for col, flt in filters.items():
            operator = flt.get("operator")
            if operator not in OPERATORS_VALUES:
                errors.append("{}: {} operator {!r} (known: {})".format(where, col, operator, sorted(OPERATORS_VALUES)))
                continue
            key = OPERATORS_VALUES[operator]
            value = flt.get(key)
            if value is None or (key == "values" and (not isinstance(value, list) or not value)):
                errors.append("{}: {} {} needs '{}'".format(where, col, operator, key))
    return errors


def source_filter_errors(filters) -> list:
    """Problems of a source_filters list: [{"name": non-empty str, unique, "keep": non-empty str}]; None = no filter"""
    if filters is None:
        return []
    if not isinstance(filters, list):
        return ["{} must be a list".format(SOURCE_FILTERS_KEY)]
    errors, names = [], set()
    for i, flt in enumerate(filters):
        name = flt.get("name") if isinstance(flt, dict) else None
        keep = flt.get("keep") if isinstance(flt, dict) else None
        if not isinstance(name, str) or not name.strip():
            errors.append("{}[{}]: 'name' is missing".format(SOURCE_FILTERS_KEY, i))
        elif name in names:
            errors.append("{}[{}]: name {!r} used twice".format(SOURCE_FILTERS_KEY, i, name))
        names.add(name)
        if not isinstance(keep, str) or not keep.strip():
            errors.append("{}[{}]: 'keep' (Spark SQL condition) is missing".format(SOURCE_FILTERS_KEY, i))
    return errors


def list_runs(params: dict) -> list:
    """All (scope, uds_version) pairs to compute"""
    return [(scope, run["uds_version"])
            for scope, block in params[SCOPES_KEY].items() for run in block[RUNS_KEY]]


def scope_perimeters(params: dict, scope: str) -> list:
    """Perimeters computed for a scope, None = all lines (first, unless the scope sets all_lines to false)
    e.g. scope_b: [None, "sain", "douteux"]; scope_a: ["cst", "non_cst"]"""
    block = params[SCOPES_KEY][scope]
    return ([None] if block.get(ALL_LINES_KEY, True) is not False else []) + list(block.get(PERIMETERS_KEY) or {})


def list_run_sets(params: dict) -> list:
    """Every run including perimeters: (scope, uds_version, perimeter); perimeter None = all lines
    e.g. (scope_b, latest, None), (scope_b, latest, sain), (scope_b, latest, douteux), (scope_a, v3x1, cst), (scope_a, v3x1, non_cst)"""
    return [(scope, version, perimeter)
            for scope, version in list_runs(params)
            for perimeter in scope_perimeters(params, scope)]


def id_set_params(scope: str, uds_version: str, perimeter: str = None) -> str:
    """Identifier written in every output row, e.g. riskflow_scope_a_v2x1, riskflow_scope_b_latest_sain"""
    base = "riskflow_{}_{}".format(scope, uds_version)
    return base if perimeter is None else "{}_{}".format(base, perimeter)


def resolve_run_params(params: dict, scope: str, uds_version: str, perimeter: str = None) -> dict:
    """Flat params for one scope and one version, in the shape the core expects
    Args:
        params: dict, content of riskflow_params.json
        scope: str, e.g. "scope_a"
        uds_version: str, one of the versions of the scope's runs, e.g. "v2x1" or "latest"
        perimeter: str, one of the scope's perimeters, e.g. "sain"; None = all lines

    Returns:
        dict with the common keys, the scope keys and the run keys; "scopes" holds the
        current scope only, without line filter; for a perimeter, "line_filters" holds its filters,
        "perimeter" its name and "perimeter_label" its label (None, None, {} otherwise)

    Raises:
        ValueError for an unknown scope, version or perimeter
    """
    scopes = params[SCOPES_KEY]
    if scope not in scopes:
        raise ValueError("riskflow params: unknown scope '{}' (known: {})".format(scope, sorted(scopes)))
    block = scopes[scope]
    runs = {run["uds_version"]: run for run in block[RUNS_KEY]}
    if uds_version not in runs:
        raise ValueError("riskflow params: scope '{}' has no run for '{}' (known: {})".format(
            scope, uds_version, sorted(runs)))

    flat = {k: v for k, v in params.items() if k != SCOPES_KEY}
    flat.update({k: v for k, v in block.items() if k not in SCOPE_ONLY_KEYS})
    flat.update(runs[uds_version])
    flat["scope_run"] = scope
    perimeters = block.get(PERIMETERS_KEY) or {}
    if perimeter is not None and perimeter not in perimeters:
        raise ValueError("riskflow params: scope '{}' has no perimeter '{}' (known: {})".format(
            scope, perimeter, sorted(perimeters)))
    flat["id_set_params"] = id_set_params(scope, uds_version, perimeter)
    flat["perimeter"] = perimeter
    flat["perimeter_label"] = perimeters[perimeter]["label"] if perimeter else None
    block_p = perimeters[perimeter] if perimeter else {}
    flat[LINE_FILTERS_KEY] = dict(block_p.get("filters") or {})
    # Raw-value perimeter (scope_a CST / non-CST): the conditions, and whether the run keeps their complement
    if COMPLEMENT_KEY in block_p:
        flat["perimeter_filters"] = list(perimeters[block_p[COMPLEMENT_KEY]][SOURCE_FILTERS_KEY])
        flat["perimeter_negate"] = True
    else:
        flat["perimeter_filters"] = list(block_p.get(SOURCE_FILTERS_KEY) or [])
        flat["perimeter_negate"] = False
    # The scope selects a configuration, not lines: no filter
    flat[SCOPES_KEY] = {scope: {"label": block.get("label", scope), "filters": {}}}
    return flat
