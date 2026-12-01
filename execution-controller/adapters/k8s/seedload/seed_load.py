"""The steps around the load of a seed whose project continuo adds a macro to.

execution-controller runs this script in the team container, in a writable
copy of the project, with the Python on the image's PATH, when the task loads
a seed with one or both of these macros:

  the full refresh macro (CONTINUO_FULL_REFRESH_MACRO), for a load that
      overrides the seed's +full_refresh: false: a should_full_refresh that
      answers yes for the seed CONTINUO_FULL_REFRESH_RELATION names;
  the seed load macro (CONTINUO_SEED_LOAD_MACRO), for every load of a seed on
      Trino: a seed materialization for the trino adapter that loads the seed
      without dropping its table.

Its steps:

  prepare  reads macro-paths from dbt_project.yml, stops (seed_load_refused)
           when dbt_project.yml cannot be read, when one of them is Jinja
           (dbt renders it, so the directory dbt reads is not the one
           written), or when one of them leaves the copy
           (CONTINUO_SEED_LOAD_COPY, the copied image working directory; the
           project directory when it is unset), which holds nothing beyond,
           stops when the project
           already defines what one of the macros defines (a macro of the same
           name, or a materialization of the same name for the same adapter),
           writes each macro into the first macro path under a file name the
           project does not use, and removes the run results a previous dbt
           command left.
  verify   runs after a load dbt finished. With the seed load macro it reads
           dbt's run_results.json (the first of the paths
           CONTINUO_SEED_LOAD_RUN_RESULTS lists, a JSON array, that exists)
           and requires every seed result that succeeded to carry the macro's
           mark (SEED_LOAD_MARK), since a seed loaded without it ran
           dbt-trino's own load; run results it cannot read are refused
           like missing ones. With the full refresh macro it requires the result of the seed whose relation
           CONTINUO_FULL_REFRESH_RELATION names to report CREATE: dbt dropped
           and created the table rather than inserting into it. A result's
           relation is its relation_name, or, since dbt states none for a
           seed, the schema and alias of its node in the manifest.json dbt
           wrote beside the run results. Without either macro verify does
           nothing.
  explain  runs after a load dbt failed. With the seed load macro it reads
           dbt's run results, names a seed that succeeded without the macro's
           mark, as verify does, the failure of a seed whose catalog's
           connector cannot replace a table, and a load the macro stopped on
           purpose before it changed the table (an error that starts
           "continuo seed load: "). Otherwise, and for any other
           failure, it does nothing, and the container keeps dbt's exit code.

A step that refuses writes "<failure_reason>: <message>" to the container's
termination message (CONTINUO_SEED_LOAD_TERMINATION_LOG, default
/dev/termination-log), logs the message on stderr and exits 3. The reasons are
seed_full_refresh_macro_conflict, seed_full_refresh_kept_table,
seed_load_macro_conflict, seed_table_replace_unsupported,
seed_load_macro_unused and seed_load_refused, values of the
failure_reason vocabulary that execution-controller reads back.

The script uses the standard library only, and PyYAML, which dbt installs,
when it can import it. The python3 on the image's PATH need not be dbt's own
interpreter, so without PyYAML it reads macro-paths from dbt_project.yml with a
small reader of its own (a flow list, a block list or a single path).
"""

import sys

# `python -c` puts the working directory, the project copy, first on sys.path,
# so a project file named like a module this script imports would shadow it.
if sys.path and sys.path[0] == "":
    del sys.path[0]

import json  # noqa: E402
import logging  # noqa: E402
import os  # noqa: E402
import re  # noqa: E402

logger = logging.getLogger("continuo.seed_load")

MACRO_CONFLICT = "seed_full_refresh_macro_conflict"
KEPT_TABLE = "seed_full_refresh_kept_table"
SEED_LOAD_MACRO_CONFLICT = "seed_load_macro_conflict"
REPLACE_UNSUPPORTED = "seed_table_replace_unsupported"
SEED_LOAD_MACRO_UNUSED = "seed_load_macro_unused"
SEED_LOAD_REFUSED = "seed_load_refused"
# The prefix of every error the seed load macro raises on purpose, before it
# changes the table.
SEED_LOAD_REFUSAL = "continuo seed load: "
# The text the seed load macro adds to the adapter message of every load it
# makes, which tells verify and explain the macro reached dbt.
SEED_LOAD_MARK = "(continuo seed load)"
REFUSED_EXIT = 3

# Trino's message for a CREATE OR REPLACE TABLE on a connector that cannot
# replace a table.
REPLACE_UNSUPPORTED_MESSAGE = "does not support replacing tables"

# The macros continuo may add, each with the environment variable that holds
# its text, the stem of the file it is written to, the reason a conflict
# names, what continuo calls it and what the team can do about a conflict.
MACROS = [
    {"env": "CONTINUO_FULL_REFRESH_MACRO", "stem": "continuo_full_refresh", "conflict": MACRO_CONFLICT,
     "title": "full refresh macro", "advice": "remove that macro, or set +full_refresh: true on the seed"},
    {"env": "CONTINUO_SEED_LOAD_MACRO", "stem": "continuo_seed_load", "conflict": SEED_LOAD_MACRO_CONFLICT,
     "title": "seed load macro, which loads the seed without dropping its table",
     "advice": "remove it from the project: continuo loads every seed on Trino with its own"},
]

_MACRO_DEFINITION = re.compile(r"\{%-?\s*macro\s+(\w+)\s*\(")
# dbt reads a materialization's arguments in any order, so the adapter is
# looked for among all of them.
_MATERIALIZATION_DEFINITION = re.compile(r"\{%-?\s*materialization\s+(\w+)\s*((?:,[^%]*)?)-?%\}")
_ADAPTER_ARGUMENT = re.compile(r"\badapter\s*=\s*['\"](\w+)['\"]")
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)
# A YAML comment starts at a "#" that follows a blank, so a "#" inside a path
# (shared#2) is part of the value. The key may be written plain or quoted, as
# YAML reads all three as the same key.
_MACRO_PATHS_KEY = re.compile(r"""^(?:macro-paths|"macro-paths"|'macro-paths')\s*:(.*?)(?:\s#.*)?$""")
# The end of the text dbt-trino gives a failed statement's error,
# TrinoUserError(type=..., name=..., message="<message>", query_id=<id>).
_TRINO_ERROR_END = re.compile(r'",\s*query_id=[^)]*\)\s*$')


def refuse(reason, message):
    """Write reason and message to the termination message and stop the container."""
    path = os.environ.get("CONTINUO_SEED_LOAD_TERMINATION_LOG", "/dev/termination-log")
    try:
        with open(path, "w", encoding="utf-8") as f:
            f.write(reason + ": " + message)
    except OSError as e:
        logger.error("cannot write the termination message: %s", e)
    logger.error("%s", message)
    sys.exit(REFUSED_EXIT)


def _unquote(value):
    return value.strip().strip("'\"").strip()


def declared_macro_paths_without_yaml(text):
    """The top-level macro-paths of dbt_project.yml text, read without PyYAML:
    a flow list (macro-paths: ["a", "b"]), a block list of "- a" lines, or a
    single path; None when the file declares none."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        m = _MACRO_PATHS_KEY.match(line)
        if not m:
            continue
        value = m.group(1).strip()
        if value.startswith("["):
            # A flow list may span several lines: read on until its "]".
            following = iter(lines[i + 1:])
            while "]" not in value:
                nxt = next(following, None)
                if nxt is None:
                    break
                value += " " + nxt.split(" #")[0].strip()
            return [_unquote(p) for p in value.split("]")[0].lstrip("[").split(",")]
        if value:
            return [_unquote(value)]
        items = []
        for item in lines[i + 1:]:
            stripped = item.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if not stripped.startswith("-"):
                break
            items.append(_unquote(stripped[1:].split(" #")[0]))
        return items
    return None


def macro_paths(project_file):
    """The macro paths dbt_project.yml declares, ["macros"] when it declares none."""
    with open(project_file, encoding="utf-8") as f:
        text = f.read()
    try:
        import yaml
    except ImportError:
        logger.warning("PyYAML is not importable, so macro-paths is read without it")
        declared = declared_macro_paths_without_yaml(text)
    else:
        try:
            loaded = yaml.safe_load(text)
        except yaml.YAMLError as e:
            raise ValueError("it is not valid YAML: " + str(e).replace("\n", " ")) from e
        declared = loaded.get("macro-paths") if isinstance(loaded, dict) else None
    if isinstance(declared, str):
        declared = [declared]
    paths = [p for p in (declared or []) if isinstance(p, str) and p.strip()]
    return paths or ["macros"]


def definitions(text):
    """What a macro file defines, outside a Jinja comment: ("macro", name) for
    each macro and ("materialization", name, adapter) for each
    materialization, adapter "default" for one that names none."""
    text = _JINJA_COMMENT.sub("", text)
    found = {("macro", m.group(1)) for m in _MACRO_DEFINITION.finditer(text)}
    for m in _MATERIALIZATION_DEFINITION.finditer(text):
        adapter = _ADAPTER_ARGUMENT.search(m.group(2))
        found.add(("materialization", m.group(1), adapter.group(1) if adapter else "default"))
    return found


def describe(definition):
    if definition[0] == "macro":
        return "a macro named " + definition[1]
    return "a " + definition[1] + " materialization for the " + definition[2] + " adapter"


def project_files(paths):
    """The .sql files under paths, sorted within each directory."""
    for root in paths:
        for directory, _, names in os.walk(root):
            for name in sorted(names):
                if name.endswith(".sql"):
                    yield os.path.join(directory, name)


def conflicts(paths, wanted):
    """The first of wanted, in sorted order, that a project file under paths
    defines too, with the files that define it; (None, []) when none does."""
    defined = {}
    for path in project_files(paths):
        with open(path, encoding="utf-8", errors="replace") as f:
            for d in definitions(f.read()) & wanted:
                defined.setdefault(d, []).append(os.path.normpath(path))
    for d in sorted(defined):
        return d, sorted(defined[d])
    return None, []


def unused_macro_file(directory, stem):
    """The first of <stem>.sql, <stem>_1.sql, ... that directory does not hold,
    so no project file is overwritten."""
    candidate, n = os.path.join(directory, stem + ".sql"), 0
    while os.path.exists(candidate):
        n += 1
        candidate = os.path.join(directory, stem + "_" + str(n) + ".sql")
    return candidate


def run_results_paths():
    return json.loads(os.environ.get("CONTINUO_SEED_LOAD_RUN_RESULTS", "[]"))


def added_macros():
    """The macros of MACROS this task adds, each with its text."""
    return [dict(m, text=os.environ[m["env"]]) for m in MACROS if os.environ.get(m["env"])]


def prepare():
    try:
        paths = macro_paths("dbt_project.yml")
    except (OSError, ValueError) as e:
        refuse(SEED_LOAD_REFUSED, "dbt_project.yml in " + os.getcwd() + " cannot be read (" + str(e) + "), so continuo"
               + " cannot tell where the project keeps its macros; run the seed command on the dbt project in the image's"
               + " working directory")
    templated = [p for p in paths if "{{" in p or "{%" in p]
    if templated:
        refuse(SEED_LOAD_REFUSED, "macro-paths names " + ", ".join(templated) + ", which dbt renders as Jinja, so continuo"
               + " cannot tell which directory dbt reads its macros from; write the project's macro-paths as plain paths")
    copy = os.path.realpath(os.environ.get("CONTINUO_SEED_LOAD_COPY") or ".")
    outside = [p for p in paths if os.path.commonpath([copy, os.path.realpath(p)]) != copy]
    if outside:
        refuse(SEED_LOAD_REFUSED, "macro-paths names " + ", ".join(outside) + ", outside the image's working directory,"
               + " the only directory continuo copies to add its macros; keep the project's macros inside it")
    macros = added_macros()
    for m in macros:
        definition, files = conflicts(paths, definitions(m["text"]))
        if definition is not None:
            refuse(m["conflict"], "the project already defines " + describe(definition) + " (" + ", ".join(files)
                   + "), so continuo cannot add its " + m["title"] + "; " + m["advice"])
    os.makedirs(paths[0], exist_ok=True)
    for m in macros:
        with open(unused_macro_file(paths[0], m["stem"]), "x", encoding="utf-8") as f:
            f.write(m["text"])
    for path in run_results_paths():
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning("cannot remove the run results %s a previous dbt command left: %s", path, e)


def relations_by_node(manifest_path):
    """The <schema>.<alias> of every node manifest.json holds, lower case, by unique_id."""
    try:
        with open(manifest_path, encoding="utf-8") as f:
            nodes = json.load(f).get("nodes") or {}
    except (OSError, ValueError, AttributeError):
        return {}
    if not isinstance(nodes, dict):
        return {}
    return {uid: (str(n.get("schema", "")) + "." + str(n.get("alias") or n.get("name", ""))).lower()
            for uid, n in nodes.items() if isinstance(n, dict)}


def relation_of(result, relations):
    """The <schema>.<table> a run result loaded, lower case: from its
    relation_name when dbt states one, else from the manifest dbt wrote beside
    the run results (dbt states no relation_name for a seed)."""
    parts = [p.strip('"`[]') for p in str(result.get("relation_name") or "").split(".")]
    if len(parts) >= 2:
        return ".".join(parts[-2:]).lower()
    return relations.get(result.get("unique_id"), "")


def read_run_results():
    """(the path, the results and the relations by node) of the first run
    results file that exists, or (None, [], {}) when dbt wrote none."""
    path = next((p for p in run_results_paths() if os.path.isfile(p)), None)
    if path is None:
        return None, [], {}
    with open(path, encoding="utf-8") as f:
        results = json.load(f).get("results") or []
    if not isinstance(results, list):
        raise ValueError(path + " holds results that are not a list")
    return path, results, relations_by_node(os.path.join(os.path.dirname(path), "manifest.json"))


def unmarked_seed_load(results):
    """The unique_id of the first seed result that loaded without the seed load
    macro's mark, or None."""
    for r in results:
        if not isinstance(r, dict) or not str(r.get("unique_id", "")).startswith("seed.") or r.get("status") != "success":
            continue
        response = r.get("adapter_response") if isinstance(r.get("adapter_response"), dict) else {}
        if SEED_LOAD_MARK not in str(response.get("_message") or ""):
            return str(r.get("unique_id"))
    return None


def refuse_unmarked(unique_id):
    refuse(SEED_LOAD_MACRO_UNUSED, "dbt loaded the seed " + unique_id + " without continuo's seed load macro, so dbt-trino's"
           + " own load ran, which drops the table and creates it again: the seed command ran dbt on another copy of the"
           + " project; make it run dbt on the project in the directory it starts in, with no --project-dir or"
           + " DBT_PROJECT_DIR that names a project outside it")


def verify():
    if os.environ.get("CONTINUO_SEED_LOAD_MACRO"):
        try:
            path, results, _ = read_run_results()
        except (OSError, ValueError, AttributeError) as e:
            refuse(SEED_LOAD_MACRO_UNUSED, "dbt's run results cannot be read (" + str(e)
                   + "), so continuo cannot tell whether its seed load macro loaded the seed")
        if path is None:
            refuse(SEED_LOAD_MACRO_UNUSED, "dbt wrote no run_results.json in " + " or ".join(run_results_paths())
                   + ", so continuo cannot tell whether its seed load macro loaded the seed; check that the seed command"
                   + " runs dbt with the DBT_TARGET_PATH it is given")
        unmarked = unmarked_seed_load(results)
        if unmarked is not None:
            refuse_unmarked(unmarked)
    relation = os.environ.get("CONTINUO_FULL_REFRESH_RELATION", "").lower()
    if not relation:
        return
    try:
        path, results, relations = read_run_results()
    except (OSError, ValueError, AttributeError) as e:
        refuse(KEPT_TABLE, "dbt's run results cannot be read (" + str(e) + "), so continuo cannot tell whether it"
               + " dropped the table of " + relation + "; check the table and the views below it")
    if path is None:
        refuse(KEPT_TABLE, "dbt wrote no run_results.json in " + " or ".join(run_results_paths())
               + ", so continuo cannot tell whether it dropped the table of " + relation
               + "; check the table and the views below it, and that the seed command runs dbt with the"
               + " DBT_TARGET_PATH it is given")
    seed = next((r for r in results if isinstance(r, dict) and str(r.get("unique_id", "")).startswith("seed.")
                 and relation_of(r, relations) == relation), None)
    if seed is None:
        refuse(KEPT_TABLE, "dbt's run results hold no result for the seed " + relation)
    response = seed.get("adapter_response") if isinstance(seed.get("adapter_response"), dict) else {}
    code = str(response.get("code") or seed.get("message") or "").split(" ")[0].upper()
    if code != "CREATE":
        refuse(KEPT_TABLE, "dbt kept the table of " + relation + " and only inserted its rows (" + (code or "no code")
               + "): the full refresh macro did not reach dbt, so the table was not dropped")


def refusal_text(message):
    """The seed load macro's own refusal in a run result's message: the text
    after SEED_LOAD_REFUSAL, on its line, without the end of the error that
    carries it (dbt-trino's `", query_id=...)` after a failed statement; dbt's
    "> in macro ..." lines after a compilation error)."""
    text = message[message.index(SEED_LOAD_REFUSAL) + len(SEED_LOAD_REFUSAL):].split("\n")[0]
    return _TRINO_ERROR_END.sub("", text).strip()


def explain():
    if not os.environ.get("CONTINUO_SEED_LOAD_MACRO"):
        return
    try:
        _, results, relations = read_run_results()
    except (OSError, ValueError, AttributeError) as e:
        logger.warning("cannot read dbt's run results to explain the failed load: %s", e)
        return
    unmarked = unmarked_seed_load(results)
    if unmarked is not None:
        refuse_unmarked(unmarked)
    for r in results:
        if not isinstance(r, dict):
            continue
        message = str(r.get("message") or "")
        if str(r.get("unique_id", "")).startswith("seed.") and REPLACE_UNSUPPORTED_MESSAGE in message.lower():
            relation = relation_of(r, relations) or str(r.get("unique_id"))
            refuse(REPLACE_UNSUPPORTED, "the catalog of " + relation + " cannot replace a table (the connector answered: "
                   + REPLACE_UNSUPPORTED_MESSAGE + "), which continuo's seed load needs to load the seed without dropping"
                   + " its table, so the table was not changed; keep the seed in a catalog whose connector replaces"
                   + " tables, such as Iceberg or Delta Lake")
        if str(r.get("unique_id", "")).startswith("seed.") and SEED_LOAD_REFUSAL in message:
            refuse(SEED_LOAD_REFUSED, refusal_text(message))


def main(argv):
    steps = {"prepare": prepare, "verify": verify, "explain": explain}
    if len(argv) != 2 or argv[1] not in steps:
        logger.error("usage: seed_load.py prepare|verify|explain")
        return 2
    steps[argv[1]]()
    return 0


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stderr, format="continuo seed load: %(message)s", level=logging.INFO)
    sys.exit(main(sys.argv))
