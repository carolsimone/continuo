"""The steps around the load of a seed whose task overrides its full refresh setting.

execution-controller runs this script in the team container, in a writable
copy of the project, with the Python on the image's PATH:

  prepare  reads macro-paths from dbt_project.yml, stops when the project
           already defines a macro named should_full_refresh, writes the full
           refresh macro (CONTINUO_FULL_REFRESH_MACRO) into the first macro
           path under a file name the project does not use, and removes the run results a previous dbt command left.
  verify   reads dbt's run_results.json (the first of the paths
           CONTINUO_FULL_REFRESH_RUN_RESULTS lists, a JSON array, that exists)
           and requires the result of the seed whose relation
           CONTINUO_FULL_REFRESH_RELATION names to report CREATE: dbt dropped
           and created the table rather than inserting into it. A result's
           relation is its relation_name, or, since dbt states none for a
           seed, the schema and alias of its node in the manifest.json dbt
           wrote beside the run results.

A step that refuses writes "<failure_reason>: <message>" to the container's
termination message (CONTINUO_FULL_REFRESH_TERMINATION_LOG, default
/dev/termination-log), logs the message on stderr and exits 3. The reason is
seed_full_refresh_macro_conflict or seed_full_refresh_kept_table, values of
the failure_reason vocabulary that execution-controller reads back.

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

logger = logging.getLogger("continuo.full_refresh")

MACRO_CONFLICT = "seed_full_refresh_macro_conflict"
KEPT_TABLE = "seed_full_refresh_kept_table"
MACRO_FILE_STEM = "continuo_full_refresh"
REFUSED_EXIT = 3

_DEFINES_MACRO = re.compile(r"\{%-?\s*macro\s+should_full_refresh\s*\(")
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)
_MACRO_PATHS_KEY = re.compile(r"^macro-paths\s*:\s*(.*?)\s*(?:#.*)?$")


def refuse(reason, message):
    """Write reason and message to the termination message and stop the container."""
    path = os.environ.get("CONTINUO_FULL_REFRESH_TERMINATION_LOG", "/dev/termination-log")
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
        value = m.group(1)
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
        loaded = yaml.safe_load(text)
        declared = loaded.get("macro-paths") if isinstance(loaded, dict) else None
    if isinstance(declared, str):
        declared = [declared]
    paths = [p for p in (declared or []) if isinstance(p, str) and p.strip()]
    return paths or ["macros"]


def files_defining_the_macro(paths):
    """The project files under paths that define a macro named should_full_refresh,
    outside a Jinja comment."""
    found = []
    for root in paths:
        for directory, _, names in os.walk(root):
            for name in sorted(names):
                if not name.endswith(".sql"):
                    continue
                path = os.path.join(directory, name)
                with open(path, encoding="utf-8", errors="replace") as f:
                    if _DEFINES_MACRO.search(_JINJA_COMMENT.sub("", f.read())):
                        found.append(os.path.normpath(path))
    return sorted(found)


def unused_macro_file(directory):
    """The first of continuo_full_refresh.sql, continuo_full_refresh_1.sql, ...
    that directory does not hold, so no project file is overwritten."""
    candidate, n = os.path.join(directory, MACRO_FILE_STEM + ".sql"), 0
    while os.path.exists(candidate):
        n += 1
        candidate = os.path.join(directory, MACRO_FILE_STEM + "_" + str(n) + ".sql")
    return candidate


def run_results_paths():
    return json.loads(os.environ.get("CONTINUO_FULL_REFRESH_RUN_RESULTS", "[]"))


def prepare():
    paths = macro_paths("dbt_project.yml")
    found = files_defining_the_macro(paths)
    if found:
        refuse(MACRO_CONFLICT, "the project already defines a macro named should_full_refresh (" + ", ".join(found)
               + "), so continuo cannot add its full refresh macro; remove that macro, or set +full_refresh: true on the seed")
    os.makedirs(paths[0], exist_ok=True)
    with open(unused_macro_file(paths[0]), "x", encoding="utf-8") as f:
        f.write(os.environ["CONTINUO_FULL_REFRESH_MACRO"])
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
    except (OSError, ValueError):
        return {}
    return {uid: (str(n.get("schema", "")) + "." + str(n.get("alias") or n.get("name", ""))).lower()
            for uid, n in nodes.items() if isinstance(n, dict)}


def relation_of(result, relations):
    """The <schema>.<table> a run result loaded, lower case: from its
    relation_name when dbt states one, else from the manifest dbt wrote beside
    the run results (dbt states no relation_name for a seed)."""
    parts = [p.strip('"`[]') for p in (result.get("relation_name") or "").split(".")]
    if len(parts) >= 2:
        return ".".join(parts[-2:]).lower()
    return relations.get(result.get("unique_id"), "")


def verify():
    relation = os.environ["CONTINUO_FULL_REFRESH_RELATION"].lower()
    path = next((p for p in run_results_paths() if os.path.isfile(p)), None)
    if path is None:
        refuse(KEPT_TABLE, "dbt wrote no run_results.json in " + " or ".join(run_results_paths())
               + ", so continuo cannot tell whether it dropped the table of " + relation
               + "; check the table and the views below it, and that the seed command runs dbt with the"
               + " DBT_TARGET_PATH it is given")
    with open(path, encoding="utf-8") as f:
        results = json.load(f).get("results") or []
    relations = relations_by_node(os.path.join(os.path.dirname(path), "manifest.json"))
    seed = next((r for r in results if str(r.get("unique_id", "")).startswith("seed.") and relation_of(r, relations) == relation), None)
    if seed is None:
        refuse(KEPT_TABLE, "dbt's run results hold no result for the seed " + relation)
    response = seed.get("adapter_response") or {}
    code = str(response.get("code") or seed.get("message") or "").split(" ")[0].upper()
    if code != "CREATE":
        refuse(KEPT_TABLE, "dbt kept the table of " + relation + " and only inserted its rows (" + (code or "no code")
               + "): the full refresh macro did not reach dbt, so the table was not dropped")


def main(argv):
    steps = {"prepare": prepare, "verify": verify}
    if len(argv) != 2 or argv[1] not in steps:
        logger.error("usage: full_refresh.py prepare|verify")
        return 2
    steps[argv[1]]()
    return 0


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stderr, format="continuo full refresh: %(message)s", level=logging.INFO)
    sys.exit(main(sys.argv))
