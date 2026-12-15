#!/usr/bin/env python3
"""Write compile-extras.json for a dbt compile.

Runs with the team image's own Python, the one that runs dbt, so it depends only on
the standard library and PyYAML (a dbt-core dependency) and keeps Python 3.9 syntax.

For one compiled project it records what the manifest does not carry about its seeds
and its dbt install: for each seed the SHA-256 of the raw file bytes, the CSV header
and the configured column types, plus the dbt_project.yml flags and the versions of
the installed dbt distributions. The output is deterministic JSON (sorted keys):

    {"version": 1, "project": str, "release_id": str,
     "seeds": {<seed unique_id>: {"sha256": hex, "header": [str], "column_types": {str: str}}},
     "project_flags": {...}, "packages": {<distribution>: <version>}}

With --seed-checks-out it also writes, as one tar archive, a seed check file for
each seed, the member <seed unique_id>.json: the seed's CSV text, its delimiter
and its configured column types, which a release check's seed check reads, since
the check builds the seed's table with no rows:

    {"version": 1, "csv": str, "delimiter": str, "column_types": {str: str}}

The archive is the same for the same project: its members are sorted by name and
carry no time, owner or mode of the pod. Each seed file is read once for both
outputs.

Usage: compile_extras.py --manifest PATH --project-dir DIR --project NAME
                         --release-id ID --out PATH [--seed-checks-out PATH]
A relative DIR is read from the working directory. The outputs are readable by
every user (mode 644), since the worker's stage-out step, which hands them to
execution-controller, runs as another user than the team image.
Exit status: 0 on success, 1 (with one logged line) otherwise.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import sys
import tarfile
from importlib import metadata

import yaml

logger = logging.getLogger("compile_extras")

SCHEMA_VERSION = 1
SEED_CHECK_VERSION = 1


class UnusableSeedId(ValueError):
    """A seed's unique_id cannot name a file of the seed checks archive."""


def _version(dist: str) -> str | None:
    """The installed version of a distribution, or None when it is not installed."""
    try:
        return metadata.version(dist)
    except metadata.PackageNotFoundError:
        return None


def installed_packages(adapter_type: str) -> dict[str, str]:
    """Versions of the installed dbt distributions: dbt-core, dbt-adapters, dbt-common
    and the adapter named by adapter_type. A distribution that is not installed is left out."""
    names = ["dbt-core", "dbt-adapters", "dbt-common"]
    if adapter_type:
        names.append("dbt-" + adapter_type)
    versions = {}
    for name in names:
        version = _version(name)
        if version is not None:
            versions[name] = version
    return versions


def seed_header(data: bytes, delimiter: str) -> list[str]:
    """The first CSV row of a seed's raw bytes, decoded as UTF-8 with a leading BOM
    dropped. An empty file has no header."""
    text = data.decode("utf-8-sig")
    row = next(csv.reader(io.StringIO(text, newline=""), delimiter=delimiter), [])
    return list(row)


def _seed_root(node: dict, project: dict, project_dir: str) -> str:
    """The directory a seed's original_file_path is relative to: the manifest's
    root_path when the node carries one, the installed package's directory for a seed
    of a dbt package, otherwise the project directory."""
    if node.get("root_path"):
        return node["root_path"]
    package = node.get("package_name")
    if package and package != project.get("name"):
        install_path = project.get("packages-install-path") or "dbt_packages"
        return os.path.join(project_dir, install_path, package)
    return project_dir


def _usable_file_name(unique_id: str) -> bool:
    """Whether unique_id can name a file: not empty, no "/" and no control character."""
    return bool(unique_id) and "/" not in unique_id and all(ord(c) >= 32 for c in unique_id)


def seed_check_file(raw: bytes, delimiter: str, column_types: dict) -> bytes:
    """A seed's check file: its CSV text, delimiter and column types, as canonical JSON."""
    doc = {"version": SEED_CHECK_VERSION, "csv": raw.decode("utf-8"), "delimiter": delimiter,
           "column_types": column_types}
    return json.dumps(doc, sort_keys=True).encode("utf-8")


def build_extras(manifest: dict, project_dir: str, project_name: str, release_id: str,
                 seed_checks: "dict | None" = None) -> dict:
    """The compile-extras document for a parsed manifest and its dbt project directory.

    When seed_checks is a dict, each seed's check file goes into it too, by its
    member name; a seed whose unique_id cannot name a file raises UnusableSeedId.
    """
    with open(os.path.join(project_dir, "dbt_project.yml"), "rb") as f:
        project = yaml.safe_load(f) or {}

    seeds = {}
    for unique_id, node in (manifest.get("nodes") or {}).items():
        if node.get("resource_type") != "seed":
            continue
        path = os.path.join(_seed_root(node, project, project_dir), node["original_file_path"])
        with open(path, "rb") as f:
            raw = f.read()
        config = node.get("config") or {}
        delimiter = config.get("delimiter") or ","
        column_types = dict(config.get("column_types") or {})
        seeds[unique_id] = {
            "sha256": hashlib.sha256(raw).hexdigest(),
            "header": seed_header(raw, delimiter),
            "column_types": column_types,
        }
        if seed_checks is not None:
            if not _usable_file_name(unique_id):
                raise UnusableSeedId(f"the manifest names a seed {unique_id!r} whose unique_id cannot name a file")
            seed_checks[unique_id + ".json"] = seed_check_file(raw, delimiter, column_types)

    adapter_type = (manifest.get("metadata") or {}).get("adapter_type") or ""
    return {
        "version": SCHEMA_VERSION,
        "project": project_name,
        "release_id": release_id,
        "seeds": seeds,
        "project_flags": dict(project.get("flags") or {}),
        "packages": installed_packages(adapter_type),
    }


def write_archive(path: str, files: dict) -> None:
    """Write files, member name to bytes, as the tar archive at path: sorted, no time, owner or
    pod mode, readable by every user."""
    with open(path, "wb") as out, tarfile.open(fileobj=out, mode="w:", format=tarfile.PAX_FORMAT) as tf:
        for name in sorted(files):
            body = files[name]
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.mtime = len(body), 0o644, 0
            tf.addfile(info, io.BytesIO(body))
    os.chmod(path, 0o644)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Write compile-extras.json for a dbt compile.")
    parser.add_argument("--manifest", required=True, help="path of the compiled manifest.json")
    parser.add_argument("--project-dir", required=True, help="the dbt project directory")
    parser.add_argument("--project", required=True, help="the project being compiled")
    parser.add_argument("--release-id", required=True, help="the release being compiled")
    parser.add_argument("--out", required=True, help="path of the compile-extras.json to write")
    parser.add_argument("--seed-checks-out", help="path of the seed checks archive to write")
    args = parser.parse_args(argv)

    if _version("dbt-core") is None:
        logger.error(
            "dbt-core is not installed in %s: this script needs the Python that runs dbt",
            sys.executable,
        )
        return 1
    project_file = os.path.join(args.project_dir, "dbt_project.yml")
    if not os.path.isfile(project_file):
        logger.error("dbt project file %s does not exist", project_file)
        return 1
    if not os.path.isfile(args.manifest):
        logger.error("there is no manifest at %s: the compile command wrote it elsewhere or not at all", args.manifest)
        return 1
    try:
        with open(args.manifest, "rb") as f:
            manifest = json.load(f)
        seed_checks = {} if args.seed_checks_out else None
        doc = build_extras(manifest, args.project_dir, args.project, args.release_id, seed_checks)
    except UnusableSeedId as exc:
        logger.error("%s", exc)
        return 1
    except (OSError, ValueError, KeyError, TypeError, csv.Error, yaml.YAMLError) as exc:
        logger.error("cannot build the compile extras from %s: %s: %s", args.manifest, type(exc).__name__, exc)
        return 1
    try:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(doc, f, sort_keys=True)
        # The worker's stage-out step, which hands the file over, runs as another user.
        os.chmod(args.out, 0o644)
    except OSError as exc:
        logger.error("cannot write %s: %s", args.out, exc)
        return 1
    if seed_checks is not None:
        try:
            write_archive(args.seed_checks_out, seed_checks)
        except OSError as exc:
            logger.error("cannot write the seed checks archive %s: %s", args.seed_checks_out, exc)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
