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

The archive is the same for the same project: its members are written in name
order and carry no time, owner or mode of the pod. Each seed file is read once for
both outputs, and each member is written as soon as it is built, so the script
holds one seed in memory at a time.

A seed check file must fit what execution-controller stores of one archive member
(SEED_CHECK_FILE_MAX_BYTES) and the archive what the worker hands over of one
output (SEED_CHECKS_ARCHIVE_MAX_BYTES). A seed whose file would pass either limit
gets a file that holds only its CSV header, and a "values_left_out" key saying
why; a warning names it. Its check then confirms only that its candidate table
is empty, and the compile goes on.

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

# The largest seed check file: execution-controller refuses an archive member
# larger than this (maxMemberBytes in execution-controller/adapters/s3/file_store.go).
SEED_CHECK_FILE_MAX_BYTES = 64 << 20
# The largest seed checks archive: the worker refuses an output larger than
# 1 GiB (workerprotocol.MaxOutputBytes); 1 MiB of it stays free for the files
# that keep only their header.
SEED_CHECKS_ARCHIVE_MAX_BYTES = (1 << 30) - (1 << 20)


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


def header_only_check_file(raw: bytes, delimiter: str, column_types: dict, why: str) -> bytes:
    """A seed's check file that holds only its CSV header, with why its values are left out."""
    buf = io.StringIO()
    csv.writer(buf, delimiter=delimiter, lineterminator="\n").writerow(seed_header(raw, delimiter))
    doc = {"version": SEED_CHECK_VERSION, "csv": buf.getvalue(), "delimiter": delimiter,
           "column_types": column_types, "values_left_out": why}
    return json.dumps(doc, sort_keys=True).encode("utf-8")


def _blocks(n: int) -> int:
    """n bytes rounded up to whole 512-byte tar blocks."""
    return -(-n // tarfile.BLOCKSIZE) * tarfile.BLOCKSIZE


class SeedChecksArchive:
    """The seed checks archive at path, written one member at a time.

    add writes a seed's check file at once; the caller adds the seeds in member
    name order. close finishes the archive, readable by every user; abort
    removes what was written.
    """

    def __init__(self, path: str):
        self.path = path
        self._out = open(path, "wb")
        self._tar = tarfile.open(fileobj=self._out, mode="w:", format=tarfile.PAX_FORMAT)

    def add(self, unique_id: str, raw: bytes, delimiter: str, column_types: dict) -> None:
        """Write the check file of the seed unique_id, or one that holds only its header when
        the whole file would pass SEED_CHECK_FILE_MAX_BYTES or the archive
        SEED_CHECKS_ARCHIVE_MAX_BYTES. A unique_id that cannot name a file raises UnusableSeedId."""
        if not _usable_file_name(unique_id):
            raise UnusableSeedId(f"the manifest names a seed {unique_id!r} whose unique_id cannot name a file")
        name = unique_id + ".json"
        body = seed_check_file(raw, delimiter, column_types)
        why = ""
        if len(body) > SEED_CHECK_FILE_MAX_BYTES:
            why = (f"the seed's check file would hold {len(body)} bytes, more than the "
                   f"{SEED_CHECK_FILE_MAX_BYTES} bytes a file of the seed checks archive may hold")
        elif self._size_with(name, len(body)) > SEED_CHECKS_ARCHIVE_MAX_BYTES:
            why = (f"the project's seed checks archive would pass the {SEED_CHECKS_ARCHIVE_MAX_BYTES} "
                   "bytes it may hold")
        if why:
            logger.warning("seed %s: its values are not checked in a release check: %s; its check confirms "
                           "only that its candidate table is empty", unique_id, why)
            body = header_only_check_file(raw, delimiter, column_types, why)
        info = tarfile.TarInfo(name)
        info.size, info.mode, info.mtime = len(body), 0o644, 0
        self._tar.addfile(info, io.BytesIO(body))

    def _size_with(self, name: str, size: int) -> int:
        """The archive's size once it holds one more member of size bytes named name: what is
        written, the member's headers (a PAX header with the name, and the member's own) and
        body, the end markers, and the padding of the last record."""
        headers = 3 * tarfile.BLOCKSIZE + _blocks(len(name.encode("utf-8")))
        return self._out.tell() + headers + _blocks(size) + 2 * tarfile.BLOCKSIZE + tarfile.RECORDSIZE

    def close(self) -> None:
        self._tar.close()
        self._out.close()
        os.chmod(self.path, 0o644)

    def abort(self) -> None:
        try:
            self._tar.close()
        except (OSError, tarfile.TarError):
            pass
        self._out.close()
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass


def build_extras(manifest: dict, project_dir: str, project_name: str, release_id: str,
                 seed_checks: SeedChecksArchive | None = None) -> dict:
    """The compile-extras document for a parsed manifest and its dbt project directory.

    The seeds are read in the name order of their check files. When seed_checks is
    an archive, each seed's check file is written into it too, as soon as the seed
    is read; a seed whose unique_id cannot name a file raises UnusableSeedId.
    """
    with open(os.path.join(project_dir, "dbt_project.yml"), "rb") as f:
        project = yaml.safe_load(f) or {}

    seeds = {}
    nodes = (manifest.get("nodes") or {}).items()
    for unique_id, node in sorted(nodes, key=lambda item: item[0] + ".json"):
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
            seed_checks.add(unique_id, raw, delimiter, column_types)

    adapter_type = (manifest.get("metadata") or {}).get("adapter_type") or ""
    return {
        "version": SCHEMA_VERSION,
        "project": project_name,
        "release_id": release_id,
        "seeds": seeds,
        "project_flags": dict(project.get("flags") or {}),
        "packages": installed_packages(adapter_type),
    }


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
    seed_checks = None
    try:
        with open(args.manifest, "rb") as f:
            manifest = json.load(f)
        if args.seed_checks_out:
            seed_checks = SeedChecksArchive(args.seed_checks_out)
        doc = build_extras(manifest, args.project_dir, args.project, args.release_id, seed_checks)
        if seed_checks is not None:
            seed_checks.close()
    except UnusableSeedId as exc:
        _abort(seed_checks)
        logger.error("%s", exc)
        return 1
    except (OSError, ValueError, KeyError, TypeError, csv.Error, yaml.YAMLError, tarfile.TarError) as exc:
        _abort(seed_checks)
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
    return 0


def _abort(seed_checks: SeedChecksArchive | None) -> None:
    """Remove the seed checks archive a failed run began, so no partial archive is left."""
    if seed_checks is not None:
        seed_checks.abort()


if __name__ == "__main__":
    sys.exit(main())
