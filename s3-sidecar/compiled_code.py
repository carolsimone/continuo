#!/usr/bin/env python3
"""Write each node's compiled code into one archive (the compile Job's main container, `outputs`).

The team-image containers before this one run dbt with its target path in the
pod's scratch folders. This continuo-owned container reads the manifest dbt
wrote and writes, as one tar archive, the compiled code of every node that has
any, each as a member of its own named for the node's unique_id: <unique_id>.sql,
or <unique_id>.py for a Python model. The text is the node's compiled_code in
the manifest, the text dbt writes to the node's file under its target path's
compiled/ folder; a node without compiled code (a seed) has no member. The
worker stages the archive out with the Job's other outputs, and
execution-controller stores each member as an object of its own beside the
release's manifest, under compiled/. This container holds no storage keys and
reaches no store.

  COMPILE_MANIFEST_PATH   the manifest.json dbt wrote.
  COMPILED_CODE_ARCHIVE   the archive to write, a file in a scratch folder.

The archive is the same for the same manifest: its members are sorted by name
and carry no time, owner or mode of the pod. It is readable by every user of
the pod.

Exit status: 0 when the archive is written; 2 when a setting is missing; 3 when
the manifest cannot be read; 4 when the archive cannot be written; 5 when the
manifest cannot be read as JSON or names a node whose unique_id cannot name a
file. Nothing is written on 3 or 5.
"""
import io
import json
import logging
import os
import sys
import tarfile
from typing import NamedTuple

logger = logging.getLogger("compiled_code")


class CompiledFile(NamedTuple):
    """One node's compiled code: the file name it is stored under and its text."""
    name: str
    body: bytes


def _require(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        logger.error("missing required env var %s", name)
        sys.exit(2)
    return value


def _usable_unique_id(unique_id: str) -> bool:
    """Whether unique_id can name a file: not empty, no "/" and no control
    character."""
    return bool(unique_id) and "/" not in unique_id and all(ord(c) >= 32 for c in unique_id)


def compiled_files(manifest_body: bytes) -> list[CompiledFile]:
    """The file of each node of the manifest that holds compiled code, sorted by
    name. Exits 5 when the manifest is not a JSON object of nodes or a unique_id
    cannot name a file."""
    try:
        nodes = json.loads(manifest_body).get("nodes") or {}
        if not isinstance(nodes, dict):
            raise ValueError("its nodes are not an object")
    except (ValueError, AttributeError) as exc:
        logger.error("cannot read the compiled code of the manifest's nodes: %s", exc)
        sys.exit(5)
    files = []
    for unique_id, node in nodes.items():
        code = node.get("compiled_code") if isinstance(node, dict) else None
        if not isinstance(code, str) or not code:
            continue
        if not _usable_unique_id(unique_id):
            logger.error("the manifest names a node %r whose unique_id cannot name a file", unique_id)
            sys.exit(5)
        extension = ".py" if node.get("language") == "python" else ".sql"
        files.append(CompiledFile(unique_id + extension, code.encode("utf-8")))
    return sorted(files)


def write_archive(path: str, files: list[CompiledFile]) -> None:
    """Write files as the tar archive at path, readable by every user. Exits 4
    when it cannot be written."""
    try:
        with open(path, "wb") as out, tarfile.open(fileobj=out, mode="w:", format=tarfile.PAX_FORMAT) as tf:
            for f in files:
                info = tarfile.TarInfo(f.name)
                info.size, info.mode, info.mtime = len(f.body), 0o644, 0
                tf.addfile(info, io.BytesIO(f.body))
        os.chmod(path, 0o644)
    except OSError as exc:
        logger.error("cannot write the compiled code archive %s: %s", path, exc)
        sys.exit(4)


def main() -> None:
    manifest_path = _require("COMPILE_MANIFEST_PATH")
    archive = _require("COMPILED_CODE_ARCHIVE")
    try:
        with open(manifest_path, "rb") as f:
            body = f.read()
    except OSError as exc:
        logger.error("cannot read %s: %s", manifest_path, exc)
        sys.exit(3)
    files = compiled_files(body)
    write_archive(archive, files)
    logger.info("wrote the compiled code of %d nodes to %s", len(files), archive)


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(name)s: %(message)s")
    main()
