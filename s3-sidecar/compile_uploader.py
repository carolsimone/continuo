#!/usr/bin/env python3
"""Upload what a release's compile Job produced to S3 (the compile Job's main container).

The team-image containers before this one run dbt with its target path in the
pod's scratch folder, and the compile extras script writes compile-extras.json;
this continuo-owned container reads those files and stores them. The team
image has no S3 access. A nonzero exit fails the compile Job, which
release-controller reports as artifact_upload_failed.

  COMPILE_MANIFEST_PATH, MANIFEST_S3_URI
      the manifest.json dbt wrote, stored at <project>/<release_id>/manifest.json.
  COMPILED_CODE_S3_PREFIX
      when set, the folder (an s3:// URI ending in /) where each node's compiled
      code is stored as an object of its own, named for the node's unique_id:
      <unique_id>.sql, or <unique_id>.py for a Python model. The text is the
      node's compiled_code in the manifest, the text dbt writes to the node's
      file under its target path's compiled/ folder; a node without compiled
      code (a seed) has no object.
  PARSE_PROD_LOCAL_PATH, PARSE_PROD_S3_URI
      the release-proven parse cache, under the project's parse-cache prefix,
      for later per-node hydration.
  PARSE_CANDIDATE_LOCAL_PATH, PARSE_CANDIDATE_S3_URI
      the candidate release's own parse cache, beside its manifest.
  COMPILE_EXTRAS_LOCAL_PATH, COMPILE_EXTRAS_S3_URI
      compile-extras.json (the seed hashes, headers and column types, the
      project flags and the dbt package versions), beside the manifest.

Each optional pair is independent: an absent URI means that file is not
produced in this context and is skipped; a URI present without a readable
local file is a hard error, since the Job claimed to produce it.

Exit status: 0 when every file is stored; 2 when a setting is missing or
malformed; 3 when a file cannot be read; 4 when an upload fails; 5 when the
manifest cannot be read as JSON or names a node whose unique_id cannot name an
object. Nothing is uploaded on 2 for the manifest pair or on 5.
"""
import json
import logging
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple

import s3_common

logger = logging.getLogger("compile_uploader")

UPLOADERS = 10  # boto3's default connection pool size per client


def _parse_uri(uri: str, name: str) -> tuple[str, str]:
    try:
        return s3_common.parse_s3_uri(uri)
    except ValueError as exc:
        logger.error("invalid %s: %s", name, exc)
        sys.exit(2)


def _read(path: str) -> bytes:
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError as exc:
        logger.error("cannot read %s: %s", path, exc)
        sys.exit(3)


def _try_put(s3, bucket: str, key: str, body: bytes, source: str) -> str | None:
    """Stores body at s3://bucket/key and returns None, or what failed."""
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body)
    except Exception as exc:  # noqa: BLE001 - any boto3 failure is terminal here
        return f"S3 upload of {source} to s3://{bucket}/{key} failed: {exc}"
    return None


def _put(s3, bucket: str, key: str, body: bytes, source: str) -> None:
    if failure := _try_put(s3, bucket, key, body, source):
        logger.error("%s", failure)
        sys.exit(4)
    logger.info("uploaded %s -> s3://%s/%s", source, bucket, key)


def _upload_optional(s3, local_env: str, uri_env: str) -> None:
    """Upload one optional file: both envs present uploads it (a missing local
    file is a hard error: the Job claimed to produce it); no URI skips it."""
    uri = os.environ.get(uri_env, "")
    if not uri:
        return
    bucket, key = _parse_uri(uri, uri_env)
    local = os.environ.get(local_env, "")
    _put(s3, bucket, key, _read(local), local)


class CompiledObject(NamedTuple):
    """The object that holds one node's compiled code."""
    key: str
    body: bytes
    unique_id: str


def _usable_unique_id(unique_id: str) -> bool:
    """Whether unique_id can name an object in the compiled code folder: not
    empty, no "/" and no control character."""
    return bool(unique_id) and "/" not in unique_id and all(ord(c) >= 32 for c in unique_id)


def compiled_objects(manifest_body: bytes, key_prefix: str) -> list[CompiledObject]:
    """The object of each node of the manifest that holds compiled code, its
    key under key_prefix. Exits 5 when the manifest is not a JSON object of
    nodes or a unique_id cannot name an object."""
    try:
        nodes = json.loads(manifest_body).get("nodes") or {}
        if not isinstance(nodes, dict):
            raise ValueError("its nodes are not an object")
    except (ValueError, AttributeError) as exc:
        logger.error("cannot read the compiled code of the manifest's nodes: %s", exc)
        sys.exit(5)
    objects = []
    for unique_id, node in sorted(nodes.items()):
        code = node.get("compiled_code") if isinstance(node, dict) else None
        if not isinstance(code, str) or not code:
            continue
        if not _usable_unique_id(unique_id):
            logger.error("the manifest names a node %r whose unique_id cannot name an object", unique_id)
            sys.exit(5)
        extension = ".py" if node.get("language") == "python" else ".sql"
        objects.append(CompiledObject(key_prefix + unique_id + extension, code.encode("utf-8"), unique_id))
    return objects


def _upload_compiled(s3, bucket: str, key_prefix: str, objects: list[CompiledObject]) -> None:
    """Store every compiled object, UPLOADERS at a time; any failure exits 4."""
    def put(obj: CompiledObject) -> str | None:
        return _try_put(s3, bucket, obj.key, obj.body, "the compiled code of " + obj.unique_id)

    with ThreadPoolExecutor(max_workers=UPLOADERS) as pool:
        failures = [f for f in pool.map(put, objects) if f]
    if failures:
        logger.error("%s (%d of %d uploads failed)", failures[0], len(failures), len(objects))
        sys.exit(4)
    logger.info("uploaded the compiled code of %d nodes -> s3://%s/%s", len(objects), bucket, key_prefix)


def main() -> None:
    path = s3_common.require_env("COMPILE_MANIFEST_PATH", caller="compile_uploader")
    bucket, key = _parse_uri(s3_common.require_env("MANIFEST_S3_URI", caller="compile_uploader"), "MANIFEST_S3_URI")
    body = _read(path)

    compiled = []
    compiled_bucket = key_prefix = ""
    if prefix := os.environ.get("COMPILED_CODE_S3_PREFIX", ""):
        compiled_bucket, key_prefix = _parse_uri(prefix, "COMPILED_CODE_S3_PREFIX")
        if not key_prefix.endswith("/"):
            logger.error("invalid COMPILED_CODE_S3_PREFIX: %r does not end in /", prefix)
            sys.exit(2)
        compiled = compiled_objects(body, key_prefix)

    s3 = s3_common.make_s3_client()
    _put(s3, bucket, key, body, path)
    if compiled:
        _upload_compiled(s3, compiled_bucket, key_prefix, compiled)
    _upload_optional(s3, "PARSE_PROD_LOCAL_PATH", "PARSE_PROD_S3_URI")
    _upload_optional(s3, "PARSE_CANDIDATE_LOCAL_PATH", "PARSE_CANDIDATE_S3_URI")
    _upload_optional(s3, "COMPILE_EXTRAS_LOCAL_PATH", "COMPILE_EXTRAS_S3_URI")


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(name)s: %(message)s")
    main()
