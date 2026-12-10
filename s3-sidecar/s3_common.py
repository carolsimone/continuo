#!/usr/bin/env python3
"""Shared S3 helpers for parse_cache_fetcher.py, the one s3-sidecar step that
reaches the store itself.

Provides URI parsing, env-var validation, and S3 client construction.
"""
import logging
import os
import sys

import boto3


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Parse an ``s3://bucket/key`` URI and return ``(bucket, key)``.

    Raises :class:`ValueError` for non-s3:// URIs, a missing bucket, or a
    missing/empty key (e.g. ``s3://bucket-only`` or ``s3://bucket/``).
    """
    if not uri.startswith("s3://"):
        raise ValueError(f"invalid S3 URI (must start with s3://): {uri!r}")
    bucket, _, key = uri[len("s3://"):].partition("/")
    if not bucket or not key:
        raise ValueError(f"invalid S3 URI (missing bucket or key): {uri!r}")
    return bucket, key


def require_env(name: str, *, logger: logging.Logger) -> str:
    """Return the value of env var *name*, or log an error and exit with code 2.

    The error is logged on *logger*, the calling script's.
    """
    value = os.environ.get(name)
    if not value:
        logger.error("missing required env var %s", name)
        sys.exit(2)
    return value


def make_s3_client():
    """Construct a boto3 S3 client from the four standard env vars.

    Reads ``S3_ENDPOINT_URL``, ``AWS_ACCESS_KEY_ID``, ``AWS_SECRET_ACCESS_KEY``,
    and ``AWS_DEFAULT_REGION``. All four are optional at the env level; boto3
    applies its own credential resolution chain for any that are absent.

    Tests patch ``s3_common.boto3`` to intercept the underlying ``client`` call.
    """
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT_URL"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_DEFAULT_REGION"),
    )
