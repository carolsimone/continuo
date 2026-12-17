import logging
import os
import posixpath
import tempfile

from botocore.exceptions import ClientError

from adapters.sealed_object import SealedObjects, Unreadable, is_sealed_key
from domain.model import ManifestFile, ManifestKind, ManifestRequest
from service.errors import UnreadableStoredFileError

logger = logging.getLogger(__name__)

EXTRAS_OBJECT = "compile-extras.json"
_ABSENT_CODES = {"404", "NoSuchKey", "NotFound"}
_FORBIDDEN_CODES = {"403", "AccessDenied", "Forbidden"}


class S3Source:
    """Downloads manifests from S3 to a local temp dir, returns ManifestFile objects.

    Accepts an explicit list of ManifestRequest within the bucket. Each request
    maps to exactly one ManifestFile; declared_project is propagated onto the
    ManifestFile so the handler can validate that the downloaded manifest
    actually belongs to the declared project, and kind rides along from the
    event so the handler knows which parser to use. The folder that holds the
    object (`<project>/<release_id>/<file>`) is the release that wrote it, and
    rides along as release_id. No S3 listing is performed.

    A dbt manifest is fetched with the compile-extras.json that sits beside it
    (same prefix); a release whose compile wrote none has extras_path "". A
    python contract has no extras object.
    Keys are provided by the release.requested:v1 event payload
    (manifest_keys[].s3_uri stripped to a plain key by the caller).

    image_tag is left empty here; the candidate handler joins the release
    request's per-project image tags onto the nodes.

    A file in a tenant's sealed folder (a dbt manifest and its compile extras,
    which the compile stores in the folder of the tenant's projects) is opened
    with the tenant's key as soon as it is downloaded, so every reader of the
    local file reads its plaintext; one that does not open raises
    UnreadableStoredFileError. Every other file (a contract bundle or an
    ontology a team's CI uploads) is read as it is.
    """

    def __init__(self, bucket: str, env: str, s3_client, keys: list[ManifestRequest], objects: SealedObjects) -> None:
        self._bucket = bucket
        self._env = env
        self._s3 = s3_client
        self._keys = keys
        self._objects = objects
        self._tmpdir = tempfile.TemporaryDirectory()

    def manifest_count(self) -> int:
        return len(self._keys)

    def list_manifests(self) -> list[ManifestFile]:
        result = []
        for request in self._keys:
            local_path = os.path.join(self._tmpdir.name, request.key.replace("/", "_"))
            self._download(request.key, local_path)
            result.append(ManifestFile(
                path=local_path, image_tag="",
                declared_project=request.project, kind=request.kind,
                release_id=posixpath.basename(posixpath.dirname(request.key)),
                size_bytes=os.path.getsize(local_path),
                extras_path=self._download_extras(request) if request.kind == ManifestKind.DBT else "",
            ))
        return result

    def _download(self, key: str, local_path: str) -> None:
        """Download the object at key to local_path, opened in place when it sits in
        a tenant's sealed folder."""
        self._s3.download_file(self._bucket, key, local_path)
        if not is_sealed_key(key):
            return
        with open(local_path, "rb") as f:
            sealed = f.read()
        try:
            plain = self._objects.open(key, sealed)
        except Unreadable as exc:
            raise UnreadableStoredFileError(f"{key} does not open with its tenant's key: {exc}") from exc
        with open(local_path, "wb") as f:
            f.write(plain)

    def _download_extras(self, request: ManifestRequest) -> str:
        """Fetch the extras object beside the request's manifest and return its
        local path, or "" when the object is missing. Any other S3 error
        propagates, as a manifest download failure does, so the message stays
        pending and is redelivered."""
        key = posixpath.join(posixpath.dirname(request.key), EXTRAS_OBJECT)
        local_path = os.path.join(self._tmpdir.name, key.replace("/", "_"))
        fields = {"project": request.project, "key": key}
        try:
            self._download(key, local_path)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in _ABSENT_CODES:
                logger.info(f"no {EXTRAS_OBJECT} beside the manifest: {key}", extra=fields)
                return ""
            if code in _FORBIDDEN_CODES:
                # The object sits beside the manifest just read with the same
                # credentials, so a 403 here is a missing object the credentials
                # may not list.
                logger.warning(
                    f"{key} was refused with {code}: treating it as missing; granting"
                    " topology-controller s3:ListBucket on the manifest prefix turns a"
                    " missing object into a 404",
                    extra=fields,
                )
                return ""
            raise
        return local_path

    def cleanup(self) -> None:
        self._tmpdir.cleanup()
