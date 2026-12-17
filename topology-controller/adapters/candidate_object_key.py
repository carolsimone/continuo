"""The single source of the candidate-object S3 key convention.

Every python node's validation spec for a release lives in its tenant's folder
under one prefix, tenants/<tenant>/candidate-sql/<release_id>/, which
release-controller's retention job and the bucket's lifecycle rule both prune
by, at the key release-controller derives for the node
(pkg/topologyartifact.CandidateObjectKey, in the tenant's folder of
pkg/tenantfiles).
"""


def candidate_object_key(tenant_id: str, release_id: str, unique_id: str, extension: str) -> str:
    return f"tenants/{tenant_id}/candidate-sql/{release_id}/candidate_{unique_id}.{extension}"
