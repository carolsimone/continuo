"""A Python node's validation spec: the object its validation Job fetches.

The release check builds each changed node as an empty table. A Python node has
no SELECT to shape that table from, so its spec declares the node's output
columns and physical-layout config, and the read queries the validation runtime
bind-checks. The reads are the node's declared read queries exactly as its
contract writes them: the runtime points each read at the release's own tables
itself. The spec lives at the key release-controller derives from the tenant,
the release id, the node's unique_id and its node_type
(pkg/topologyartifact.CandidateObjectKey), so the topology carries no reference
to it.

A dbt node has no spec: its validation Job reads dbt's own compiled SQL.
"""
from domain.model import ManifestNode
from service.ports import CandidateSpecUploaderPort
from service.release_timings import ReleaseTimings, Stage


class PythonSpecBuilder:
    def __init__(self, uploader: CandidateSpecUploaderPort) -> None:
        self._uploader = uploader

    def build(self, node: ManifestNode, *, tenant_id: str, release_id: str, timings: ReleaseTimings) -> None:
        """Upload the spec of the Python node `node` of tenant `tenant_id`'s
        release `release_id`, timed
        as one run of the candidate_upload stage that reads no memory. Raises on
        upload failure; the caller never publishes a release whose specs did not
        land."""
        spec = {
            "reads": list(node.dependency_sqls),
            "output_columns": node.output_columns,
            "config": node.config,
        }
        if node.csv_source:
            # The runner range-fetches the file's header and checks it against
            # output_columns before building the table.
            spec["csv_source"] = node.csv_source
        with timings.stage(Stage.CANDIDATE_UPLOAD, sample_memory=False, nodes=1):
            self._uploader.upload(
                tenant_id=tenant_id,
                release_id=release_id,
                unique_id=node.unique_id,
                spec=spec,
            )
