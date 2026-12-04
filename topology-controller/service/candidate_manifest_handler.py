import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from continuo_contracts import ontology_check
from continuo_contracts.ontology_check import RELEASE_RULES, Finding
from domain.exceptions import (
    InvalidCompiledSqlError,
    InvalidOdcsBundleError,
    InvalidOntologyError,
    UnqualifiedTableReferenceError,
)
from domain.external import SystemRelations, unknown_external_nodes
from domain.model import (
    DEFAULT_TENANT_ID,
    ExcludedModel,
    FailedNode,
    ManifestFile,
    ManifestKind,
    ManifestNode,
    NodeRegistry,
    NodeType,
    ProjectProvenance,
    TableRef,
)
from service.candidate_artifacts import CandidateArtifactBuilder, RewriteContext
from service.code_bundle import build_code_bundle
from service.contract_bundle import (
    StoredContract,
    build_contract_bundle,
    invalid_contract_reads,
    shared_unique_ids,
    store_contracts,
)
from service.contract_validation import ContractValidator
from service.contracts_library import LIBRARY_VERSION
from service.errors import ContractGenerationError
from service.manifest_parsers import parser_for
from service.ontology_binding import ReleaseOntology, bind_contract, load_release_ontology, ontology_envelope
from service.ports import (
    CandidatePublisherPort,
    ClockPort,
    CodeBundleUploaderPort,
    ContractBundleWriterPort,
    ManifestSourcePort,
    MemoryProbePort,
    NoReleaseObserver,
    ReleaseObserverPort,
    TopologyArtifactWriterPort,
)
from service.release_timings import FailureStage, ReleaseOutcome, ReleaseTimings, Stage
from service.resolver import resolve_upstream_deps
from service.rewriter import candidate_schema_name
from service.table_refs import referenced_tables
from domain.contract_vocabulary import ParseFailureKind

logger = logging.getLogger(__name__)

# How many characters of a text UTF-8 cannot encode a failure shows, escaped.
_UNENCODABLE_SHOWN = 500

_NO_IMAGE_TAGS = (
    "the release request carries no image_tags, so no node can be given the "
    "image it runs in"
)


def _no_progress() -> None:
    """The progress callback of a handler nobody watches."""


def _highest_precedence(kinds: list[ParseFailureKind]) -> ParseFailureKind:
    """The release-level kind for a set of per-node kinds: the first in contract
    declaration order, which is the precedence the contract defines."""
    order = list(ParseFailureKind)
    return min(kinds, key=order.index)


def _summary(failed: list[FailedNode]) -> str:
    noun = "node" if len(failed) == 1 else "nodes"
    return f"{len(failed)} {noun} failed to parse: " + ", ".join(sorted(n.node_id for n in failed))


def _failed_node_order(node: FailedNode) -> tuple[str, ...]:
    """The place of a failed node in the publish: by node id, file path and kind,
    then by every other field so that two nodes agreeing on those three still
    have one order, whatever order the manifests came in."""
    return (node.node_id, node.file_path, str(node.kind), node.project, str(node.node_type), node.detail)


def _encodable(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _unencodable_text(detail: str, failed_nodes: Sequence[FailedNode]) -> str | None:
    """The first text of a failure that UTF-8 cannot encode (a lone surrogate, as a
    contract or an ontology that came from JSON can quote), or None when every text of it
    can be. The event that reports a failure is encoded as UTF-8, so a failure with such
    a text cannot be published."""
    texts = [detail]
    for node in failed_nodes:
        texts.extend((node.node_id, node.project, node.file_path, node.detail))
    return next((text for text in texts if not _encodable(text)), None)


def _unreadable_manifest_detail(mf: ManifestFile, exc: Exception) -> str:
    """The detail of a release whose manifest cannot be read as a whole. A bundle
    error carries a message written for the operator, so it is the detail as it
    is, led by the project it belongs to; any other parse error is named by its
    type and arguments, which is all a KeyError or a JSON error says."""
    if isinstance(exc, InvalidOdcsBundleError):
        return f"{mf.declared_project or mf.path}: {exc.detail}"
    return f"{mf.path}: {exc!r}"


def _artifact_entry(node: ManifestNode) -> dict:
    """The topology artifact's entry for one node: its identity, the relation it
    stands for, the project and image that run it, its schedule and the
    unique_ids it reads. An optional key is present only when the node sets
    it: `image_digest` (a node whose project's image has a digest),
    `materialized` (every dbt node but a test), `full_refresh` (a seed that
    configures one), `seed_columns` (a seed whose compile extras list its
    header), and `manifest_unique_id` and `manifest_release_id` (every dbt node:
    the node's id in its manifest and the release whose compile Job wrote that
    manifest, which together name the node's compiled code object)."""
    entry = {
        "unique_id":           node.unique_id,
        "schema_name":         node.schema_name,
        "table_name":          node.table_name,
        "resolved_relation_id": node.resolved_relation_id,
        "project_name":        node.project_name,
        "node_type":           node.node_type,
        "test_count":          node.test_count,
        "content_hash":        node.content_hash,
        "image_tag":           node.image_tag,
        "original_file_path":  node.original_file_path,
        "upstream_unique_ids": [
            dep.unique_id for dep in node.upstream_deps
        ],
        "schedule":            node.schedule_name,
    }
    if node.secret_ref:
        entry["secret_ref"] = node.secret_ref
    if node.image_digest:
        entry["image_digest"] = node.image_digest
    if node.manifest_unique_id:
        entry["manifest_unique_id"] = node.manifest_unique_id
    if node.manifest_release_id:
        entry["manifest_release_id"] = node.manifest_release_id
    if node.timeout_seconds:
        entry["timeout_seconds"] = node.timeout_seconds
    if node.relation_name:
        entry["relation_name"] = node.relation_name
    if node.seed_columns_hash:
        entry["seed_columns_hash"] = node.seed_columns_hash
    if node.materialized:
        entry["materialized"] = node.materialized
    if node.full_refresh is not None:
        entry["full_refresh"] = node.full_refresh
    if node.seed_columns:
        entry["seed_columns"] = node.seed_columns
    return entry


class CandidateManifestHandler:
    """Parses a per-release set of dbt manifests and Python bundles, with
    the contract of each dbt and python node, writes the resolved candidate
    topology to S3 as the release's topology artifact, and publishes a
    reference to it back to release-controller.

    Every node carries its project's image tag from the release request
    (image_tags), the map release-controller assembled when it activated the
    release; a project the map names no tag for keeps an empty tag. A request
    with no image_tags at all fails the release as internal before anything is
    fetched. A project whose image has a digest in the request's image_digests
    gives it to each of its nodes too, so a Job runs the node's image by that
    digest; a project without one leaves its nodes' digest empty. The
    registry is built in-memory solely for dependency resolution and is not
    persisted anywhere.

    Each node's candidate artifact — the object its validation Job fetches to
    build it as an empty table — is built and uploaded by the artifact_builders
    entry selected by the node's runtime, at the key release-controller derives
    from the release id, the node's unique_id and its node_type; the topology
    artifact carries no reference to it.

    A single code-bundle document (one per release, covering every published
    node plus the shared-code units they depend on, the tracked dbt tests, and
    each dbt project's provenance with the image tag the request names for it)
    is uploaded via bundle_uploader, then the release's contract bundle via
    contract_bundle_writer (the stored form and hash of each dbt and
    Python contract, with the tables its node's SQL or read queries name
    and, for a dbt contract, the reads it declares, and the provenance of each
    Python project), then the topology artifact via artifact_writer, and
    only then is the outcome published, so a published reference never
    dangles. Every release that publishes ok writes a contract bundle, one with
    no contract included. An empty release (no manifests) writes an empty
    contract bundle and an artifact with no nodes and publishes an empty
    code_bundle_uri.

    A write that fails with an S3 outage (is_infrastructure_error: S3
    unreachable, a 5xx) propagates to the consumer, which pauses and redelivers
    the same message; nothing is published, so the release waits in parsing.
    Any other write failure publishes status=failed with kind internal. So does
    a contract, dbt or python, the library refuses to store for any other
    reason: it passed every check, so that is a defect, counted and reported
    as internal. A parse that raises ContractGenerationError (the contracts
    library failed on a dbt manifest in a way the manifest does not explain)
    is a defect too, reported as internal, never as invalid_artifact.

    Failures publish status=failed with a typed failure_kind and return
    normally so the consumer ACKs. A node whose SQL sqlglot cannot parse, or
    that references a relation without a schema, is collected rather than
    fatal on first sight, and so is a contract, a dbt node's or a python
    node's, that the parse of its manifest or bundle finds invalid (the parse
    reports it as a failed node, with its own failure kind) and a contract
    that cannot list as <schema>.<table> a table its node's SQL names, or that
    a dbt contract declares it reads (invalid_contract, found by the resolve
    step, which has the tables each node reads): every valid node is resolved,
    then one publish_failed carries the whole failed set of every manifest
    (failure_kind by contract precedence) so the operator sees every broken
    node at once, in node id order whatever the order of the manifests. An
    unreadable, empty, or wrong-project artifact (and a manifest of an
    unknown kind) is invalid_artifact; a missing builder, missing image tags,
    a refused S3 write or a defect of the contracts library is internal.
    Neither carries failed nodes. Such an artifact-level error fails the
    release at once, so its publish carries no failed nodes even when earlier
    manifests reported invalid contracts.

    validator checks every contract a manifest's parse reads or generates. The
    composition root builds one for the process and gives it to each handler, so a
    contract unchanged since an earlier release is answered from its memory.

    A manifest of kind ontology is the install's company ontology: it declares
    no node, so it is taken out of the set before the manifests are parsed. With
    ontology_enabled it is read first (see service.ontology_binding): a file the
    library cannot read, or one its own rules find an error in, is an
    invalid_artifact naming the project that released it, and each of those
    errors is counted as a contract failure of stage ontology. With the switch
    off the file is ignored and one line at INFO says so. Two ontology manifests
    in one release are an invalid_artifact whatever the switch says.

    Each contract is kept in the form bind_contract gives its stored one: with
    the switch off its ontology part (bindings and links) is taken away, so a
    contract that writes bindings hashes as one that writes none; with the switch
    on and no ontology it is kept as written; with an ontology a contract of a
    project the ontology declares is filled in from it. The contract bundle's
    ontology value is null with the switch off and otherwise names the ontology
    the release used.

    With an ontology loaded, the stored contracts of the whole release are
    checked against it once every node has resolved and every contract is
    stored (the check never runs for a release that has a failed node). An
    error of the check is the failure of the contract's node (invalid_contract,
    naming the rule and what it found), or, when it names no contract, an
    invalid_artifact naming the ontology's project. A warning or an information
    line never rejects the release: it goes into the ontology value of the
    contract bundle.

    A failure whose text UTF-8 cannot encode is published as an invalid_artifact
    that names the release, because the event that reports it is encoded as
    UTF-8 and could never be published.

    dialect is the sqlglot dialect of the warehouse the install targets,
    supplied by the composition root from the configured engine. It governs
    both dependency resolution and the candidate-schema rewrite, so the
    uploaded SQL is in the dialect the validation runner will execute.

    system_relations names the relations the warehouse engine keeps for itself
    (its information schema and catalog tables), supplied by the composition
    root from the same configured engine as dialect.

    Once every node has resolved, each table some node reads and no node builds
    becomes an unknown-external node (unknown_external_nodes), and each node that reads it gains
    an edge to it; the resolve stage times that step too. An unknown-external node
    exists only in the topology artifact: it is in no registry or rewrite
    lookup, has no candidate artifact, no code-bundle entry and no image tag,
    because nothing in the release produces it.

    An excluded model, a dbt node a parse leaves out (no owner, a local stub, an
    untagged node of an installed dbt package), is never a failure: it is logged
    at INFO as it is excluded and counted on the release's line, and release-controller is told
    nothing of it. A model or snapshot of the manifest's own project with an
    owner and no schedule tag is not left out: it is a dormant node with an
    empty schedule, in the topology, the code bundle and the candidate schema
    like any node, and the release's line counts the dormant nodes per project.
    An untagged seed of the project with an owner is not left out either: it
    takes the schedule `seed`, so it is not dormant.

    A dbt seed whose source part is still dbt's `path` checksum (a seed over
    1 MiB that its project's compile extras do not name) is logged at WARNING,
    one line per seed, after its manifest's parse. A seed node whose extras
    give it a column fingerprint carries it on its topology entry as
    seed_columns_hash; any other node's entry has no such key.

    A seed's declared columns are compared with its CSV header by the manifest's
    parse, which rejects a difference as an invalid contract. A seed the compile
    extras do not name has no known header and is not compared: one line at
    WARNING, after the last manifest's parse, counts such seeds in the release
    and per project. A relationships test whose target its manifest does not
    hold (a `local_stub` model the baseline uploader left out) is a `custom` rule
    of the contract it tests: one more line at WARNING counts such tests in the
    release and per project.

    A node whose build writes a relation named other than its table_name (an
    alias, or a versioned model's "<name>_v<version>") carries that relation on
    its topology entry as relation_name; any other node's entry has no such key.
    Every node's upstreams resolve through the relation each node writes, and a
    reader of an ephemeral dbt model of its own project depends on that model.

    handle() times each stage of the parse (see service.release_timings) with
    clock and memory and returns the record, whether the release was published,
    failed, or empty. A release that ended, published or failed, logs one
    "release parsed" line carrying the record's fields and hands the same
    record to observer; a handler that raised published nothing, logs no such
    line and tells the observer nothing. The record's parse ends just before the
    outcome is handed to the publisher, and the published event carries the
    record's `parse_ms` and `contracts_ms` (and, for an ok release, the stored
    contract bundle's count of contracts by family).

    progress is called by a manifest's parse after each contract it reads (a
    python contract) or generates (a dbt node's), and by the handler once after
    the ontology is read, once after each manifest's parse, once after each
    node's resolve and once after each node's build, a failed one included, so
    the caller can tell a release that is working through its nodes from one
    that has stopped. Between two calls
    the handler does one contract's share of a parse (a python contract's checks
    and node, a dbt node's contract, checks, hashes and node), one manifest's
    work around its contracts (before the first: the manifest's reading and the
    join of its tests, after the bookkeeping of the manifest before it: exclusion
    logging, shared-code namespacing, project checks; after the last: the hashes
    of its tests), one node's resolve or one node's build, except in these
    stretches, each of which must end within the caller's staleness budget:
    - from the start through the first contract of the first manifest's parse:
      the image-tag check, the listing of every manifest (every manifest's
      download included), the ontology's reading, that manifest's reading and
      that contract;
    - from the last manifest's parse through the first node's resolve: that
      manifest's own bookkeeping (exclusion logging, shared-code namespacing,
      project checks), the node registry and its lookup and the rewrite context
      (in-memory work linear in the number of nodes), then that resolve;
    - from the last node's resolve through the first node's build: the
      unknown-external step (in-memory work linear in the number of table references),
      then the stored form of the first contract (progress is called after each
      contract, so the stretch from one to the next is one contract's), then,
      with an ontology, the check, which calls progress after each contract of
      each rule it runs, then that build;
    - from the last node's build through the code bundle, its upload, the
      contract bundle and its write, the topology artifact and the publish.
    A release that ends early, with no manifest or with a failure, ends in the
    stretch it is in, after the publish of its outcome.
    """

    def __init__(
        self,
        source: ManifestSourcePort,
        publisher: CandidatePublisherPort,
        bundle_uploader: CodeBundleUploaderPort,
        artifact_writer: TopologyArtifactWriterPort,
        contract_bundle_writer: ContractBundleWriterPort,
        artifact_builders: dict[str, CandidateArtifactBuilder],
        dialect: str,
        system_relations: SystemRelations,
        image_tags: Mapping[str, str] | None,
        image_digests: Mapping[str, str],
        is_infrastructure_error: Callable[[BaseException], bool],
        clock: ClockPort,
        memory: MemoryProbePort,
        validator: ContractValidator,
        ontology_enabled: bool,
        progress: Callable[[], None] = _no_progress,
        observer: ReleaseObserverPort = NoReleaseObserver(),
    ) -> None:
        self._source = source
        self._publisher = publisher
        self._bundle_uploader = bundle_uploader
        self._artifact_writer = artifact_writer
        self._contract_bundle_writer = contract_bundle_writer
        self._artifact_builders = artifact_builders
        self._dialect = dialect
        self._system_relations = system_relations
        self._image_tags = image_tags
        self._image_digests = image_digests
        self._is_infrastructure_error = is_infrastructure_error
        self._clock = clock
        self._memory = memory
        self._validator = validator
        self._ontology_enabled = ontology_enabled
        self._progress = progress
        self._observer = observer
        # Replaced by the record of each release handle() starts.
        self._timings = ReleaseTimings("", clock, memory)

    def handle(self, release_id: str) -> ReleaseTimings:
        self._timings = ReleaseTimings(release_id, self._clock, self._memory)
        try:
            self._handle_impl(release_id)
        finally:
            self._source.cleanup()
        if self._timings.outcome is not None:
            logger.info("release parsed", extra=self._timings.log_fields())
            self._observer.release_finished(self._timings)
        return self._timings

    def _handle_impl(self, release_id: str) -> None:
        if self._image_tags is None:
            self._fail(release_id, ParseFailureKind.INTERNAL, _NO_IMAGE_TAGS)
            return

        logger.info(
            "candidate: downloading manifests",
            extra={"release_id": release_id, "manifests": self._source.manifest_count()},
        )
        with self._timings.stage(Stage.DOWNLOAD) as record:
            manifests = self._source.list_manifests()
            record.add(manifests=len(manifests), bytes=sum(m.size_bytes for m in manifests))
        # The ontology declares no node: it never reaches the parse loop below.
        ontology_files = [mf for mf in manifests if mf.kind == ManifestKind.ONTOLOGY]
        manifests = [mf for mf in manifests if mf.kind != ManifestKind.ONTOLOGY]
        release_ontology, ended = self._read_ontology(release_id, ontology_files)
        if ended:
            return
        if not manifests:
            logger.warning(
                "candidate: no manifest files found — publishing empty topology",
                extra={"release_id": release_id},
            )
            self._publish(
                release_id, topology=[], code_bundle_uri="", contracts=[], python_provenance={},
                ontology=self._ontology_value(release_ontology),
            )
            return

        all_nodes = []
        contract_failures: list[FailedNode] = []
        shared_code: dict[str, dict] = {}
        provenance: dict[str, dict] = {}
        python_provenance: dict[str, dict] = {}
        unchecked_seeds: dict[str, int] = {}
        relationships_without_target: dict[str, int] = {}
        for mf in manifests:
            parser = parser_for(mf.kind)
            if parser is None:
                # A kind this build cannot parse is permanent: re-delivery
                # cannot fix it, and the operator needs to see a rejected
                # release rather than a message retrying forever.
                self._fail(
                    release_id,
                    ParseFailureKind.INVALID_ARTIFACT,
                    f"{mf.declared_project or mf.path}: unknown manifest kind {mf.kind!r}",
                )
                return

            parse_stage = Stage.PYTHON_PARSE if mf.kind == ManifestKind.PYTHON else Stage.DBT_PARSE
            manifest_exclusions: list[ExcludedModel] = []
            try:
                with self._timings.stage(parse_stage, manifests=1) as record:
                    parsed = parser.parse(
                        mf, excluded=manifest_exclusions, progress=self._progress, timings=self._timings,
                        validator=self._validator,
                    )
                    record.add(nodes=len(parsed.nodes))
            except ContractGenerationError as exc:
                # A defect of the contracts library, not of the team's
                # manifest: the release fails as internal and is never blamed
                # on the artifact.
                logger.error(
                    "candidate: the contracts library failed on a manifest",
                    exc_info=exc,
                    extra={"release_id": release_id, "project": mf.declared_project, "path": mf.path},
                )
                self._fail(release_id, ParseFailureKind.INTERNAL, f"{mf.declared_project or mf.path}: {exc}")
                return
            except parser.permanent_errors as exc:
                # Invalid JSON or yaml, a missing required key, or a malformed
                # node are all permanent — re-delivery cannot fix them, so
                # report failed and let the consumer ACK. Transient errors
                # (e.g. a download/IO failure) are deliberately not caught here
                # so they stay pending.
                self._fail(release_id, ParseFailureKind.INVALID_ARTIFACT, _unreadable_manifest_detail(mf, exc))
                return
            self._progress()
            nodes, mf_shared = parsed.nodes, parsed.shared_code
            # The contracts this manifest's parse found invalid are not nodes:
            # they wait for the resolve below, which reports them with the
            # failures of the valid nodes.
            contract_failures.extend(parsed.failed)
            if parsed.unchecked_seeds:
                project = mf.declared_project or mf.path
                unchecked_seeds[project] = unchecked_seeds.get(project, 0) + len(parsed.unchecked_seeds)
            if parsed.relationship_tests_without_target:
                project = mf.declared_project or mf.path
                relationships_without_target[project] = (
                    relationships_without_target.get(project, 0) + parsed.relationship_tests_without_target)

            # Reported before the declared-project checks below: a manifest
            # whose every model was excluded fails as empty, and its exclusions are
            # then the only trace of why.
            self._record_parse(release_id, nodes, manifest_exclusions)

            # Namespace this manifest's shared-code units by project so two
            # manifests pinning different versions of the same dbt package
            # never collide on a bare macro id — each project's copy of a
            # same-named macro gets its own bundle entry, and every node keeps
            # pointing at the copy its own manifest actually hashed against.
            # Per-node hashes fold each manifest's own copy of a unit already
            # (see dbt_hashing.shared_units), so this never changes a hash —
            # it only disambiguates which copy the bundle records for a unit id.
            namespace = mf.declared_project or (nodes[0].project_name if nodes else "")
            if parsed.provenance is not None and namespace:
                provenance[namespace] = self._project_provenance(release_id, namespace, parsed.provenance)
            if parsed.python_provenance is not None and namespace:
                python_provenance[namespace] = parsed.python_provenance

            for unit_id, unit in mf_shared.items():
                namespaced_id = f"{namespace}:{unit_id}"
                namespaced_unit = {
                    **unit,
                    "depends_on": [f"{namespace}:{dep_id}" for dep_id in unit["depends_on"]],
                }
                existing = shared_code.get(namespaced_id)
                if existing is not None and existing["checksum"] != namespaced_unit["checksum"]:
                    # Namespacing makes cross-manifest collisions impossible by
                    # construction; this can only fire if a single manifest's
                    # own unit id were somehow re-defined, which parse_manifest's
                    # dict merge already precludes. Kept as a defensive tripwire.
                    logger.warning(
                        "candidate: shared-code unit re-defined with a different "
                        "checksum under the same namespace",
                        extra={"release_id": release_id, "unit_id": namespaced_id},
                    )
                shared_code[namespaced_id] = namespaced_unit

            for node in nodes:
                node.code_unit_ids = [f"{namespace}:{uid}" for uid in node.code_unit_ids]
                node.image_tag = self._image_tags.get(node.project_name, "")
                node.image_digest = self._image_digests.get(node.project_name, "")

            if mf.declared_project:
                # Validate that the manifest actually belongs to the declared project.
                # An empty manifest would silently retire all nodes for the declared
                # project; a wrong-project manifest would pollute the topology with
                # foreign nodes. Both are permanent failures (a re-upload is required).
                # A manifest whose every contract is invalid has no node and is not
                # empty: its failed contracts are reported after the resolve.
                if not nodes and not parsed.failed:
                    self._fail(
                        release_id,
                        ParseFailureKind.INVALID_ARTIFACT,
                        f"{mf.declared_project}: {parser.empty_detail}",
                    )
                    return

                offending = {n.project_name for n in nodes if n.project_name != mf.declared_project}
                if offending:
                    self._fail(
                        release_id,
                        ParseFailureKind.INVALID_ARTIFACT,
                        f"{mf.declared_project}: manifest contains nodes for {sorted(offending)}",
                    )
                    return

            all_nodes.extend(nodes)

        if unchecked_seeds:
            logger.warning(
                "candidate: seeds with no known CSV header are not checked against their declared columns",
                extra={
                    "release_id": release_id,
                    "seeds": sum(unchecked_seeds.values()),
                    "projects": unchecked_seeds,
                },
            )

        if relationships_without_target:
            logger.warning(
                "candidate: relationships tests whose target the manifest does not hold are custom rules",
                extra={
                    "release_id": release_id,
                    "tests": sum(relationships_without_target.values()),
                    "projects": relationships_without_target,
                },
            )

        with self._timings.stage(Stage.REGISTRY) as record:
            registry = NodeRegistry.of_nodes(all_nodes)
            lookup = registry.to_lookup()
            ephemeral_ctes = registry.ephemeral_ctes()
            record.add(entries=len(registry.entries))
        candidate_schema = candidate_schema_name(release_id)
        ctx = RewriteContext(
            release_id=release_id,
            registry=lookup,
            candidate_schema=candidate_schema,
            dialect=self._dialect,
            system_relations=self._system_relations,
            timings=self._timings,
        )

        # Resolve every node before building anything: a release with one broken
        # node is rejected whole, and reporting every broken node at once spares
        # the operator a fix-push-reject loop per node. The contracts the parses
        # found invalid are the first of the failed set; the resolve adds its own.
        failed: list[FailedNode] = list(contract_failures)
        # Every table each node's SQL names, by node_key, for each node that
        # writes a relation (a dbt test writes none). unknown_external_nodes
        # decides which of them no node of the release builds.
        reads: dict[tuple[str, str], list[TableRef]] = {}
        unknown_external: list[ManifestNode] = []
        with self._timings.stage(Stage.RESOLVE, nodes=len(all_nodes)):
            for node in all_nodes:
                try:
                    ctes: set[str] = set()
                    refs = referenced_tables(node, dialect=self._dialect, ctes=ctes)
                    # A system relation is never a node a release builds, so it
                    # resolves to no dependency, even when a node builds a table
                    # with the same schema and name.
                    node.upstream_deps = resolve_upstream_deps(
                        [ref for ref in refs if not self._system_relations.matches(ref)], lookup,
                        project_name=node.project_name, ctes=ctes, ephemeral_ctes=ephemeral_ctes,
                    )
                    if node.node_type != NodeType.DBT_TEST:
                        reads[node.node_key] = refs
                    # A contract that names a table it cannot list is invalid, and
                    # reported with the failures of the other nodes.
                    unlistable = invalid_contract_reads(node, refs, self._system_relations, timings=self._timings)
                    if unlistable is not None:
                        failed.append(unlistable)
                except (UnqualifiedTableReferenceError, InvalidCompiledSqlError) as exc:
                    failed.append(FailedNode(
                        node_id=node.unique_id,
                        kind=exc.kind,
                        project=node.project_name,
                        # A Python node's SQL is in its contract file, not its script.
                        file_path=node.contract.path if node.contract is not None else node.original_file_path,
                        node_type=node.node_type,
                        detail=str(exc),
                    ))
                self._progress()
            if not failed:
                # Adds the edges to the readers before their entries are built below.
                unknown_external = unknown_external_nodes(all_nodes, reads, system=self._system_relations)
                self._timings.add_nodes(unknown_external)
        if failed:
            self._fail(
                release_id,
                _highest_precedence([n.kind for n in failed]),
                _summary(failed),
                failed,
            )
            return

        # An id two projects declare is release-controller's duplicate_table to
        # reject, naming both: the release publishes, and the bundle, which keys a
        # contract by id, holds no contract of that id.
        shared = shared_unique_ids(all_nodes)
        with_contract = {node.unique_id for node in all_nodes if node.contract is not None}
        for unique_id, projects in shared.items():
            if unique_id not in with_contract:
                continue
            logger.warning(
                "candidate: a unique id more than one node declares has no contract in the bundle",
                extra={"release_id": release_id, "unique_id": unique_id, "projects": projects},
            )
        contracts: list[StoredContract] = []
        try:
            with self._timings.stage(Stage.CANONICAL_HASHING) as record:
                contracts = store_contracts(
                    [node for node in all_nodes if node.unique_id not in shared], reads, self._system_relations,
                    progress=self._progress, timings=self._timings,
                    bind=lambda stored, node: bind_contract(
                        stored, enabled=self._ontology_enabled, release_ontology=release_ontology,
                    ),
                )
                record.add(contracts=len(contracts))
        except Exception as exc:
            self._reject_internal_unless_infra(release_id, exc)
            return

        findings: list[Finding] = []
        if release_ontology is not None:
            checked = self._check_ontology(release_id, release_ontology, all_nodes, contracts)
            if checked is None:
                return
            findings = checked

        topology: list[dict] = []
        for node in all_nodes:
            builder = self._artifact_builders.get(node.runtime)
            if builder is None:
                # Unreachable with a correctly wired composition root; failing
                # closed here beats publishing a node with no validation input.
                self._fail(
                    release_id,
                    ParseFailureKind.INTERNAL,
                    f"{node.unique_id}: no candidate-artifact builder for runtime {node.runtime!r}",
                )
                return

            # A node whose validation input never landed must not be published:
            # release-controller would derive a key to an object that is not there.
            try:
                builder.build(node, ctx)
            except Exception as exc:
                self._reject_internal_unless_infra(release_id, exc)
                return
            finally:
                self._progress()

            topology.append(_artifact_entry(node))

        topology.extend(_artifact_entry(node) for node in unknown_external)

        upload_error: Exception | None = None
        with self._timings.stage(Stage.CODE_BUNDLE):
            bundle = build_code_bundle(
                release_id,
                # tests are never fix targets nor source the agent reads: they ride in the tests map
                [n for n in all_nodes if n.node_type != NodeType.DBT_TEST],
                shared_code,
                tests=[n for n in all_nodes if n.node_type == NodeType.DBT_TEST],
                provenance=provenance,
            )
            try:
                code_bundle_uri = self._bundle_uploader.upload(release_id, bundle)
            except Exception as exc:
                upload_error = exc
        if upload_error is not None:
            # Handled after the stage so the failure's publish is timed as its
            # own stage, not as part of the bundle's.
            self._reject_internal_unless_infra(release_id, upload_error)
            return

        self._publish(
            release_id, topology=topology, code_bundle_uri=code_bundle_uri,
            contracts=contracts, python_provenance=python_provenance,
            ontology=self._ontology_value(release_ontology, findings),
        )

    def _ontology_value(
        self, release_ontology: ReleaseOntology | None, findings: Sequence[Finding] = (),
    ) -> dict[str, Any] | None:
        """The `ontology` value of this release's contract bundle (see ontology_envelope)."""
        return ontology_envelope(
            enabled=self._ontology_enabled, release_ontology=release_ontology, findings=findings)

    def _check_ontology(
        self,
        release_id: str,
        release_ontology: ReleaseOntology,
        nodes: Sequence[ManifestNode],
        contracts: Sequence[StoredContract],
    ) -> list[Finding] | None:
        """Check the stored contracts against the release's ontology, in the ontology stage.

        Returns the findings that do not reject the release, or None once the release has
        been published as failed. Each error is counted as a contract failure of stage
        ontology, under the rule that found it. An error that names a contract is that
        contract's node failing as an invalid contract, the errors of one node joined in
        one detail. An error that names none is an invalid artifact that names the
        ontology's project, and fails the release at once with no failed node. A finding
        that names a contract the release does not hold is a defect of the library."""
        try:
            with self._timings.stage(Stage.ONTOLOGY, contracts=len(contracts)):
                findings = ontology_check.check(
                    release_ontology.ontology, [stored.document for stored in contracts],
                    rules=RELEASE_RULES, progress=self._progress,
                )
        except Exception as exc:
            self._reject_internal_unless_infra(release_id, exc)
            return None
        errors = [finding for finding in findings if finding.severity == "error"]
        if not errors:
            return findings
        for error in errors:
            self._timings.add_contract_failure(FailureStage.ONTOLOGY, error.rule)
        unnamed = [error for error in errors if error.contract_id is None]
        if unnamed:
            self._fail(
                release_id,
                ParseFailureKind.INVALID_ARTIFACT,
                f"{release_ontology.project}: "
                + "; ".join(f"ontology {error.rule}: {error.subject}: {error.message}" for error in unnamed),
            )
            return None
        by_contract = {stored.document["id"]: stored for stored in contracts}
        node_types = {node.unique_id: node.node_type for node in nodes}
        details: dict[str, list[str]] = {}
        for error in errors:
            details.setdefault(error.contract_id, []).append(f"ontology {error.rule}: {error.message}")
        failed: list[FailedNode] = []
        for contract_id, messages in details.items():
            stored = by_contract.get(contract_id)
            if stored is None:
                self._fail(
                    release_id,
                    ParseFailureKind.INTERNAL,
                    f"the ontology check named the contract {contract_id!r}, which the release does not hold",
                )
                return None
            failed.append(FailedNode(
                node_id=stored.unique_id,
                kind=ParseFailureKind.INVALID_CONTRACT,
                project=stored.project,
                file_path=stored.source_path,
                node_type=node_types[stored.unique_id],
                detail="; ".join(messages),
            ))
        self._fail(release_id, ParseFailureKind.INVALID_CONTRACT, _summary(failed), failed)
        return None

    def _read_ontology(
        self, release_id: str, files: Sequence[ManifestFile],
    ) -> tuple[ReleaseOntology | None, bool]:
        """The ontology this release uses, and whether the release ended here.

        No ontology manifest is no ontology. Two are an invalid_artifact, with the
        switch on or off. With the switch off the one file is ignored and logged.
        With it on the file is loaded in the ontology stage: a file that cannot be
        used publishes the release as an invalid_artifact, after counting each
        error of the file's own rules as a contract failure of stage ontology."""
        if not files:
            return None, False
        if len(files) > 1:
            carried = sorted(f"one from {mf.declared_project or mf.path}" for mf in files)
            self._fail(
                release_id,
                ParseFailureKind.INVALID_ARTIFACT,
                f"an install has one ontology: the release carries {', '.join(carried[:-1])} and {carried[-1]}",
            )
            return None, True
        (mf,) = files
        if not self._ontology_enabled:
            logger.info(
                "candidate: the ontology switch is off, so the ontology is ignored",
                extra={"release_id": release_id, "project": mf.declared_project or mf.path},
            )
            return None, False
        try:
            with self._timings.stage(Stage.ONTOLOGY):
                loaded = load_release_ontology(mf)
        except InvalidOntologyError as exc:
            for rule in exc.rule_errors:
                self._timings.add_contract_failure(FailureStage.ONTOLOGY, rule)
            self._fail(release_id, ParseFailureKind.INVALID_ARTIFACT, exc.detail)
            return None, True
        self._progress()
        logger.info(
            "candidate: the release's ontology is loaded",
            extra={
                "release_id": release_id,
                "project": loaded.project,
                "ontology_release_id": loaded.release_id,
                "sha256": loaded.sha256,
                "declared_projects": list(loaded.ontology.projects()),
            },
        )
        return loaded, False

    def _publish(
        self,
        release_id: str,
        *,
        topology: list[dict],
        code_bundle_uri: str,
        contracts: Sequence[StoredContract],
        python_provenance: Mapping[str, Mapping[str, Any]],
        ontology: Mapping[str, Any] | None,
    ) -> None:
        """Write the release's contract bundle, which names the ontology the release
        used (null with the ontology switch off), then its topology artifact, then
        publish the references to both with the durations of the parse and the
        stored bundle's count of contracts by family, which the writer returns:
        a bundle another parse of the release stored first is the one catalog
        reads, so its counts are the ones published. The bundle's timings are
        those of the stages that ran before its own write. Each write follows
        the same outage rule as every other write. Once both are written, the
        release's line counts the findings the ontology value holds, by severity:
        a release that fails to write counts none."""
        try:
            with self._timings.stage(Stage.CONTRACT_BUNDLE, contracts=len(contracts)):
                bundle_document = build_contract_bundle(
                    tenant_id=DEFAULT_TENANT_ID,
                    release_id=release_id,
                    library_version=LIBRARY_VERSION,
                    contracts=contracts,
                    provenance=python_provenance,
                    timings=self._timings.bundle_timings(),
                    ontology=ontology,
                )
                contract_bundle = self._contract_bundle_writer.write(
                    tenant_id=DEFAULT_TENANT_ID, release_id=release_id, document=bundle_document,
                )
            with self._timings.stage(Stage.TOPOLOGY_ARTIFACT, nodes=len(topology)):
                artifact = self._artifact_writer.write(
                    tenant_id=DEFAULT_TENANT_ID, release_id=release_id, nodes=topology,
                )
        except Exception as exc:
            self._reject_internal_unless_infra(release_id, exc)
            return

        if ontology is not None:
            self._timings.add_ontology_findings(finding["severity"] for finding in ontology["findings"])
        durations = self._close_the_parse()
        with self._timings.stage(Stage.PUBLISH):
            self._publisher.publish_ok(
                release_id=release_id, artifact=artifact, code_bundle_uri=code_bundle_uri,
                contract_bundle=contract_bundle, contracts_by_family=contract_bundle.by_family,
                **durations,
            )
        self._timings.outcome = ReleaseOutcome.OK

    def _close_the_parse(self) -> dict[str, int]:
        """End the release's parse now, just before the outcome is handed to the
        publisher, and return the two durations the event carries: the record's
        own `parse_ms` and `contracts_ms`. Every publish, an early refusal
        included, runs inside the record of the release, so a release that met no
        contract stage reports 0 for `contracts_ms`."""
        self._timings.mark_published()
        return {"parse_ms": self._timings.parse_ms(), "contracts_ms": self._timings.contracts_ms()}

    def _project_provenance(self, release_id: str, project: str, parsed: ProjectProvenance) -> dict:
        """Log each of a dbt project's seeds that keeps dbt's path checksum and
        return the project's bundle provenance entry, with the image tag the
        release request names for the project."""
        for seed in parsed.path_checksum_seeds:
            logger.warning(
                "candidate: seed keeps dbt's path checksum until its project's rebaseline release",
                extra={"release_id": release_id, "project": project, "seed": seed},
            )
        return {
            "dbt_version": parsed.dbt_version,
            "image_tag": self._image_tags.get(project, ""),
            "packages": dict(parsed.packages),
            "path_checksum_seeds": list(parsed.path_checksum_seeds),
        }

    def _record_parse(self, release_id: str, nodes: list[ManifestNode], exclusions: list[ExcludedModel]) -> None:
        """Log each model a manifest's parse excluded, then add the manifest's
        excluded models and nodes to the release's counts."""
        for excluded in exclusions:
            logger.info(
                "candidate: model excluded",
                extra={
                    "release_id": release_id,
                    "project": excluded.project,
                    "node_id": excluded.node_id,
                    "reason": excluded.reason.value,
                },
            )
        self._timings.add_exclusions(exclusions)
        self._timings.add_nodes(nodes)

    def _reject_internal_unless_infra(self, release_id: str, exc: Exception) -> None:
        """Re-raise an S3 outage (is_infrastructure_error) so the consumer
        pauses and retries; otherwise publish a failed/internal result for this
        release."""
        if self._is_infrastructure_error(exc):
            raise exc
        self._fail(release_id, ParseFailureKind.INTERNAL, str(exc))

    def _fail(
        self,
        release_id: str,
        kind: ParseFailureKind,
        detail: str,
        failed_nodes: Sequence[FailedNode] = (),
    ) -> None:
        """Publish the release as failed, timed as the publish stage. A failure with a
        text UTF-8 cannot encode could never be published, and the release would be
        retried for ever, so it is published as an invalid artifact that names the
        release and shows that text escaped, with no failed node."""
        unencodable = _unencodable_text(detail, failed_nodes)
        if unencodable is not None:
            kind = ParseFailureKind.INVALID_ARTIFACT
            shown = unencodable.encode("ascii", "backslashreplace").decode("ascii")[:_UNENCODABLE_SHOWN]
            detail = f"release {release_id}: the failure holds text UTF-8 cannot encode ({shown})"
            failed_nodes = ()
        durations = self._close_the_parse()
        with self._timings.stage(Stage.PUBLISH):
            self._publisher.publish_failed(
                release_id=release_id,
                failure_kind=kind,
                detail=detail,
                failed_nodes=sorted(failed_nodes, key=_failed_node_order),
                **durations,
            )
        self._timings.outcome = ReleaseOutcome.FAILED
        self._timings.failure_kind = kind
