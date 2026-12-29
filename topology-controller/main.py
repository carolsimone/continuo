import logging
import sys
import threading

from adapters.stop_signal import StopRequest, exit_on_stop_signal, wait_for_end

# Before the imports below, which take a second or more: until the consumer runs,
# a stop signal ends the process where it is.
if __name__ == "__main__":
    exit_on_stop_signal()

import redis
from config.config import (
    REDIS_URL,
    HTTP_PORT,
    COMPONENT_NAME,
    S3_ENDPOINT_URL, S3_BUCKET, S3_ENV,
    AWS_DEFAULT_REGION,
    RELEASE_REQUESTED_STREAM, RELEASE_REQUESTED_GROUP,
    RELEASE_PARSED_STREAM,
    log_level,
    metrics_port,
    object_encryption_key,
    ontology_enabled,
    redis_acl_mode,
    validate,
    warehouse_dialect,
    warehouse_system_relations,
)
from adapters.candidate_spec_uploader import CandidateSpecUploader
from adapters.code_bundle_uploader import CodeBundleUploader
from adapters.contract_bundle_writer import ContractBundleWriter
from adapters.health.server import bind_health_server, start_health_server
from adapters.json_log import configure_logging
from adapters.metrics.prometheus import TopologyMetrics
from adapters.metrics.server import start_metrics_server
from adapters.process import MonotonicClock, ResidentMemoryProbe
from adapters.redis.candidate_publisher import CandidateManifestPublisher
from adapters.redis.consumer import Consumer
from adapters.redis.error_class import is_infrastructure
from adapters.redis.fence import check_permission_fence
from adapters.redis.release_requested_binding import parse_release_requested
from adapters.sealed_object import SealedObjects
from adapters.sources.s3 import S3Source
from adapters.topology_artifact_writer import TopologyArtifactWriter
from config.secrets import EnvOrFileCredentialProvider, read_secret
from service.candidate_manifest_handler import CandidateManifestHandler
from service.contract_validation import ContractValidator
from service.contracts_library import LIBRARY_VERSION
from service.python_spec import PythonSpecBuilder

logger = logging.getLogger(__name__)


def main() -> None:
    # The root logger writes JSON lines at the level LOG_LEVEL names;
    # log_level() refuses an unknown name, which stops the process before
    # anything else starts.
    configure_logging(log_level())
    validate()
    logger.info("topology-controller starting (candidate consumer)")

    # Bound before anything consumes, so a port another process holds stops the
    # process here instead of leaving a consumer working with no scrape target.
    metrics = TopologyMetrics(COMPONENT_NAME)
    try:
        start_metrics_server(metrics_port(), metrics.registry)
    except OSError as exc:
        logger.error("cannot listen on the metrics port", extra={"port": metrics_port(), "error": str(exc)})
        sys.exit(1)
    # The health port is bound now too, before the first connection to Redis or
    # S3, so none of the process's own connections can hold it; it serves once
    # the consumer below runs.
    try:
        health_server = bind_health_server(HTTP_PORT)
    except OSError as exc:
        logger.error("cannot listen on the health port", extra={"port": HTTP_PORT, "error": str(exc)})
        sys.exit(1)

    import boto3  # imported inside main() to avoid module-level side effects in tests

    # The keys come from read_secret (the variable or its _FILE), and validate()
    # has already required them: a missing credential fails the boot instead of
    # falling back to a placeholder that breaks on the first S3 call.
    s3_client = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=read_secret("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=read_secret("AWS_SECRET_ACCESS_KEY"),
        region_name=AWS_DEFAULT_REGION,
    )

    # REDIS_URL names the server only. The provider reads the Redis username
    # and password for each new connection, so a rotated password file is
    # picked up without a restart.
    redis_client = redis.from_url(
        REDIS_URL,
        decode_responses=False,
        credential_provider=EnvOrFileCredentialProvider(),
    )
    # In perComponent mode the login must be fenced to its own keys; a login
    # that reaches others raises PermissionFenceError here, which stops the
    # process before anything consumes.
    check_permission_fence(redis_client, redis_acl_mode())

    # Candidate-parse flow (release.requested:v1 -> release.parsed:v1).
    candidate_publisher = CandidateManifestPublisher(
        redis_client, RELEASE_PARSED_STREAM, producer=COMPONENT_NAME,
        continuo_contracts=LIBRARY_VERSION,
    )
    # Every file of a tenant's sealed folders is sealed and opened with a key
    # derived from the install key; validate() has already refused a missing or
    # malformed one.
    sealed_objects = SealedObjects(object_encryption_key())
    candidate_spec_uploader = CandidateSpecUploader(s3_client, S3_BUCKET, sealed_objects)
    code_bundle_uploader = CodeBundleUploader(s3_client, S3_BUCKET)
    contract_bundle_writer = ContractBundleWriter(s3_client, S3_BUCKET)
    topology_artifact_writer = TopologyArtifactWriter(s3_client, S3_BUCKET)

    # Resolved once at boot: validate() has already rejected an unsupported
    # engine, so every release reads SQL in the dialect of the warehouse this
    # install actually targets and knows which relations that warehouse keeps
    # for itself.
    dialect = warehouse_dialect()
    system_relations = warehouse_system_relations()
    logger.info("topology-controller SQL dialect: %s", dialect)
    # Resolved once at boot, like the dialect: validate() has already refused a
    # switch this component cannot read.
    ontology_switch = ontology_enabled()
    logger.info("topology-controller ontology switch: %s", "on" if ontology_switch else "off")

    # One validator for the process: it remembers the contracts it has checked, so a
    # contract unchanged since an earlier release is not checked again.
    validator = ContractValidator()

    def handle_release_requested(fields: dict) -> None:
        message = parse_release_requested(fields, S3_BUCKET)
        source = S3Source(bucket=message.bucket, env=S3_ENV, s3_client=s3_client, keys=message.requests,
                          objects=sealed_objects)
        # Cleanup is owned by CandidateManifestHandler.handle() via its own finally block.
        CandidateManifestHandler(
            source=source,
            publisher=candidate_publisher,
            bundle_uploader=code_bundle_uploader,
            contract_bundle_writer=contract_bundle_writer,
            artifact_writer=topology_artifact_writer,
            spec_builder=PythonSpecBuilder(candidate_spec_uploader),
            dialect=dialect,
            system_relations=system_relations,
            image_tags=message.image_tags,
            image_digests=message.image_digests,
            # An S3 write failure the consumer's classifier calls an outage
            # propagates, so the consumer pauses and redelivers instead of the
            # release being rejected.
            is_infrastructure_error=is_infrastructure,
            clock=MonotonicClock(),
            memory=ResidentMemoryProbe(),
            validator=validator,
            ontology_enabled=ontology_switch,
            # Looked up when a release is handled, by which time the consumer
            # exists: a handler that keeps working keeps /health fresh.
            progress=candidate_consumer.refresh_heartbeat,
            observer=metrics,
        ).handle(release_id=message.release_id)

    candidate_consumer = Consumer(
        redis_client=redis_client,
        stream_name=RELEASE_REQUESTED_STREAM,
        group_name=RELEASE_REQUESTED_GROUP,
        message_handler=handle_release_requested,
        component_name=COMPONENT_NAME,
        observer=metrics,
    )

    consumer_failures: list[BaseException] = []

    def run_candidate_consumer() -> None:
        # A consumer that cannot start (its group never appears, Redis is
        # unreachable) ends its thread; recording the error lets main() log it
        # and exit non-zero instead of returning as if it had been stopped.
        try:
            candidate_consumer.start()
        except Exception as exc:
            logger.exception("candidate consumer stopped")
            consumer_failures.append(exc)

    candidate_thread = threading.Thread(
        target=run_candidate_consumer, daemon=True, name="consumer-release-requested",
    )
    # From here on a stop signal stops the consumer, and wait_for_end below ends
    # the process.
    stop_request = StopRequest()
    stop_request.listen(candidate_consumer.stop)
    candidate_thread.start()

    # Backstop for the consumer loop's own retry-on-error handling: exposes
    # /health and /ready wired to candidate_consumer.last_heartbeat, so if the
    # loop ever stops making progress — this bug recurring in a different
    # shape, a future bug, anything — Kubernetes' liveness probe notices and
    # restarts the pod instead of it running "1/1 Ready" while silently dead.
    start_health_server(health_server, candidate_consumer, candidate_thread)

    # The main thread waits here until the consumer loop ends, or until SIGTERM
    # or SIGINT stops it.
    wait_for_end(candidate_thread, stop_request)
    if consumer_failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
