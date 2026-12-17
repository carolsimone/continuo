import base64
import binascii
import logging
import os
import re
from collections.abc import Iterable

from config.secrets import read_secret
from domain.external import SystemRelations
from streams_contract import (
    RELEASE_REQUESTED_V1,
    RELEASE_PARSED_V1,
    TOPOLOGY_CONTROLLER_RELEASE_REQUESTED,
)

REDIS_URL       = os.environ.get("REDIS_URL", "")

# Names this component as the producer of the entries it writes to Redis, such as
# the dead letters of release.requested messages it cannot process.
COMPONENT_NAME  = "topology-controller"

# Serves /health and /ready for the k8s liveness/readiness probes (see
# deploy/continuo/templates/deployment.yaml and values.yaml's
# topology-controller.httpPort). Not in _REQUIRED: an operational default is
# fine, unlike REDIS_URL/S3_* which must be explicitly wired per environment.
HTTP_PORT       = int(os.environ.get("HTTP_PORT", "8086"))

# Serves GET /metrics (Prometheus text format) on a listener of its own, apart
# from the probe port above, so a scrape never shares a socket with the probes.
# METRICS_PORT overrides it; metrics_port() validates the value.
DEFAULT_METRICS_PORT = 9464

S3_ENDPOINT_URL = os.environ.get("S3_ENDPOINT_URL", "")
S3_BUCKET       = os.environ.get("S3_BUCKET", "")
S3_ENV          = os.environ.get("S3_ENV", "")

AWS_DEFAULT_REGION    = os.environ.get("AWS_DEFAULT_REGION", "")

# Engine name (as the chart declares it in validation.engine, injected through
# the shared ConfigMap as WAREHOUSE_ENGINE) -> the sqlglot dialect this component
# reads and writes SQL with. Defaults to postgres when unset, which is what an
# install that never chose an engine runs.
#
# An engine missing from this map has no verified sqlglot behaviour here, so
# startup fails rather than silently reading one engine's SQL under another
# engine's rules and emitting the result to the warehouse: the postgres dialect
# renders a cast as CAST(x AS TEXT), which Trino rejects.
#
# pkg/warehouse's Go test TestTopologyControllerMapsEveryEngineToItsDialect reads
# this map and holds it to pkg/warehouse.Dialect, the dialect agent-remediation
# packages a fix under, so a change here changes that table too.
_ENGINE_DIALECTS = {
    "postgres": "postgres",
    "trino": "trino",
    "duckdb": "duckdb",
}


def supported_engines() -> tuple[str, ...]:
    """Return the warehouse engines this component can read, in the order
    _ENGINE_DIALECTS lists them."""
    return tuple(_ENGINE_DIALECTS)


def _warehouse_engine() -> str:
    """Return the configured WAREHOUSE_ENGINE, postgres when unset or empty."""
    return os.environ.get("WAREHOUSE_ENGINE", "") or "postgres"


def _unsupported_engine(engine: str, supported: Iterable[str]) -> RuntimeError:
    return RuntimeError(
        f"unsupported WAREHOUSE_ENGINE {engine!r}: expected one of "
        f"{', '.join(sorted(supported))}"
    )


def warehouse_dialect() -> str:
    """Return the sqlglot dialect for the configured warehouse engine.

    Raises RuntimeError for an engine with no dialect mapping. validate() calls
    this at startup so an unsupported engine fails at boot rather than partway
    through a release.
    """
    engine = _warehouse_engine()
    try:
        return _ENGINE_DIALECTS[engine]
    except KeyError:
        raise _unsupported_engine(engine, _ENGINE_DIALECTS) from None


# Engine name -> the relations that engine keeps for itself, which a node's SQL
# may read but no release produces, so none of them becomes a node. The keys are
# exactly _ENGINE_DIALECTS' (test_system_relations_cover_exactly_the_supported_engines
# pins it), so every engine this component can read has its system relations listed.
#
# postgres reserves every schema name that starts with pg_ (pg_catalog, pg_toast,
# pg_temp_N), and information_schema is the standard catalog schema. trino has an
# information_schema in every catalog, and its system catalog holds the runtime,
# metadata and jdbc schemas. duckdb keeps information_schema and pg_catalog in its
# system catalog, where no one can create a table, and its system and temp
# catalogs are its own. The built-in views of duckdb's system catalog that a
# query reaches as main.<view> (main.duckdb_tables, main.sqlite_master) are not
# listed: a table of the same name in the warehouse's main schema takes their
# place, so such a name may be a table a release or the company builds.
_SYSTEM_RELATIONS = {
    "postgres": SystemRelations(
        schemas=frozenset({"information_schema"}),
        schema_prefixes=("pg_",),
    ),
    "trino": SystemRelations(
        schemas=frozenset({"information_schema"}),
        catalogs=frozenset({"system"}),
    ),
    "duckdb": SystemRelations(
        schemas=frozenset({"information_schema", "pg_catalog"}),
        catalogs=frozenset({"system", "temp"}),
    ),
}


def system_relations_for(engine: str) -> SystemRelations:
    """Return the system relations of a warehouse engine.

    Raises RuntimeError for an engine with no entry in _SYSTEM_RELATIONS.
    """
    try:
        return _SYSTEM_RELATIONS[engine]
    except KeyError:
        raise _unsupported_engine(engine, _SYSTEM_RELATIONS) from None


def warehouse_system_relations() -> SystemRelations:
    """Return the system relations of the configured warehouse engine.

    Raises RuntimeError for an engine with no entry in _SYSTEM_RELATIONS.
    validate() calls this at startup, so an engine whose system relations are
    not listed fails at boot rather than turning one of them into a node.
    """
    return system_relations_for(_warehouse_engine())


# LOG_LEVEL (the chart's global.logLevel, injected through the shared
# ConfigMap) -> the logging level this component logs at, matched without regard
# to case. These are the names every Go component accepts
# (pkg/config.AcceptedLogLevels, in the same order; pkg/streams'
# TestTopologyControllerLogLevelsMatchTheGoComponents pins the two). Unset or
# empty is INFO.
_LOG_LEVELS = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warn": logging.WARNING,
    "warning": logging.WARNING,
    "error": logging.ERROR,
}


def log_level() -> int:
    """Return the logging level LOG_LEVEL names.

    Raises RuntimeError for a name outside _LOG_LEVELS, so a level this component
    cannot honour stops it at startup rather than logging at another level.
    """
    raw = os.environ.get("LOG_LEVEL", "")
    if not raw:
        return logging.INFO
    try:
        return _LOG_LEVELS[raw.lower()]
    except KeyError:
        raise RuntimeError(
            f"unsupported LOG_LEVEL {raw!r}: expected one of {', '.join(_LOG_LEVELS)}"
        ) from None


def metrics_port() -> int:
    """Return the port METRICS_PORT names, DEFAULT_METRICS_PORT when it is unset or empty.

    A value is accepted only when it is written as ASCII digits and lies in
    1..65535. int() alone would also take "9_464", " 9464" and non-ASCII
    digits, which a port setting never means. Raises RuntimeError for any
    other value, so a port this component cannot bind stops it at startup.
    """
    raw = os.environ.get("METRICS_PORT", "")
    if not raw:
        return DEFAULT_METRICS_PORT
    if re.fullmatch(r"[0-9]+", raw) and 1 <= int(raw) <= 65535:
        return int(raw)
    raise RuntimeError(
        f"unsupported METRICS_PORT {raw!r}: expected a whole number from 1 to 65535"
    )


# REDIS_ACL_MODE (the chart's Redis login mode, injected through the shared
# ConfigMap): in perComponent mode each component signs in as its own Redis login,
# whose rule fences it to its own keys, and the component refuses to start when
# its login reaches keys outside them (adapters.redis.fence). In shared mode
# every component signs in with the same password and nothing is checked. These
# are the values pkg/config accepts for the Go components. Unset is shared.
REDIS_ACL_MODE_SHARED = "shared"
REDIS_ACL_MODE_PER_COMPONENT = "perComponent"
_REDIS_ACL_MODES = (REDIS_ACL_MODE_SHARED, REDIS_ACL_MODE_PER_COMPONENT)


def redis_acl_mode() -> str:
    """Return the REDIS_ACL_MODE this install declares.

    Raises RuntimeError for any other value than the two modes, so a mode this
    component cannot honour stops it at startup instead of skipping the check.
    """
    raw = os.environ.get("REDIS_ACL_MODE", "")
    if not raw:
        return REDIS_ACL_MODE_SHARED
    if raw not in _REDIS_ACL_MODES:
        raise RuntimeError(
            f"unsupported REDIS_ACL_MODE {raw!r}: expected one of {', '.join(_REDIS_ACL_MODES)}"
        )
    return raw


# ONTOLOGY_ENABLED (the chart's contracts.ontology.enabled, injected through the
# shared ConfigMap): with it true, a release carrying the install's ontology
# resolves each contract of a project the ontology declares and checks the
# contracts against it. With it false or unset, a contract is stored without its
# ontology part and an ontology a release carries is ignored.
_ONTOLOGY_SWITCH = {"true": True, "false": False}


def ontology_enabled() -> bool:
    """Return the ONTOLOGY_ENABLED this install declares: False when it is unset or empty.

    Raises RuntimeError for any value other than `true` or `false`, in lower case
    and without surrounding space, the two words the chart renders, so a switch
    this component cannot read stops it at startup instead of reading as off.
    """
    raw = os.environ.get("ONTOLOGY_ENABLED", "")
    if not raw:
        return False
    try:
        return _ONTOLOGY_SWITCH[raw]
    except KeyError:
        raise RuntimeError(f"unsupported ONTOLOGY_ENABLED {raw!r}: expected true or false") from None


# Candidate-parse flow: release.requested:v1 → release.parsed:v1.
RELEASE_REQUESTED_STREAM         = RELEASE_REQUESTED_V1
RELEASE_REQUESTED_GROUP          = TOPOLOGY_CONTROLLER_RELEASE_REQUESTED
RELEASE_PARSED_STREAM            = RELEASE_PARSED_V1

_REQUIRED = [
    "REDIS_URL",
    "S3_ENDPOINT_URL", "S3_BUCKET", "S3_ENV", "AWS_DEFAULT_REGION",
]

# Credentials that must be given, each as the variable or as <NAME>_FILE.
_REQUIRED_SECRETS = [
    "REDIS_PASSWORD",
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
    "OBJECT_ENCRYPTION_KEY",
]

# The length of the install key the tenants' sealed files are keyed from.
_OBJECT_KEY_BYTES = 32


def object_encryption_key() -> bytes:
    """The install key every tenant's sealed files are keyed from (OBJECT_ENCRYPTION_KEY,
    a credential, standard base64 of 32 bytes). Raises RuntimeError, which never quotes
    the value, for any other value."""
    encoded = read_secret("OBJECT_ENCRYPTION_KEY").strip()
    try:
        key = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        key = b""
    if len(key) != _OBJECT_KEY_BYTES:
        raise RuntimeError("OBJECT_ENCRYPTION_KEY is not standard base64 of 32 bytes")
    return key


def validate() -> None:
    """Raise RuntimeError listing all missing required env vars.

    A credential counts as present when read_secret finds it in the variable
    or in its <NAME>_FILE; a credential given both ways, or as an unreadable or
    empty file, raises read_secret's error. Also rejects a REDIS_URL that
    carries credentials (they come from REDIS_USERNAME and REDIS_PASSWORD), an
    OBJECT_ENCRYPTION_KEY that is no key of 32 bytes, an
    unsupported WAREHOUSE_ENGINE, which is optional but must name an engine
    this component has a SQL dialect and a list of system relations for, a
    LOG_LEVEL that names no level this component logs at, a METRICS_PORT that is
    not a whole number from 1 to 65535, a REDIS_ACL_MODE other than shared
    or perComponent, and an ONTOLOGY_ENABLED other than true or false.
    """
    missing = [key for key in _REQUIRED if not os.environ.get(key)]
    missing += [key for key in _REQUIRED_SECRETS if not read_secret(key)]
    if missing:
        raise RuntimeError(f"missing required env vars: {', '.join(missing)}")
    if "@" in os.environ["REDIS_URL"]:
        raise RuntimeError(
            "REDIS_URL must not carry credentials; set REDIS_USERNAME and REDIS_PASSWORD"
        )
    object_encryption_key()
    warehouse_dialect()
    warehouse_system_relations()
    log_level()
    metrics_port()
    redis_acl_mode()
    ontology_enabled()
