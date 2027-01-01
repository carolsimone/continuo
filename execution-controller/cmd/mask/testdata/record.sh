#!/bin/sh
# Records what a real runtime writes into the telemetry folder, on real engines,
# in Docker. Each FOLDER beside this script gets the runtime's file, and in
# versions.txt the versions of the packages that wrote it. Each takes its
# versions from where the repository pins them:
#
#   dbt-logs/postgres          dbt/base/Dockerfile, the image the e2e projects build on
#   dbt-logs/trino             tests/trino-seed-load/uv.lock
#   dbt-logs/duckdb            tests/duckdb-seed-load/uv.lock
#   dbt-logs/postgres-oldest   the oldest dbt-core deploy/dbt-image-contract.md allows
#   python-spans/postgres      tests/e2e/fixtures/py-probe/Dockerfile, the image of the
#   python-spans/trino         e2e Python nodes, and the images of the same runtime for
#   python-spans/duckdb        the other two engines
#
# A log of dbt is of two `dbt build` of dbt-logs/project: the model templated, whose
# template sends a query, and then the rest. A file of spans is of one run of the
# Python node in python-spans/node.
#
# usage: record.sh FOLDER...
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=${ROOT:-$(cd "$here/../../../.." && pwd)}
uv_image=ghcr.io/astral-sh/uv:python3.12-bookworm-slim
run=record-telemetry-$$
# The tar of macOS adds a file of its own for each one otherwise.
export COPYFILE_DISABLE=1
trap 'docker rm -f $run-postgres $run-trino >/dev/null 2>&1 || true; docker network rm $run >/dev/null 2>&1 || true' EXIT
docker network create "$run" >/dev/null

# ready NAME COMMAND... waits until COMMAND succeeds in the container NAME.
ready() {
  container=$1; shift
  for _ in $(seq 60); do
    if docker exec "$container" "$@" >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo "$container did not start" >&2
  exit 1
}

# start_postgres starts Postgres, or empties the one that runs.
start_postgres() {
  docker inspect "$run-postgres" >/dev/null 2>&1 ||
    docker run -d --name "$run-postgres" --network "$run" -e POSTGRES_PASSWORD=postgres postgres:16.4 >/dev/null
  ready "$run-postgres" pg_isready -h 127.0.0.1 -U postgres
  docker exec "$run-postgres" psql -qU postgres -c 'drop schema if exists analytics cascade' 2>/dev/null
}

# start_trino starts Trino, unless it runs. Beside the image's own catalogs it has
# one of Iceberg, which the Python runtime writes to, with its files on the
# container's disk.
start_trino() {
  docker inspect "$run-trino" >/dev/null 2>&1 ||
    docker run -d --name "$run-trino" --network "$run" --memory 2g --entrypoint sh trinodb/trino:476 -c '
      mkdir /tmp/lake
      printf "%s\n" connector.name=iceberg iceberg.catalog.type=TESTING_FILE_METASTORE hive.metastore.catalog.dir=local:/// \
        fs.native-local.enabled=true local.location=/tmp/lake >/etc/trino/catalog/iceberg.properties
      exec /usr/lib/trino/bin/run-trino' >/dev/null
  ready "$run-trino" trino --execute 'show schemas from iceberg'
}

# record_dbt FOLDER ENGINE IMAGE DBT [FILE...] builds the project in IMAGE, where
# DBT is the command that runs a program beside dbt. FILEs go into the project's
# folder.
record_dbt() {
  folder=$1 engine=$2 image=$3 dbt=$4; shift 4
  mkdir -p "$here/$folder"
  { mkdir "$here/$folder/in" && cp -R "$here/dbt-logs/project/." "$@" "$here/$folder/in/"; tar -C "$here/$folder/in" -cf - .; rm -r "$here/$folder/in"; } |
    docker run --rm -i --network "$run" --user 0 --entrypoint sh \
      -e ENGINE="$engine" -e WAREHOUSE_HOST="$run-$engine" -e DBT="$dbt" \
      -e DBT_LOG_PATH=/tmp/log -e DBT_LOG_FORMAT_FILE=json -e DBT_LOG_LEVEL_FILE=debug \
      -e DBT_SEND_ANONYMOUS_USAGE_STATS=false "$image" -c '
        mkdir /tmp/shop && cd /tmp/shop && tar xf -
        # The rest starts with a seed, which has no template. So the model is built
        # first: then dbt sends the query of its template before it executes a node.
        $DBT dbt build --profiles-dir . --select templated >&2
        # One table of the rest fails, so dbt does too.
        $DBT dbt build --profiles-dir . --exclude templated >&2 || true
        $DBT python -c "
from importlib.metadata import distributions
names = {d.name.replace(\"_\", \"-\") + \"==\" + d.version for d in distributions()}
print(*sorted(n for n in names if n.startswith(\"dbt-\")), sep=\"\n\")" >/tmp/log/versions.txt
        tar -C /tmp/log -cf - dbt.log versions.txt' |
    tar -C "$here/$folder" -xf -
}

# record_python FOLDER ENGINE runs the node with the Python runtime for ENGINE.
# DuckDB keeps the names of its tables in Postgres.
record_python() {
  folder=$1 engine=$2
  version=$(sed -n 's/^FROM .*continuo-python-runtime-postgres:\([^ ]*\).*/\1/p' "$root/tests/e2e/fixtures/py-probe/Dockerfile")
  mkdir -p "$here/$folder"
  tar -C "$here/python-spans/node" -cf - . |
    docker run --rm -i --network "$run" --entrypoint sh \
      -e POSTGRES_HOST="$run-postgres" -e POSTGRES_DB=postgres -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
      -e TRINO_HOST="$run-trino" -e TRINO_CATALOG=iceberg \
      -e DUCKDB_CATALOG_HOST="$run-postgres" -e DUCKDB_CATALOG_DB=postgres -e DUCKDB_CATALOG_USER=postgres \
      -e DUCKDB_CATALOG_PASSWORD=postgres -e DUCKDB_DATA_PATH=/tmp/lake/ \
      -e NODE_ID=python-node.shop.analytics.orders -e TARGET_SCHEMA=analytics -e TABLE_NAME=orders \
      -e CONTRACT_DIR=/tmp/shop/contracts -e APP_ROOT=/tmp/shop -e CONTINUO_NODE_TELEMETRY_FOLDER=/tmp/telemetry \
      "ghcr.io/carolsimone/continuo-python-runtime-$engine:$version" -c '
        set -e
        mkdir /tmp/shop /tmp/telemetry && cd /tmp/shop && tar xf -
        continuo-runtime run >&2
        pip list --format=freeze | grep -E "^(continuo|opentelemetry)-" >/tmp/telemetry/versions.txt
        tar -C /tmp/telemetry -cf - python-runtime-spans.jsonl versions.txt' |
    tar -C "$here/$folder" -xf -
}

for folder in "$@"; do
  case $folder in
    */postgres* | python-spans/duckdb) start_postgres ;;
    */trino) start_trino ;;
  esac
  case $folder in
    dbt-logs/postgres) record_dbt "$folder" postgres "$(docker build -q "$root/dbt/base")" '' ;;
    dbt-logs/trino | dbt-logs/duckdb)
      engine=${folder#dbt-logs/}
      record_dbt "$folder" "$engine" "$uv_image" 'uv run --frozen' "$root/tests/$engine-seed-load/pyproject.toml" "$root/tests/$engine-seed-load/uv.lock"
      ;;
    dbt-logs/postgres-oldest)
      oldest=$(sed -n 's/.*dbt-core \([0-9.]*\) or later.*/\1/p' "$root/deploy/dbt-image-contract.md")
      # That dbt runs on Python 3.11 and with protobuf 4 at most.
      record_dbt "$folder" postgres "$uv_image" "uv run --no-project --python 3.11 --with dbt-postgres==$oldest --with protobuf<5"
      ;;
    python-spans/postgres | python-spans/trino | python-spans/duckdb) record_python "$folder" "${folder#python-spans/}" ;;
    *) echo "record.sh knows no folder $folder" >&2; exit 2 ;;
  esac
done
