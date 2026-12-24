#!/bin/sh
# Records dbt's JSON log of one `dbt build` of project/ on real engines, in
# Docker: <name>/dbt.log, and beside it in <name>/versions.txt the versions of
# the dbt packages that wrote it. Each name takes its versions from where the
# repository pins them:
#
#   postgres          dbt/base/Dockerfile, the image the e2e projects build on
#   trino             tests/trino-seed-load/uv.lock
#   duckdb            tests/duckdb-seed-load/uv.lock
#   postgres-oldest   the oldest dbt-core deploy/dbt-image-contract.md allows
#
# usage: record.sh NAME...
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=${ROOT:-$(cd "$here/../../../../.." && pwd)}
uv_image=ghcr.io/astral-sh/uv:python3.12-bookworm-slim
run=record-dbt-logs-$$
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

# record NAME ENGINE IMAGE DBT [FILE...] builds the project in IMAGE, where DBT
# is the command that runs a program beside dbt. FILEs go into the project's
# folder.
record() {
  name=$1 engine=$2 image=$3 dbt=$4; shift 4
  mkdir -p "$here/$name"
  { mkdir "$here/$name/in" && cp -R "$here/project/." "$@" "$here/$name/in/"; tar -C "$here/$name/in" -cf - .; rm -r "$here/$name/in"; } |
    docker run --rm -i --network "$run" --user 0 --entrypoint sh \
      -e ENGINE="$engine" -e WAREHOUSE_HOST="$run-$engine" -e DBT="$dbt" \
      -e DBT_LOG_PATH=/tmp/log -e DBT_LOG_FORMAT_FILE=json -e DBT_LOG_LEVEL_FILE=debug \
      -e DBT_SEND_ANONYMOUS_USAGE_STATS=false "$image" -c '
        mkdir /tmp/shop && cd /tmp/shop && tar xf -
        # One table of the project fails, so dbt does too.
        $DBT dbt build --profiles-dir . >&2 || true
        $DBT python -c "
from importlib.metadata import distributions
names = {d.name.replace(\"_\", \"-\") + \"==\" + d.version for d in distributions()}
print(*sorted(n for n in names if n.startswith(\"dbt-\")), sep=\"\n\")" >/tmp/log/versions.txt
        tar -C /tmp/log -cf - dbt.log versions.txt' |
    tar -C "$here/$name" -xf -
}

for name in "$@"; do
  case $name in
    postgres*)
      docker inspect "$run-postgres" >/dev/null 2>&1 ||
        docker run -d --name "$run-postgres" --network "$run" -e POSTGRES_PASSWORD=postgres postgres:16.4 >/dev/null
      ready "$run-postgres" pg_isready -h 127.0.0.1 -U postgres
      docker exec "$run-postgres" psql -qU postgres -c 'drop schema if exists analytics cascade' 2>/dev/null
      ;;
    trino)
      docker run -d --name "$run-trino" --network "$run" --memory 2g trinodb/trino:476 >/dev/null
      ready "$run-trino" trino --execute 'show schemas from memory'
      ;;
  esac
  case $name in
    postgres) record postgres postgres "$(docker build -q "$root/dbt/base")" '' ;;
    trino | duckdb)
      record "$name" "$name" "$uv_image" 'uv run --frozen' "$root/tests/$name-seed-load/pyproject.toml" "$root/tests/$name-seed-load/uv.lock"
      ;;
    postgres-oldest)
      oldest=$(sed -n 's/.*dbt-core \([0-9.]*\) or later.*/\1/p' "$root/deploy/dbt-image-contract.md")
      # That dbt runs on Python 3.11 and with protobuf 4 at most.
      record postgres-oldest postgres "$uv_image" "uv run --no-project --python 3.11 --with dbt-postgres==$oldest --with protobuf<5"
      ;;
    *) echo "record.sh knows no log named $name" >&2; exit 2 ;;
  esac
done
