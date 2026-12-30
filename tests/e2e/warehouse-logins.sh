#!/usr/bin/env bash
# Gives every project of tests/e2e/k8s/warehouse-projects its warehouse logins
# on the stack's warehouse engine (scripts/lib/warehouse-engine.sh), their
# Secrets in the kind cluster, and prints the worker's WORKER_SECRET_ROLES for
# them on stdout, as a company does for an install (deploy/WAREHOUSE-LOGINS.md).
# Safe to run again: it creates what is missing and sets the rest again.
#
# On Trino and DuckDB only the projects whose fourth field is every-engine get
# Secrets, since the others' SQL is Postgres's. Neither warehouse of the stack
# keeps logins apart: a project's Trino user is its login's name, with no
# password, and every project opens the DuckLake as continuo_warehouse, which
# owns its catalog, the database e2e_lake of the compose Postgres. A project's
# two Secrets hold the same settings there. The script makes the schemas
# e2e_schema and e2e_raw with fixtures/schema-check/warehouse.py in the
# validation image, as a Job reaches the warehouse.
#
# On Postgres each project gets logins of its own on the compose Postgres and
# the grants of the design: it reads only the tables it refers to, and creates
# only in its own place. For each project P (continuo_wh_<P with - as _>):
#   - its own login, which creates in e2e_schema, owns the tables its Jobs
#     build there, may create schemas (its release checks' candidate schemas),
#     and reads its own tables and what P reads; the Secret
#     continuo-warehouse-<P> names it.
#   - its verify login, <login>_verify, which reads P's own tables and what P
#     reads, and creates nothing outside the candidate schemas; the Secret
#     continuo-warehouse-verify-<P> names it.
# Both join the group continuo_candidate, which shares every candidate schema
# (_candidate_...): a release check builds each table with the login of the
# project that owns it, and the next table reads it. The event trigger
# continuo_grant_candidate_schema gives the group USAGE and CREATE on each
# candidate schema any login creates, and SELECT on every table any member of
# the group creates there. The tables there are empty, except a seed a
# release changed, which the seed build loads in full.
# What P reads is its line's third field: another project (the tables that
# project's login owns in e2e_schema) or schema:<schema> (every table of a
# schema continuo_warehouse owns, the tables no project builds). Each read is
# granted on the tables there now and, through default privileges, on those
# their owner creates later. continuo_warehouse owns e2e_schema and e2e_raw and
# plays the ingestion tool; the tests sign in as continuo_svc.
# A python project also maps csv_source to the MinIO keys of continuo-job-s3
# (k8s/job-s3-secret.yaml) with MinIO's address and region, and api_secret to
# continuo-api-probe. Every Secret holds the keys the engine's runtime reads
# (POSTGRES_HOST, _PORT, _DB, _USER, _PASSWORD on Postgres), so one dbt profile
# serves every project.
#
# Needs: the compose Postgres running (the docker-compose.yml of the repository
# root), on Trino seed-load-trino too and on DuckDB MinIO, kubectl pointed at
# the kind cluster, and DOCKER_BRIDGE_IP, the address
# a pod in kind reaches the host's Postgres and MinIO at. PROJECTS_FILE names
# another projects file (warehouse-logins_test.sh sets it).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
PROJECTS_FILE="${PROJECTS_FILE:-${SCRIPT_DIR}/k8s/warehouse-projects}"
NAMESPACE="${NAMESPACE:-default}"
: "${DOCKER_BRIDGE_IP:?set DOCKER_BRIDGE_IP, the docker bridge gateway a pod in kind reaches the host at}"
# WAREHOUSE_ENGINE, WAREHOUSE_PORT and VALIDATION_IMAGE_REF.
source "${REPO_ROOT}/scripts/lib/common.sh"
source "${REPO_ROOT}/scripts/lib/registry.sh"

login_of() { printf 'continuo_wh_%s' "${1//-/_}"; }

projects=()
kinds=()
reads=()
while read -r project kind read engines _; do
  case "$project" in "" | \#*) continue ;; esac
  [[ $project =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || { echo "warehouse-logins.sh: project '$project' is no lowercase name" >&2; exit 1; }
  [[ $kind == dbt || $kind == python ]] || { echo "warehouse-logins.sh: project $project has kind '$kind', not dbt or python" >&2; exit 1; }
  [[ -z $engines || $engines == every-engine ]] || { echo "warehouse-logins.sh: project $project has the fourth field '$engines', not every-engine or nothing" >&2; exit 1; }
  if [ "$WAREHOUSE_ENGINE" != postgres ] && [ -z "$engines" ]; then continue; fi
  projects+=("$project")
  kinds+=("$kind")
  reads+=("${read:--}")
done <"$PROJECTS_FILE"

# grant_reads <owner> <schema> <readers>: SELECT for readers (comma-separated
# roles) on every table owner has in schema now, and on the ones it creates
# there later.
# shellcheck disable=SC2016 # the $do$ quote of a DO block is SQL, not a shell expansion
grant_reads() {
  printf 'ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA %s GRANT SELECT ON TABLES TO %s;\n' "$1" "$2" "$3"
  printf 'DO $do$ DECLARE t record; BEGIN\n'
  printf '  FOR t IN SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace\n'
  printf "    WHERE n.nspname = '%s' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND pg_get_userbyid(c.relowner) = '%s' LOOP\n" "$2" "$1"
  printf "    EXECUTE format('GRANT SELECT ON %%I.%%I TO %s', '%s', t.relname);\n" "$3" "$2"
  printf '  END LOOP;\nEND $do$;\n'
}

# postgres_logins makes every project's logins and grants on the compose
# Postgres.
postgres_logins() {
  local sql project login l i readers entries entry schema
  sql="$(
    cat <<'SQL'
CREATE SCHEMA IF NOT EXISTS e2e_schema AUTHORIZATION continuo_warehouse;
CREATE SCHEMA IF NOT EXISTS e2e_raw AUTHORIZATION continuo_warehouse;
DO $do$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'continuo_candidate') THEN
    CREATE ROLE continuo_candidate NOLOGIN;
  END IF;
END $do$;
SQL
    for project in "${projects[@]}"; do
      login="$(login_of "$project")"
      for l in "$login" "${login}_verify"; do
        cat <<SQL
DO \$do\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${l}') THEN
    CREATE ROLE ${l} LOGIN PASSWORD 'local-${l}';
  END IF;
END \$do\$;
SQL
      done
      cat <<SQL
DO \$do\$ BEGIN
  IF pg_has_role('${login}', 'continuo_warehouse', 'MEMBER') THEN
    REVOKE continuo_warehouse FROM ${login};
  END IF;
END \$do\$;
ALTER ROLE ${login} RESET role;
GRANT CONNECT, CREATE ON DATABASE continuo_dbt TO ${login};
GRANT CONNECT ON DATABASE continuo_dbt TO ${login}_verify;
GRANT USAGE, CREATE ON SCHEMA e2e_schema TO ${login};
GRANT USAGE ON SCHEMA e2e_schema TO ${login}_verify;
GRANT continuo_candidate TO ${login}, ${login}_verify;
SQL
    done
    for i in "${!projects[@]}"; do
      login="$(login_of "${projects[$i]}")"
      readers="${login}, ${login}_verify"
      grant_reads "$login" e2e_schema "${login}_verify"
      [ "${reads[$i]}" = - ] && continue
      IFS=, read -r -a entries <<<"${reads[$i]}"
      for entry in "${entries[@]}"; do
        case "$entry" in
          (schema:*)
            schema="${entry#schema:}"
            [[ $schema =~ ^[a-z_][a-z0-9_]*$ ]] || { echo "warehouse-logins.sh: ${projects[$i]} reads '$entry', no schema name" >&2; exit 1; }
            printf 'GRANT USAGE ON SCHEMA %s TO %s;\n' "$schema" "$readers"
            grant_reads continuo_warehouse "$schema" "$readers"
            ;;
          (*)
            [[ " ${projects[*]} " == *" ${entry} "* ]] || { echo "warehouse-logins.sh: ${projects[$i]} reads '$entry', which is no project of $PROJECTS_FILE" >&2; exit 1; }
            grant_reads "$(login_of "$entry")" e2e_schema "$readers"
            ;;
        esac
      done
    done
    cat <<'SQL'
DO $do$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'e2e_schema' AND pg_get_userbyid(c.relowner) = 'continuo_warehouse') THEN
    RAISE WARNING 'e2e_schema holds tables continuo_warehouse owns, from a stack set up before each project had its own login: a Job cannot replace them. Run make nuke and scripts/setup.sh again.';
  END IF;
END $do$;
CREATE OR REPLACE FUNCTION public.continuo_grant_candidate_schema() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  obj record;
  created text;
  member text;
BEGIN
  FOR obj IN SELECT * FROM pg_event_trigger_ddl_commands() WHERE command_tag = 'CREATE SCHEMA' LOOP
    SELECT nspname INTO created FROM pg_namespace WHERE oid = obj.objid;
    IF created LIKE '\_candidate\_%' THEN
      EXECUTE format('GRANT USAGE, CREATE ON SCHEMA %I TO continuo_candidate', created);
      FOR member IN SELECT m.rolname FROM pg_auth_members a
          JOIN pg_roles r ON r.oid = a.roleid JOIN pg_roles m ON m.oid = a.member
          WHERE r.rolname = 'continuo_candidate' LOOP
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO continuo_candidate', member, created);
      END LOOP;
    END IF;
  END LOOP;
END
$fn$;
REVOKE ALL ON FUNCTION public.continuo_grant_candidate_schema() FROM PUBLIC;
DROP EVENT TRIGGER IF EXISTS continuo_grant_candidate_schema;
CREATE EVENT TRIGGER continuo_grant_candidate_schema ON ddl_command_end
  WHEN TAG IN ('CREATE SCHEMA')
  EXECUTE FUNCTION public.continuo_grant_candidate_schema();
SQL
  )"
  (cd "$REPO_ROOT" && docker compose exec -T postgres psql -q -v ON_ERROR_STOP=1 -U continuo_svc -d continuo_dbt) <<<"$sql" >&2 || {
    echo "warehouse-logins.sh: could not create the warehouse logins on the compose Postgres" >&2
    return 1
  }
}

# lake_catalog makes the database that holds the DuckLake's catalog.
lake_catalog() {
  (cd "$REPO_ROOT" && docker compose exec -T postgres psql -q -v ON_ERROR_STOP=1 -U continuo_svc -d postgres) >&2 <<'SQL' || {
SELECT 'CREATE DATABASE e2e_lake OWNER continuo_warehouse' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'e2e_lake') \gexec
SQL
    echo "warehouse-logins.sh: could not create the database e2e_lake on the compose Postgres" >&2
    return 1
  }
}

# settings_of <login> prints the settings that open the warehouse as login, one
# KEY=value a line: the variables the engine's runtime reads.
settings_of() {
  case "$WAREHOUSE_ENGINE" in
    postgres)
      printf '%s\n' "POSTGRES_HOST=$DOCKER_BRIDGE_IP" "POSTGRES_PORT=$WAREHOUSE_PORT" POSTGRES_DB=continuo_dbt \
        "POSTGRES_USER=$1" "POSTGRES_PASSWORD=local-$1"
      ;;
    trino)
      printf '%s\n' "TRINO_HOST=$DOCKER_BRIDGE_IP" "TRINO_PORT=$WAREHOUSE_PORT" TRINO_CATALOG=iceberg "TRINO_USER=$1" \
        TRINO_HTTP_SCHEME=http
      ;;
    duckdb)
      printf '%s\n' "DUCKDB_CATALOG_HOST=$DOCKER_BRIDGE_IP" "DUCKDB_CATALOG_PORT=$WAREHOUSE_PORT" DUCKDB_CATALOG_DB=e2e_lake \
        DUCKDB_CATALOG_USER=continuo_warehouse DUCKDB_CATALOG_PASSWORD=local-continuo_warehouse \
        DUCKDB_DATA_PATH=s3://continuo/e2e-lake/ "DUCKDB_S3_ENDPOINT=$DOCKER_BRIDGE_IP:9000" DUCKDB_S3_REGION=us-east-1 \
        DUCKDB_S3_ACCESS_KEY_ID=minioadmin DUCKDB_S3_SECRET_ACCESS_KEY=minioadmin DUCKDB_S3_URL_STYLE=path DUCKDB_S3_USE_SSL=false
      ;;
  esac
}

# make_schemas makes e2e_schema and e2e_raw on Trino and DuckDB. It runs SQL in
# the validation image, which holds the engine's client, from a container that
# reaches the warehouse at the docker bridge's gateway, as a Job does.
make_schemas() {
  echo '["CREATE SCHEMA IF NOT EXISTS e2e_schema", "CREATE SCHEMA IF NOT EXISTS e2e_raw"]' |
    docker run --rm -i --env-file <(settings_of continuo_warehouse) -e ENGINE="$WAREHOUSE_ENGINE" --entrypoint python \
      "$VALIDATION_IMAGE_REF" -c "$(<"${SCRIPT_DIR}/fixtures/schema-check/warehouse.py")" >&2 || {
    echo "warehouse-logins.sh: could not create the schemas e2e_schema and e2e_raw on the stack's $WAREHOUSE_ENGINE warehouse" >&2
    return 1
  }
}

case "$WAREHOUSE_ENGINE" in
  postgres) postgres_logins ;;
  duckdb) lake_catalog ;;
esac
if [ "$WAREHOUSE_ENGINE" != postgres ]; then
  make_schemas
fi

secret_of() { # secret_of <name> <login>
  settings_of "$2" | kubectl create secret generic "$1" -n "$NAMESPACE" --from-env-file=/dev/stdin \
    --dry-run=client -o yaml | kubectl apply -f - >&2
}

roles=""
for i in "${!projects[@]}"; do
  project="${projects[$i]}"
  login="$(login_of "$project")"
  secret_of "continuo-warehouse-${project}" "$login"
  secret_of "continuo-warehouse-verify-${project}" "${login}_verify"
  entry="\"${project}\":{\"warehouse\":{\"secret\":\"continuo-warehouse-${project}\"},\"warehouse_verify\":{\"secret\":\"continuo-warehouse-verify-${project}\"}"
  if [ "${kinds[$i]}" = python ]; then
    entry+=",\"csv_source\":{\"secret\":\"continuo-job-s3\",\"keys\":{\"AWS_ACCESS_KEY_ID\":\"AWS_ACCESS_KEY_ID\",\"AWS_SECRET_ACCESS_KEY\":\"AWS_SECRET_ACCESS_KEY\"},\"values\":{\"S3_ENDPOINT_URL\":\"http://${DOCKER_BRIDGE_IP}:9000\",\"AWS_DEFAULT_REGION\":\"us-east-1\"}}"
    entry+=",\"api_secret\":[\"continuo-api-probe\"]"
  fi
  roles+="${roles:+,}${entry}}"
done
printf '{%s}\n' "$roles"
