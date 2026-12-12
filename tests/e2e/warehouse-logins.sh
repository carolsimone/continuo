#!/usr/bin/env bash
# Gives every project of tests/e2e/k8s/warehouse-projects its own warehouse
# logins on the compose Postgres, their Secrets in the kind cluster, and prints
# the worker's WORKER_SECRET_ROLES for them on stdout, as a company does for
# an install (deploy/WAREHOUSE-LOGINS.md). Safe to run again: it creates what
# is missing and sets the rest again.
#
# For each project P (continuo_wh_<P with - as _>):
#   - its own login, which signs in with its own password and then acts as the
#     shared warehouse login continuo_warehouse (ALTER ROLE ... SET role), so
#     the tables of every project keep one owner and every test that reads or
#     drops them keeps working; the Secret continuo-warehouse-<P> names it.
#   - its verify login, <login>_verify, which may only connect: the event
#     trigger continuo_grant_candidate_schema gives it USAGE and CREATE on each
#     candidate schema (_candidate_...) its project's login creates, and SELECT
#     on every table that schema's owner creates there, and nothing else; the
#     Secret continuo-warehouse-verify-<P> names it.
# A python project also maps csv_source to the MinIO keys of continuo-job-s3
# (k8s/job-s3-secret.yaml) with MinIO's address and region, and api_secret to
# continuo-api-probe. Every Secret holds the same keys (POSTGRES_HOST, _PORT,
# _DB, _USER, _PASSWORD), so one dbt profile serves every project.
#
# Needs: the compose Postgres running (the docker-compose.yml of the repository
# root), kubectl pointed at the kind cluster, and DOCKER_BRIDGE_IP, the address
# a pod in kind reaches the host's Postgres and MinIO at.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
PROJECTS_FILE="${SCRIPT_DIR}/k8s/warehouse-projects"
NAMESPACE="${NAMESPACE:-default}"
: "${DOCKER_BRIDGE_IP:?set DOCKER_BRIDGE_IP, the docker bridge gateway a pod in kind reaches the host at}"

login_of() { printf 'continuo_wh_%s' "${1//-/_}"; }

projects=()
kinds=()
while read -r project kind _; do
  case "$project" in "" | \#*) continue ;; esac
  [[ $project =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || { echo "warehouse-logins.sh: project '$project' is no lowercase name" >&2; exit 1; }
  [[ $kind == dbt || $kind == python ]] || { echo "warehouse-logins.sh: project $project has kind '$kind', not dbt or python" >&2; exit 1; }
  projects+=("$project")
  kinds+=("$kind")
done <"$PROJECTS_FILE"

sql="$(
  for project in "${projects[@]}"; do
    login="$(login_of "$project")"
    for l in "$login" "${login}_verify"; do
      cat <<SQL
DO \$do\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${l}') THEN
    CREATE ROLE ${l} LOGIN PASSWORD 'local-${l}';
  END IF;
END \$do\$;
GRANT CONNECT ON DATABASE continuo_dbt TO ${l};
SQL
    done
    cat <<SQL
GRANT continuo_warehouse TO ${login};
ALTER ROLE ${login} SET role = 'continuo_warehouse';
SQL
  done
  cat <<'SQL'
CREATE OR REPLACE FUNCTION public.continuo_grant_candidate_schema() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  verify text := session_user || '_verify';
  obj record;
  created text;
  owner text;
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = verify) THEN
    RETURN;
  END IF;
  FOR obj IN SELECT * FROM pg_event_trigger_ddl_commands() WHERE command_tag = 'CREATE SCHEMA' LOOP
    SELECT nspname, pg_get_userbyid(nspowner) INTO created, owner FROM pg_namespace WHERE oid = obj.objid;
    IF created LIKE '\_candidate\_%' THEN
      EXECUTE format('GRANT USAGE, CREATE ON SCHEMA %I TO %I', created, verify);
      EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO %I', owner, created, verify);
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
  exit 1
}

secret_of() { # secret_of <name> <login>
  kubectl create secret generic "$1" -n "$NAMESPACE" \
    --from-literal=POSTGRES_HOST="$DOCKER_BRIDGE_IP" \
    --from-literal=POSTGRES_PORT=5432 \
    --from-literal=POSTGRES_DB=continuo_dbt \
    --from-literal=POSTGRES_USER="$2" \
    --from-literal=POSTGRES_PASSWORD="local-$2" \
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
