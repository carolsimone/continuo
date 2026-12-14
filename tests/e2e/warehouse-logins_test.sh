#!/usr/bin/env bash
# shellcheck disable=SC2016,SC2034 # assert evals each check, written in single quotes, and the checks read rc, out, err, sql and secrets
# Tests tests/e2e/warehouse-logins.sh with docker and kubectl replaced by stubs
# on PATH, so it needs neither the compose Postgres nor a kind cluster. The
# docker stub keeps the SQL the script sends to psql; the kubectl stub keeps
# each Secret's name and login. Each case writes its own projects file.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="${HERE}/warehouse-logins.sh"

fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

WORK="$(mktemp -d "${TMPDIR:-/tmp}/warehouse-logins-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT
mkdir -p "${WORK}/bin"
cat >"${WORK}/bin/docker" <<'STUB'
#!/usr/bin/env bash
cat >"${STUB_SQL}"
STUB
cat >"${WORK}/bin/kubectl" <<'STUB'
#!/usr/bin/env bash
if [ "$1" = create ]; then
  user=""
  for a in "$@"; do
    case "$a" in --from-literal=POSTGRES_USER=*) user="${a#--from-literal=POSTGRES_USER=}" ;; esac
  done
  echo "$4 $user" >>"${STUB_SECRETS}"
fi
exit 0
STUB
chmod +x "${WORK}/bin/docker" "${WORK}/bin/kubectl"

# run_with <projects file content>: runs the script on it; sets rc, out, err.
run_with(){
  printf '%s\n' "$1" >"${WORK}/projects"
  : >"${WORK}/sql"
  : >"${WORK}/secrets"
  PATH="${WORK}/bin:${PATH}" STUB_SQL="${WORK}/sql" STUB_SECRETS="${WORK}/secrets" \
    PROJECTS_FILE="${WORK}/projects" DOCKER_BRIDGE_IP=10.0.0.1 \
    bash "$SCRIPT" >"${WORK}/out" 2>"${WORK}/err"
  rc=$?
  out="$(cat "${WORK}/out")"
  err="$(cat "${WORK}/err")"
}

echo "--- a projects file it cannot honour is refused, naming the line's fault, before any SQL"
run_with 'Sales dbt -'
assert "an upper-case project name is refused" '[ $rc -ne 0 ] && [[ $err == *"project '"'"'Sales'"'"' is no lowercase name"* ]] && [ ! -s "${WORK}/sql" ]'
run_with 'sales spark -'
assert "a kind other than dbt or python is refused" '[ $rc -ne 0 ] && [[ $err == *"project sales has kind '"'"'spark'"'"', not dbt or python"* ]] && [ ! -s "${WORK}/sql" ]'
run_with 'sales dbt crm'
assert "a read of no project of the file is refused" '[ $rc -ne 0 ] && [[ $err == *"sales reads '"'"'crm'"'"', which is no project of ${WORK}/projects"* ]] && [ ! -s "${WORK}/sql" ]'
run_with 'sales dbt schema:Raw-Data'
assert "a schema read of no schema name is refused" '[ $rc -ne 0 ] && [[ $err == *"sales reads '"'"'schema:Raw-Data'"'"', no schema name"* ]] && [ ! -s "${WORK}/sql" ]'

echo "--- each project gets its two logins, the reads the file names and no others"
run_with '# a comment line
sales dbt crm,schema:raw
crm dbt -
py-1 python -'
assert "the script succeeds" '[ $rc -eq 0 ]'
sql="$(cat "${WORK}/sql")"
assert "sales' login may create schemas, its verify login may not" \
  '[[ $sql == *"GRANT CONNECT, CREATE ON DATABASE continuo_dbt TO continuo_wh_sales;"* ]] && [[ $sql == *"GRANT CONNECT ON DATABASE continuo_dbt TO continuo_wh_sales_verify;"* ]] && [[ $sql != *"CREATE ON DATABASE continuo_dbt TO continuo_wh_sales_verify"* ]]'
assert "sales and its verify login read crm's tables" \
  '[[ $sql == *"ALTER DEFAULT PRIVILEGES FOR ROLE continuo_wh_crm IN SCHEMA e2e_schema GRANT SELECT ON TABLES TO continuo_wh_sales, continuo_wh_sales_verify;"* ]]'
assert "sales and its verify login read the raw schema continuo_warehouse owns" \
  '[[ $sql == *"GRANT USAGE ON SCHEMA raw TO continuo_wh_sales, continuo_wh_sales_verify;"* ]] && [[ $sql == *"ALTER DEFAULT PRIVILEGES FOR ROLE continuo_warehouse IN SCHEMA raw GRANT SELECT ON TABLES TO continuo_wh_sales, continuo_wh_sales_verify;"* ]]'
assert "crm reads nothing of sales" \
  '[[ $sql != *"FOR ROLE continuo_wh_sales IN SCHEMA e2e_schema GRANT SELECT ON TABLES TO continuo_wh_crm"* ]]'
assert "each verify login reads its own project's tables" \
  '[[ $sql == *"FOR ROLE continuo_wh_crm IN SCHEMA e2e_schema GRANT SELECT ON TABLES TO continuo_wh_crm_verify;"* ]] && [[ $sql == *"FOR ROLE continuo_wh_py_1 IN SCHEMA e2e_schema GRANT SELECT ON TABLES TO continuo_wh_py_1_verify;"* ]]'
assert "a project's name turns - into _ in its login" '[[ $sql == *"CREATE ROLE continuo_wh_py_1 LOGIN"* ]]'
assert "every login and verify login joins the group continuo_candidate" \
  '[[ $sql == *"CREATE ROLE continuo_candidate NOLOGIN"* ]] && [[ $sql == *"GRANT continuo_candidate TO continuo_wh_sales, continuo_wh_sales_verify;"* ]] && [[ $sql == *"GRANT continuo_candidate TO continuo_wh_py_1, continuo_wh_py_1_verify;"* ]]'
assert "the event trigger gives the group CREATE on each candidate schema" \
  '[[ $sql == *"GRANT USAGE, CREATE ON SCHEMA %I TO continuo_candidate"* ]] && [[ $sql == *"LIKE '"'"'\\_candidate\\_%'"'"'"* ]]'
assert "the event trigger gives the group SELECT on the tables each member creates there" \
  '[[ $sql == *"WHERE r.rolname = '"'"'continuo_candidate'"'"'"* ]] && [[ $sql == *"ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO continuo_candidate"* ]]'
assert "no grant is tied to the login that created the schema" '[[ $sql != *"session_user"* ]]'
secrets="$(cat "${WORK}/secrets")"
assert "each project's two Secrets name its two logins" \
  '[[ $secrets == *"continuo-warehouse-sales continuo_wh_sales"* ]] && [[ $secrets == *"continuo-warehouse-verify-sales continuo_wh_sales_verify"* ]] && [[ $secrets == *"continuo-warehouse-verify-py-1 continuo_wh_py_1_verify"* ]]'
assert "WORKER_SECRET_ROLES maps a dbt project's two warehouse roles only" \
  '[[ $out == *"\"crm\":{\"warehouse\":{\"secret\":\"continuo-warehouse-crm\"},\"warehouse_verify\":{\"secret\":\"continuo-warehouse-verify-crm\"}}"* ]]'
assert "WORKER_SECRET_ROLES maps a python project's csv_source with its keys and api_secret" \
  '[[ $out == *"\"py-1\":{"*"\"csv_source\":{\"secret\":\"continuo-job-s3\",\"keys\":{"*"\"S3_ENDPOINT_URL\":\"http://10.0.0.1:9000\""*"\"api_secret\":[\"continuo-api-probe\"]}"* ]]'

exit "$fail"
