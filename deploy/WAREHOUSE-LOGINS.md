# Warehouse logins

Every Job continuo runs signs in to your warehouse with the login of its
project. A recipe names a **secret role**, never a Secret, and the worker
attaches the Secret that `worker.secretRoles` maps that role to for the Job's
project. A project with no mapping runs nothing that signs in: there is no
default login, and the worker refuses such a Job (`unknown_secret_role`), so
the attempt fails `recipe_refused`, naming the role and the project. A release
check whose Job the worker refuses is rejected `recipe_refused`, which starts no
AI fix: the cure is a mapping, not a code change.

continuo never creates a login or a grant in your warehouse. The logins, their
Secrets and their grants are yours. This guide says what each login needs and
shows how to give it on Postgres, Trino and DuckDB.

## The roles

| Role | Which Jobs sign in with it | What its login needs |
|---|---|---|
| `warehouse` | The project's scheduled runs; the compile and the schema Jobs that create and drop the candidate schemas (`_candidate_<release>`) of the release checks it releases; each Job of any project's release check that builds, copies or checks one of its tables (a changed seed's check included); the table check Job of any project's release check that asks which of its tables production holds; a seed's dependents check and drop | Write its own production tables; read the production tables of the projects its nodes refer to; look its own tables up in the warehouse's catalog; create schemas whose name starts with `_candidate_`; create and read tables in every candidate schema |
| `warehouse_verify` | In a fix's release check (agent remediation verifying its fix), the releasing project's containers that run the fix's code: the compile and parse containers, the build of each of that project's seeds, models and snapshots the check builds from its code (dbt loads the whole project, with the fix's files, to build one of them), and the validation of each other node the fix changed | Read what its project's `warehouse` login reads (its own production tables and the projects it reads), since a fix's code reads them and Postgres checks read rights even to plan a query; create and read tables in every candidate schema. No write in any production schema |
| `csv_source` | A `python-csv` node's run and validation, which read the node's CSV source themselves | Read the bucket that holds the CSV source |
| `api_secret` | A `python-api` node whose contract names a `continuo-api-<name>` Secret (`secret_ref`) | Whatever the API needs; list the Secret under the project's `api_secret` |

A release check builds each table with the login of the project that owns
it, in one candidate schema. When `core` changes `table_c`, which reads
finance's `table_a`:

1. finance's `warehouse` login copies `table_a` from production into core's
   candidate schema, as an empty table of its columns and types.
2. core's `warehouse` login builds `table_c` there, reading that copy: core's own
   dbt signs in with it and creates the table with no row.

Before it builds anything, the release check asks which of the tables it may
copy production holds (the table check): finance's `warehouse` login looks up
`table_a` in the warehouse's catalog, and each project's login does the same
for its own tables further up the chain, with the validation image's
`tables_exist` op (v0.19.0 and later). A table
production has never built, such as a model no run has reached yet, is then
built from its own code by its owner's login instead of copied, and the tables
it reads are copied or built by the same rule. A login looks up only its own
project's tables, which an owner sees on Postgres; on Trino the access rules
must let it see them, as the rules below do. A table check Job that fails (an
unreachable warehouse, a lookup the login may not make) rejects the release
`production_tables_not_checked`, naming the project and the Job's message.

core's login never reads finance's production tables, so each login keeps the
reads its own project's nodes need. The tables meet in the candidate schema,
which every project's logins share: map the roles of every project whose
tables a release check asks about, builds or copies, or its Jobs are refused
`unknown_secret_role`. A candidate schema is dropped when the check ends.
Every table in it is empty. A seed the release changed is built there with
its production types and no row, and the seed's own check, which runs with
the login of the seed's project, confirms its table holds no row and checks
each value of the CSV against its column's type. So no project's login reads a
seed's rows in a candidate schema, whichever seeds it may read in production.

A fix's code is code no person has reviewed yet. `warehouse_verify` keeps it
from changing production: give that login reads alone outside the candidate
schemas.
Give `warehouse` and `warehouse_verify` Secrets with the same keys, so one dbt
profile serves both.

## The worker checks the logins

The worker proves these logins before it takes work: its warehouse start-up
check signs in with every `warehouse` and `warehouse_verify` login
`worker.secretRoles` maps, each once, with the validation image's
`warehouse_check`. On Postgres and Trino, with two or more logins, it also
proves that they share the candidate schemas: the first project's
`warehouse` login creates the worker's own candidate schema
`_candidate_worker_<tenant>_<worker id>_<hash>` and an empty table in it, every other login
creates a table there that reads it, and the first login drops the schema.
That needs exactly the grants this guide gives. A login that cannot sign in
names its project and role on the worker page, and so does one that cannot
read the first login's table there, naming this guide's grant; until every
check passes, the worker takes no work and every Run fails
`worker_not_ready`. Mend the login or the grant, then press `Run checks
again` on the worker page, or wait: the worker runs a failed check again
every minute. On DuckDB only the reach is checked.

## `worker.secretRoles`

The map is keyed by the name each project releases under. Each Secret lives in
the namespace the worker runs its Jobs in.

```yaml
worker:
  secretRoles:
    sales:
      warehouse: {secret: warehouse-sales}
      warehouse_verify: {secret: warehouse-sales-verify}
    crm:
      warehouse: {secret: warehouse-crm}
      warehouse_verify: {secret: warehouse-crm-verify}
    crm-py:
      warehouse: {secret: warehouse-crm-py}
      warehouse_verify: {secret: warehouse-crm-py-verify}
      csv_source:
        secret: csv-source-keys
        keys: {AWS_ACCESS_KEY_ID: access-key-id, AWS_SECRET_ACCESS_KEY: secret-access-key}
        values: {S3_ENDPOINT_URL: "https://s3.eu-central-1.amazonaws.com", AWS_DEFAULT_REGION: eu-central-1}
      api_secret: [continuo-api-fx]
```

- `secret` alone gives the container every key of the Secret (`envFrom`).
- `keys` gives only the keys it names, each under the environment name on its
  left (`secretKeyRef`).
- `values` are plain environment values that come with the role.
- An environment name goes under `keys` or `values`, not both; the render
  fails otherwise.
- `csv_source` must name its `keys`, so a python-csv node never gets the whole
  Secret.
- A Secret named for `warehouse`, `warehouse_verify` or `csv_source` may not
  start with `continuo-api-`, which is kept for `api_secret`.

The worker reads the map at startup and stops on a value it cannot apply,
naming `WORKER_SECRET_ROLES`. A role Secret that does not exist keeps the Job's
pod from starting, and the attempt fails `start` `missing_config`.

## Postgres

As a superuser, in the warehouse database. The example gives two projects their
logins: `sales`, which reads `crm`, and `crm`. The group `continuo_candidate`
holds every login, so all of them share the candidate schemas.

```sql
CREATE ROLE continuo_wh_sales LOGIN PASSWORD '...';
CREATE ROLE continuo_wh_sales_verify LOGIN PASSWORD '...';
CREATE ROLE continuo_wh_crm LOGIN PASSWORD '...';
CREATE ROLE continuo_wh_crm_verify LOGIN PASSWORD '...';

-- The group that shares every candidate schema: each project's login and
-- verify login.
CREATE ROLE continuo_candidate NOLOGIN;
GRANT continuo_candidate TO continuo_wh_sales, continuo_wh_sales_verify,
  continuo_wh_crm, continuo_wh_crm_verify;

-- CREATE on the database lets a project's release check create its
-- candidate schema, with the project's own login. The verify login may only
-- connect and read: the validation image (v0.18.1 and later) finds the
-- candidate schema there without creating it.
GRANT CONNECT, CREATE ON DATABASE warehouse TO continuo_wh_sales, continuo_wh_crm;
GRANT CONNECT ON DATABASE warehouse TO continuo_wh_sales_verify, continuo_wh_crm_verify;

-- The schemas each project writes. A Python node whose mode is replace builds
-- its table new on every run, so its login must own the table and be allowed to
-- create tables in its schema.
CREATE SCHEMA IF NOT EXISTS sales AUTHORIZATION continuo_wh_sales;
CREATE SCHEMA IF NOT EXISTS crm AUTHORIZATION continuo_wh_crm;

-- Each verify login reads its own project's tables, now and later.
GRANT USAGE ON SCHEMA sales TO continuo_wh_sales_verify;
GRANT SELECT ON ALL TABLES IN SCHEMA sales TO continuo_wh_sales_verify;
ALTER DEFAULT PRIVILEGES FOR ROLE continuo_wh_sales IN SCHEMA sales
  GRANT SELECT ON TABLES TO continuo_wh_sales_verify;
GRANT USAGE ON SCHEMA crm TO continuo_wh_crm_verify;
GRANT SELECT ON ALL TABLES IN SCHEMA crm TO continuo_wh_crm_verify;
ALTER DEFAULT PRIVILEGES FOR ROLE continuo_wh_crm IN SCHEMA crm
  GRANT SELECT ON TABLES TO continuo_wh_crm_verify;

-- sales reads crm, and so does its verify login: every table crm's login
-- owns there, now and later.
GRANT USAGE ON SCHEMA crm TO continuo_wh_sales, continuo_wh_sales_verify;
GRANT SELECT ON ALL TABLES IN SCHEMA crm TO continuo_wh_sales, continuo_wh_sales_verify;
ALTER DEFAULT PRIVILEGES FOR ROLE continuo_wh_crm IN SCHEMA crm
  GRANT SELECT ON TABLES TO continuo_wh_sales, continuo_wh_sales_verify;
```

A table belongs to the login that created it, so one project cannot replace or
drop another's table. Tables a shared login created before move to their
project's login with `ALTER TABLE ... OWNER TO`, one by one.

Every login reaches a candidate schema through an event trigger: when a
project's login creates a schema named `_candidate_…`, the trigger gives the
group `continuo_candidate` the right to create tables in it, and to read every
table any member of the group creates there. A login that joins the group
later reaches the candidate schemas created after it joined.

```sql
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
CREATE EVENT TRIGGER continuo_grant_candidate_schema ON ddl_command_end
  WHEN TAG IN ('CREATE SCHEMA')
  EXECUTE FUNCTION public.continuo_grant_candidate_schema();
```

Only a superuser can create an event trigger, and the function's owner must be
one, since it sets default privileges for every member of the group.
continuo's end-to-end suite runs this trigger (`tests/e2e/warehouse-logins.sh`):
its release checks copy and build each table with its owner's login, and a
fix's release check compiles and validates with the verify login.

Each Secret holds the keys the Postgres engine reads: `POSTGRES_HOST`,
`POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER` and `POSTGRES_PASSWORD`.

## Trino

Trino has no event triggers. Use file-based access control: rules that match
the schema name, so a verify login reads the schemas its project reads and
writes only in schemas named `_candidate_…`. The first table rule shares every
candidate schema with every login: Trino takes the first rule that matches.

```json
{
  "catalogs": [
    {"user": "continuo_wh_(sales|crm)(_verify)?", "catalog": "lake", "allow": "all"}
  ],
  "schemas": [
    {"user": "continuo_wh_sales", "schema": "sales|_candidate_.*", "owner": true},
    {"user": "continuo_wh_sales_verify", "schema": "sales|crm|_candidate_.*", "owner": false},
    {"user": "continuo_wh_crm", "schema": "crm|_candidate_.*", "owner": true},
    {"user": "continuo_wh_crm_verify", "schema": "crm|_candidate_.*", "owner": false}
  ],
  "tables": [
    {"user": "continuo_wh_.*", "schema": "_candidate_.*", "privileges": ["SELECT", "INSERT", "DELETE", "OWNERSHIP"]},
    {"user": "continuo_wh_sales", "schema": "sales", "privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]},
    {"user": "continuo_wh_sales", "schema": "crm", "privileges": ["SELECT"]},
    {"user": "continuo_wh_sales_verify", "schema": "sales|crm", "privileges": ["SELECT"]},
    {"user": "continuo_wh_crm", "schema": "crm", "privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]},
    {"user": "continuo_wh_crm_verify", "schema": "crm", "privileges": ["SELECT"]}
  ]
}
```

Every login reaches every project's candidate schemas, whose tables are always
empty; in production each reads only what its project reads. Each project's
`warehouse` login owns its own schema, so it sees its own tables in the
catalog, which the table check needs, since it asks with that login which of
them production holds. Each Secret
holds the keys the Trino engine reads (`TRINO_HOST`, `TRINO_CATALOG` and the
rest of `TRINO_*`).

## DuckDB

A DuckLake has no logins of its own: a DuckDB connection that can write the
lake's catalog (a Postgres database) and its data path can write every schema.
So no login keeps a fix's code to the candidate schemas, and sharing the
candidate schemas needs no grant. Choose one:

- Map `warehouse_verify` to the same Secret as `warehouse`. A fix's release
  check then runs, and the fix's code can write production tables.
- Leave `warehouse_verify` unmapped. A fix's release check then fails, naming
  the role, and no fix is verified on this install.

Each Secret holds the keys the DuckDB engine reads (`DUCKDB_CATALOG_HOST`,
`DUCKDB_CATALOG_DB`, `DUCKDB_CATALOG_USER`, `DUCKDB_DATA_PATH` and the optional
`DUCKDB_CATALOG_PORT`, `DUCKDB_CATALOG_PASSWORD` and `DUCKDB_S3_*`).

## The bundled quickstart

With the bundled Postgres, `validation.createWarehouseSecret` builds the Secret
`<release>-warehouse-validation` for the login `continuo_warehouse`, which owns
the warehouse database. No Job reads it until a project maps it. To run a
project with that one login, map its `warehouse` role to it; to verify fixes
too, map `warehouse_verify` to it as well, knowing that the fix's code then
reaches production.

## Upgrading from one shared login

A chart before secret roles gave every Job the Secret `validation.warehouseSecret`
named, a python-csv node the keys of the Secret `execution.jobS3Secret` named,
and a python-api node the `continuo-api-*` Secret its contract names. Map each
of them before the upgrade, or the worker refuses those Jobs:

1. **The warehouse login.** Map each project's `warehouse` role, and its
   `warehouse_verify` role, to the Secret `validation.warehouseSecret` named.
   With `validation.createWarehouseSecret: true` the chart now always names its
   Secret `<release>-warehouse-validation`, and an upgrade removes a Secret it
   made under another name: map the roles to `<release>-warehouse-validation`.
   Then remove `validation.warehouseSecret` from your values.
2. **The CSV store.** Map each project with a `python-csv` node to the Job S3
   Secret as its `csv_source`. That is the Secret `execution.jobS3Secret.name`
   named, with its two keys (`accessKeyIdKey` and `secretAccessKeyKey`,
   by default `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`). With no name,
   it is the chart's own S3 Secret: `s3.existingSecret`, or the bundled
   MinIO's. Give the store's endpoint and region as values, which the recipe
   no longer carries. Then remove `execution.jobS3Secret` from your values.

   ```yaml
   worker:
     secretRoles:
       crm-py:
         csv_source:
           secret: continuo-s3                 # the Job S3 Secret
           keys: {AWS_ACCESS_KEY_ID: access-key-id, AWS_SECRET_ACCESS_KEY: secret-access-key}
           values: {S3_ENDPOINT_URL: "https://s3.eu-central-1.amazonaws.com", AWS_DEFAULT_REGION: eu-central-1}
   ```

3. **API Secrets.** List each `continuo-api-*` Secret your `python-api` nodes
   name (their `secretRef`) under their project's `api_secret`.

Then give each project its own logins as above, move each project's tables to
its login, and change its mapping. Finish or reject every release check in
flight before the upgrade.
