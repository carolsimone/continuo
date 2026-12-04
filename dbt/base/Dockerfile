FROM python:3.12-slim

# Pin dbt to the classic postgres-supporting line. An unpinned `pip install
# dbt-postgres` now resolves to dbt Fusion, which dropped the postgres adapter,
# breaking every dbt compile/run. These are the exact versions the e2e suite is
# validated against. This image is the base the e2e project images
# (dbt/projects) build on; a team builds its own image on any base, and
# continuo asks nothing of it but a user named by number.
# Validation nodes run in a separate minimal image (continuo-python-runtime-<engine>), not here.
# dbt-adapters and dbt-common are pinned too: they hold dbt's built-in macros, which
# a node's fingerprint leaves out, so an unpinned upgrade of either would change
# what runs with no change to any node's hash.
RUN pip install --no-cache-dir "dbt-core==1.12.0b1" "dbt-postgres==1.10.0" "dbt-adapters==1.24.5" "dbt-common==1.39.0"

WORKDIR /project

# Shared dbt macros inherited by every project image (e.g. generate_schema_name,
# which routes a release check's validation to the candidate schema via DBT_TARGET_SCHEMA).
COPY macros/ /project/macros/

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

# In a Job pod the root filesystem is read-only and dbt writes its target and
# logs into the scratch folders the pod gives it (DBT_TARGET_PATH,
# DBT_LOG_PATH). Run anywhere else (docker run), dbt creates target/ and logs/
# under /project, so the image owns the project directory and runs
# unprivileged. A project image built FROM here copies its own project files in
# with a plain COPY, which leaves those files root-owned: dbt only reads them,
# so nothing here requires a derived image to change how it copies.
# The user is named by number, so Kubernetes can check that it is not root.
RUN useradd --uid 1000 --user-group --create-home dbt && chown -R 1000:1000 /project
USER 1000:1000

ENTRYPOINT ["/entrypoint.sh"]
