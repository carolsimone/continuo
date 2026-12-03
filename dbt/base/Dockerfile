FROM python:3.12-slim

# Pin dbt to the classic postgres-supporting line. An unpinned `pip install
# dbt-postgres` now resolves to dbt Fusion, which dropped the postgres adapter,
# breaking every dbt compile/run. These are the exact versions the e2e suite is
# validated against. This image is the dbt project base inherited by every team
# project image; it is run only for compile, seed-build, and scheduled dbt runs.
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

# continuo-dbt runs one dbt command in a copy of the project, laying a fix's
# overlay over it or adding the full refresh macro and checking the result.
# execution-controller runs it as the one plain command of those containers,
# so an image built on an older base image, without it, fails those tasks with
# dbt_base_image_outdated. An image on another base copies this one file.
COPY --chmod=755 continuo-dbt /usr/local/bin/continuo-dbt

# dbt needs to create target/ and logs/ under /project at run time; owning the
# project directory itself lets the image run unprivileged. A project image
# built FROM here copies its own project files in with a plain COPY, which
# leaves those files root-owned — dbt reads them and writes its output beside
# them, so nothing here requires a derived image to change how it copies.
# The user is named by number, so Kubernetes can check that it is not root.
RUN useradd --uid 1000 --user-group --create-home dbt && chown -R 1000:1000 /project
USER 1000:1000

ENTRYPOINT ["/entrypoint.sh"]
