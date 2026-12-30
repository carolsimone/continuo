# The image of one release of the schema check test's two projects
# (tests/e2e/schema_check_test.go), one target per project. BASE is the image
# tests/empty-table-identity/Dockerfile builds for the stack's warehouse
# engine: the engine's runtime, and a dbt of the team's own in /opt/team. The
# build context holds the files of the release.
ARG BASE
FROM ${BASE} AS dbt
ENV PATH=/opt/team/bin:/usr/local/bin:/usr/bin:/bin
WORKDIR /project
COPY dbt/ ./
USER 65532:65532

FROM ${BASE} AS python
WORKDIR /app
COPY python/ ./
USER 65532:65532
