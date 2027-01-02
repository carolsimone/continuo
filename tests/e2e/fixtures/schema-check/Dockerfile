# The image of one release of a project of the schema check test
# (tests/e2e/schema_check_test.go) or the fix contract test
# (tests/e2e/fix_contract_test.go), one target per kind of project. BASE is the
# image tests/empty-table-identity/Dockerfile builds for the stack's warehouse
# engine: the engine's runtime, and a dbt of the team's own in /opt/team. The
# build context holds the files of the release, and PROJECT names the folder of
# the project's files there.
ARG BASE
FROM ${BASE} AS dbt
ARG PROJECT
ENV PATH=/opt/team/bin:/usr/local/bin:/usr/bin:/bin
WORKDIR /project
COPY ${PROJECT}/ ./
USER 65532:65532

FROM ${BASE} AS python
ARG PROJECT
WORKDIR /app
COPY ${PROJECT}/ ./
USER 65532:65532
