# The image of one release of a project of the e2e tests of every warehouse engine
# ("Another warehouse engine" in tests/e2e/README.md), one target per kind of
# project. BASE is the image tests/empty-table-identity/Dockerfile builds for the
# stack's warehouse engine: the engine's runtime, and a dbt of the team's own in
# /opt/team. The build context holds the files of the release, and PROJECT names
# the folder of the project's files there.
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
