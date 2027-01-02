# The image tests/empty-table-identity runs in, for the warehouse engine ENGINE
# names. It starts from the runtime image a release check runs on that engine,
# at the version every other pin names (scripts/check-validation-image-pin.sh),
# and adds what a team's image and a dbt Job hold: the team's dbt, in an
# environment of its own (/opt/team), and continuo-dbt, copied from the image a
# dbt Job's setup step copies it from (execution-controller/Dockerfile.continuo-dbt,
# built as continuo-dbt:latest before this one). The projects of the e2e tests of
# every warehouse engine ("Another warehouse engine" in tests/e2e/README.md) build
# on this image too, since it is what a team's image holds on each engine.
ARG ENGINE=postgres
FROM continuo-dbt:latest AS program

FROM ghcr.io/astral-sh/uv:python3.14-trixie-slim AS team
ARG ENGINE
# pip compiles the Python files it installs and uv does not unless told to. Without
# the compiled files every dbt start in a pod compiles dbt again, since a pod's
# root filesystem is read-only.
ENV UV_PROJECT_ENVIRONMENT=/opt/team UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-cache --group "${ENGINE}"

FROM ghcr.io/carolsimone/continuo-python-runtime-${ENGINE}:v0.28.0
ARG ENGINE
COPY --from=team /opt/team /opt/team
COPY --from=program /continuo-dbt /usr/local/bin/continuo-dbt
ENV ENGINE=${ENGINE} HOME=/tmp
WORKDIR /tests
USER 65532:65532
ENTRYPOINT []
CMD ["/opt/team/bin/pytest", "-v", "-p", "no:cacheprovider"]
