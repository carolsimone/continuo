# The image tests/duckdb-seed-load runs in: uv with Python 3.12, and continuo-dbt,
# continuo's own program, copied from the image a dbt Job's setup step copies it
# from (execution-controller/Dockerfile.continuo-dbt, built as
# continuo-dbt:latest before this one). The tests run as user 1000, which owns
# the virtual environment uv builds (UV_PROJECT_ENVIRONMENT=/venv).
FROM continuo-dbt:latest AS program

FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim
COPY --from=program /continuo-dbt /usr/local/bin/continuo-dbt
RUN useradd --uid 1000 --user-group --create-home tester && mkdir /venv && chown 1000:1000 /venv
USER 1000:1000
