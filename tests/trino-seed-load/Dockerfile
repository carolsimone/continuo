# The image tests/trino-seed-load runs in: uv with Python 3.12, and continuo-dbt,
# continuo's own program, copied from the image a dbt Job's setup step copies it
# from (execution-controller/Dockerfile.continuo-dbt, built as
# continuo-dbt:latest before this one).
FROM continuo-dbt:latest AS program

FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim
COPY --from=program /continuo-dbt /usr/local/bin/continuo-dbt
