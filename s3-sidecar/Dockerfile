FROM python:3.15-slim
# Minimal S3 I/O sidecar for compile and per-node dbt Jobs. NO dbt — keeps S3 access out
# of every dbt image. boto3 only. compile_uploader.py uploads the compiled manifest (and,
# optionally, partial-parse msgpack artifacts and compile-extras.json) to S3 (compile leg).
# compile_extras.py writes compile-extras.json with the Python that runs dbt. parse_cache_fetcher.py
# downloads a partial-parse msgpack cache into a per-node Job's dbt target dir (node leg).
# overlay_fetcher.py lays a fix's proposed source files over the compile Job's
# project (compile leg of a fix's release check). parse_rehearsal_check.py checks the
# parse cache the compile Job exported and the rehearsal's log before the upload.
RUN pip install --no-cache-dir "boto3>=1.34.0"
COPY s3_common.py /s3_common.py
COPY compile_uploader.py /compile_uploader.py
COPY compile_extras.py /compile_extras.py
COPY parse_cache_fetcher.py /parse_cache_fetcher.py
COPY overlay_fetcher.py /overlay_fetcher.py
COPY candidate_fetcher.py /candidate_fetcher.py
COPY parse_rehearsal_check.py /parse_rehearsal_check.py

RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin nonroot

# Reads code from the image, writes only to stdout — run unprivileged.
USER 65532:65532

ENTRYPOINT []
CMD ["python", "/compile_uploader.py"]
