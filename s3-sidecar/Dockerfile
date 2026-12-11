FROM python:3.13-slim
# continuo's own steps of the release check legs' and dbt Jobs' pods. NO dbt. The steps of the
# legs read and write only local files, which the worker stages in and out: compiled_code.py
# writes each node's compiled code into one archive (the compile Job's outputs step),
# compile_extras.py writes compile-extras.json with the Python that runs dbt,
# overlay_unpacker.py lays a fix's proposed source files over the project (compile and
# seed-build legs of a fix's release check), and parse_rehearsal_check.py checks the parse
# cache the compile Job exported and the rehearsal's log. parse_cache_fetcher.py downloads a
# partial-parse msgpack cache with boto3 into the target dir of a dbt task's Job on
# execution-controller's own Job path, which no attempt of new work takes: the worker
# stages a dbt task's parse cache instead.
RUN pip install --no-cache-dir "boto3>=1.34.0"
COPY s3_common.py /s3_common.py
COPY compiled_code.py /compiled_code.py
COPY compile_extras.py /compile_extras.py
COPY parse_cache_fetcher.py /parse_cache_fetcher.py
COPY overlay_unpacker.py /overlay_unpacker.py
COPY parse_rehearsal_check.py /parse_rehearsal_check.py

RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin nonroot

# Reads code from the image, writes only to stdout — run unprivileged.
USER 65532:65532

ENTRYPOINT []
CMD ["python", "/compiled_code.py"]
