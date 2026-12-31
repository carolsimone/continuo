FROM python:3.14-slim
# continuo's own steps of the release check legs' and dbt Jobs' pods. NO dbt. The steps of the
# legs read and write only local files, which the worker stages in and out:
# compile_extras.py writes compile-extras.json with the Python that runs dbt,
# overlay_unpacker.py lays a fix's proposed source files over the project (the compile, the
# seed builds and the empty runs of a fix's release check), and parse_rehearsal_check.py
# checks the parse cache the compile Job exported and the rehearsal's log. No script needs a
# package the image installs: all but compile_extras.py use only Python's standard library, and
# compile_extras.py runs with the team image's Python, which has PyYAML.
COPY compile_extras.py /compile_extras.py
COPY overlay_unpacker.py /overlay_unpacker.py
COPY parse_rehearsal_check.py /parse_rehearsal_check.py

RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin nonroot

# Reads code from the image, writes only to stdout — run unprivileged.
USER 65532:65532

# No default command: every container of the image names the script it runs.
ENTRYPOINT []
