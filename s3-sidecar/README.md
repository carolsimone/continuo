# s3-sidecar
One sentence per line, so git merges edits to different sentences.

`s3-sidecar` is continuo's own image for the steps of a Job's pod that are not dbt: it holds four Python scripts, no dbt, and no third-party package.
Despite its name it reaches no object store: the worker stages each file a step reads into the pod and stages out each file it writes, so no step holds storage keys.
execution-controller names the image in the recipes it writes (`S3_SIDECAR_IMAGE`, see `execution-controller/adapters/recipes/pod.go`), and the worker runs it.

## Scripts

Each script is copied to the image's root and runs as one plain command of a container.

| Script | Where it runs | What it does |
|---|---|---|
| `compiled_code.py` | the compile Job's `outputs` container | Reads the manifest dbt wrote (`COMPILE_MANIFEST_PATH`) and writes every node's compiled code into one tar archive (`COMPILED_CODE_ARCHIVE`), the same bytes for the same manifest. It is the image's default command. |
| `compile_extras.py` | copied into `/shared` by the compile Job's `extras-script` container, then run by the team image's own Python | Writes `compile-extras.json`: each seed's file hash, header and column types, the project's flags and the installed dbt versions. With `--seed-checks-out` it also writes the seed checks archive, one member `<seed unique_id>.json` per seed (its CSV text, delimiter and declared column types), the same archive for the same project, which a release check's seed check reads; it writes each member as it reads the seed. It first keeps room for a file of every seed that holds only its CSV header, so the archive stays under 1 GiB; a seed whose file would pass 64 MiB, or leave too little room for the later seeds' header files, gets a file with only its CSV header and a `values_left_out` reason, and a logged warning, so its check confirms only that its table is empty. A project whose header files alone would pass 1 GiB fails the script. It needs PyYAML, which dbt brings. |
| `overlay_unpacker.py` | the `overlay` init container of a fix's compile and seed-build Jobs | Extracts a fix's overlay archive (`OVERLAY_ARCHIVE`) into `OVERLAY_DEST`, refusing unsafe member names, and writes the paths the fix removes to `OVERLAY_DELETE_LIST`. |
| `parse_rehearsal_check.py` | the compile Job's `parse-<context>-check` init containers | Reads the parse rehearsal's dbt log and fails the pod (exit 42, 43 or 45) when the exported parse cache could not be used. `dbt/tests/test_parse_rehearsal.py` pins its markers against a real dbt. |

Each script documents its settings and exit codes in its own docstring.

## Image

`Dockerfile` builds the image on `python:3.13-slim`, the Python `pyproject.toml` names, and runs it as user 65532.
`deploy.yml`'s build-publish matrix publishes it as `continuo-s3-sidecar`, and `dbt/Dockerfile.upload` copies the scripts into the `dbt-compile-and-load` test image, where the dbt tests run them against a real dbt.

## Tests

`make test-s3-sidecar` runs `tests/` in the uv image of the same Python, with PyYAML and pytest.
`make test-dbt` runs the dbt tests that call the scripts baked into `dbt-compile-and-load`.
