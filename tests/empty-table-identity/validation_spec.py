"""Prints the validation spec of the Python node whose contract the first
argument names, as topology-controller writes it for a release
(topology-controller/service/python_spec.py). It runs with the Python of the
runtime image, which holds continuo-contracts, the library that reads the
contract there too. stdout holds the spec alone."""
import json
import sys
from pathlib import Path

import yaml
from continuo_contracts.python import node_from_odcs

node = node_from_odcs(yaml.safe_load(Path(sys.argv[1]).read_text()))
is_csv = node.kind == "python-csv"
spec = {
    "reads": [] if is_csv else list(node.reads.values()),
    "output_columns": [{"name": column.name, "type": column.type, "nullable": column.nullable} for column in node.output_columns],
    "config": dict(node.config),
}
if is_csv:
    spec["csv_source"] = node.reads["csv"]
print(json.dumps(spec))
