"""Calculates with a plain Python list. The sum of an empty list is the integer 0,
so a run with no rows says another type than a run with rows."""
import pyarrow as pa


def run(ctx):
    numbers = ctx.read("orders")["bigger_number"].to_pylist()
    return pa.table({"total": [sum(numbers)]})
