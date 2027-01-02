"""Calculates with pyarrow, so every column of the result has a type, also when
the query gives no row."""
import pyarrow as pa
import pyarrow.compute as pc


def run(ctx):
    orders = ctx.read("orders")
    return pa.table({
        "id": orders["id"],
        "bigger_number": orders["bigger_number"],
        "multiplied": pc.multiply(orders["bigger_number"], orders["more_decimals"]),
    })
