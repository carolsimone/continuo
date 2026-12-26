import time


def run(ctx):
    try:
        ctx.read("missing")
    except Exception:
        time.sleep(0.02)  # Work of the script's own, between two queries.
    return ctx.read("orders")
