import time


def run(ctx):
    payments = ctx.read("payments")
    # How long this run stays in progress, which the test sets.
    time.sleep(ctx.read("pause").column("seconds")[0].as_py())
    return payments
