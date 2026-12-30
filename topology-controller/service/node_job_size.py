"""The memory and the CPU a node's contract asks for its Jobs, as the topology carries them.

A node's contract declares them as `memory` and `cpu`: a Python node's in its ODCS file, a
dbt node's from its `meta.memory` and `meta.cpu`. The contracts library reads both, with the
reader its contract check uses, so a contract that passed the check always converts.
"""
from continuo_contracts.job_size import cpu_millicores, memory_bytes


def asked_job_size(memory: object, cpu: object) -> tuple[int | None, int | None]:
    """The memory in bytes and the CPU in thousandths of a core, each None when the contract
    asks for none. A value the contract check refuses raises the library's JobSizeError."""
    return (
        None if memory is None else memory_bytes(memory),
        None if cpu is None else cpu_millicores(cpu),
    )
