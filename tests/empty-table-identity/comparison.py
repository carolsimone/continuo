"""Compares the tables a production run created with the empty tables a
release check built: each column's name, its type with its size, and whether it
is required (NOT NULL). The order of the columns is not compared."""
from collections.abc import Mapping, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    name: str
    # The type as the warehouse prints it, with its size: varchar(10).
    type: str
    required: bool = False

    def __str__(self) -> str:
        return f"{self.type} required" if self.required else self.type


# The columns of each table, by the table's name.
Tables = Mapping[str, Sequence[Column]]


def differences(production: Tables, check: Tables) -> list[str]:
    """One line per difference, by table, then in the order of production's columns."""
    found: list[str] = []
    for table in sorted(production.keys() | check.keys()):
        if table not in check:
            found.append(f"{table}: production has the table, the check has none")
        elif table not in production:
            found.append(f"{table}: the check has the table, production has none")
        else:
            found += _column_differences(table, production[table], check[table])
    return found


def _column_differences(table: str, production: Sequence[Column], check: Sequence[Column]) -> list[str]:
    checked = {column.name: column for column in check}
    expected = {column.name for column in production}
    found = []
    for column in production:
        if column.name not in checked:
            found.append(f"{table}.{column.name}: production {column}, check has no such column")
        elif checked[column.name] != column:
            found.append(f"{table}.{column.name}: production {column}, check {checked[column.name]}")
    return found + [f"{table}.{column.name}: production has no such column, check {column}"
                    for column in check if column.name not in expected]


def judge(found: Sequence[str], known: Sequence[str]) -> list[str]:
    """Why the differences found are not exactly the known ones; empty when they are."""
    return ([f"new difference: {line}" for line in found if line not in known]
            + [f"known difference that is gone, remove it from the list: {line}" for line in known if line not in found])
