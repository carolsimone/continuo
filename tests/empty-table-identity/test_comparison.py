"""The comparison itself, on tables written by hand."""
from comparison import Column, differences, judge

PRODUCTION = {
    "t_contract": [Column("id", "integer", required=True), Column("code", "varchar(10)"), Column("amount", "decimal(12,2)")],
}


def _check(*columns):
    return {"t_contract": list(columns)}


def test_identical_tables_have_no_difference():
    assert differences(PRODUCTION, _check(*PRODUCTION["t_contract"])) == []


def test_the_order_of_the_columns_is_no_difference():
    assert differences(PRODUCTION, _check(*reversed(PRODUCTION["t_contract"]))) == []


def test_a_table_the_check_lacks():
    assert differences(PRODUCTION, {}) == ["t_contract: production has the table, the check has none"]


def test_a_table_only_the_check_has():
    assert differences({}, PRODUCTION) == ["t_contract: the check has the table, production has none"]


def test_a_column_the_check_lacks():
    ident, _, amount = PRODUCTION["t_contract"]
    assert differences(PRODUCTION, _check(ident, amount)) == ["t_contract.code: production varchar(10), check has no such column"]


def test_a_column_only_the_check_has():
    extra = Column("region", "varchar")
    assert differences(PRODUCTION, _check(*PRODUCTION["t_contract"], extra)) == [
        "t_contract.region: production has no such column, check varchar"]


def test_another_type():
    ident, code, _ = PRODUCTION["t_contract"]
    assert differences(PRODUCTION, _check(ident, code, Column("amount", "double"))) == [
        "t_contract.amount: production decimal(12,2), check double"]


def test_another_size():
    ident, _, amount = PRODUCTION["t_contract"]
    assert differences(PRODUCTION, _check(ident, Column("code", "varchar(2)"), amount)) == [
        "t_contract.code: production varchar(10), check varchar(2)"]


def test_a_required_column_the_check_leaves_optional():
    _, code, amount = PRODUCTION["t_contract"]
    assert differences(PRODUCTION, _check(Column("id", "integer"), code, amount)) == [
        "t_contract.id: production integer required, check integer"]


def test_every_difference_is_listed_by_table_and_in_the_order_of_productions_columns():
    production = {"b": [Column("y", "integer"), Column("x", "integer")], "a": [Column("z", "date")]}
    check = {"b": [Column("x", "bigint"), Column("y", "bigint")], "a": []}
    assert differences(production, check) == [
        "a.z: production date, check has no such column",
        "b.y: production integer, check bigint",
        "b.x: production integer, check bigint",
    ]


KNOWN = "t_contract.code: production varchar(10), check varchar(2)"
NEW = "t_contract.amount: production decimal(12,2), check decimal(10,2)"


def test_the_known_differences_alone_pass():
    assert judge(found=[KNOWN], known=[KNOWN]) == []


def test_a_new_difference_fails_and_is_named():
    assert judge(found=[KNOWN, NEW], known=[KNOWN]) == [f"new difference: {NEW}"]


def test_a_known_difference_that_is_gone_fails_and_is_named():
    assert judge(found=[], known=[KNOWN]) == [f"known difference that is gone, remove it from the list: {KNOWN}"]


def test_a_known_difference_whose_types_changed_is_new_and_gone():
    changed = "t_contract.code: production varchar(10), check varchar(3)"
    assert judge(found=[changed], known=[KNOWN]) == [
        f"new difference: {changed}", f"known difference that is gone, remove it from the list: {KNOWN}"]
