import pytest


@pytest.fixture
def m(load):
    return load("module", "m06_sql_window")


@pytest.fixture
def emp(spark):
    return spark.createDataFrame(
        [("An", "Eng", 3000), ("Bình", "Eng", 2500), ("Cường", "Eng", 3000), ("Dung", "Eng", 2000),
         ("Hà", "HR", 1500), ("Khoa", "Sales", 1800), ("Lan", "Sales", 2200)],
        "name string, dept string, salary int",
    )


@pytest.fixture
def sales(spark):
    return spark.createDataFrame(
        [("A", 1, 10), ("A", 2, 30), ("A", 3, 20), ("B", 1, 5), ("B", 3, 15), ("B", 2, 5)],
        "store string, day int, amount int",
    )


def test_sql_dept_totals(spark, emp, m):
    out = m.sql_dept_totals(spark, emp, 2000)
    assert out.columns == ["dept", "total_salary"]
    assert [tuple(r) for r in out.collect()] == [("Eng", 10500), ("Sales", 4000)]


def test_rank_in_dept(emp, m):
    out = m.rank_in_dept(emp)
    got = {r["name"]: r["rank"] for r in out.collect()}
    assert got == {"An": 1, "Cường": 1, "Bình": 2, "Dung": 3, "Hà": 1, "Lan": 1, "Khoa": 2}


def test_running_total(sales, m):
    out = m.running_total(sales)
    got = {(r["store"], r["day"]): r["running_total"] for r in out.collect()}
    assert got == {("A", 1): 10, ("A", 2): 40, ("A", 3): 60, ("B", 1): 5, ("B", 2): 10, ("B", 3): 25}


def test_day_over_day(sales, m):
    out = m.day_over_day(sales)
    got = {(r["store"], r["day"]): r["change"] for r in out.collect()}
    assert got == {("A", 1): None, ("A", 2): 20, ("A", 3): -10, ("B", 1): None, ("B", 2): 0, ("B", 3): 10}
