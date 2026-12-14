import pytest

SCHEMA = "name string, dept string, salary int, bonus int, age int"
ROWS = [
    ("An", "Eng", 3200, 500, 30),
    ("Bình", "Eng", 2500, None, 25),
    ("Chi", "Sales", 1500, 200, 28),
    ("Dũng", "Sales", 1200, None, 35),
    ("Hà", "HR", 1800, 100, 41),
]


@pytest.fixture
def m(load):
    return load("module", "m05_dataframe")


@pytest.fixture
def emp(spark):
    return spark.createDataFrame(ROWS, SCHEMA)


def test_high_earners(emp, m):
    out = m.high_earners(emp, 1700)
    assert out.columns == ["name", "salary"]
    assert [tuple(r) for r in out.collect()] == [("An", 3200), ("Bình", 2500), ("Hà", 1800)]


def test_add_total_comp(emp, m):
    out = m.add_total_comp(emp)
    assert out.columns == ["name", "dept", "salary", "bonus", "age", "total_comp", "level"]
    got = {r["name"]: (r["total_comp"], r["level"]) for r in out.collect()}
    assert got == {
        "An": (3700, "senior"),
        "Bình": (2500, "mid"),
        "Chi": (1700, "mid"),
        "Dũng": (1200, "junior"),
        "Hà": (1900, "mid"),
    }


def test_dept_summary(emp, m):
    out = m.dept_summary(emp)
    assert out.columns == ["dept", "n", "avg_salary", "max_salary"]
    assert [tuple(r) for r in out.collect()] == [
        ("Eng", 2, 2850.0, 3200),
        ("HR", 1, 1800.0, 1800),
        ("Sales", 2, 1350.0, 1500),
    ]


def test_clean_names(spark, m):
    df = spark.createDataFrame(
        [("  nguyễn an ", "Eng", 1, None, 1), ("Nguyễn An", "Eng", 1, None, 1),
         (None, "HR", 1, None, 1), ("   ", "HR", 1, None, 1), ("trần chi", "HR", 1, None, 1)],
        SCHEMA,
    )
    out = m.clean_names(df)
    assert out.columns == ["name", "dept", "salary", "bonus", "age"]
    assert sorted(r["name"] for r in out.collect()) == ["Nguyễn An", "Trần Chi"]
