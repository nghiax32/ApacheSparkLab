import datetime
import os

import pytest


@pytest.fixture
def m(load):
    return load("module", "m08_io")


def test_read_csv_with_schema(spark, tmp_path, m):
    p = tmp_path / "products.csv"
    p.write_text("id,name,price,created_at\n1,Bút,1.5,2026-01-02\n2,Vở,3,2026-02-03\n", encoding="utf-8")
    df = m.read_csv_with_schema(spark, str(p))
    assert df.dtypes == [("id", "int"), ("name", "string"), ("price", "double"), ("created_at", "date")]
    rows = [tuple(r) for r in df.orderBy("id").collect()]
    assert rows == [(1, "Bút", 1.5, datetime.date(2026, 1, 2)), (2, "Vở", 3.0, datetime.date(2026, 2, 3))]


def test_read_json_with_corrupt(spark, tmp_path, m):
    p = tmp_path / "people.json"
    p.write_text('{"id": 1, "name": "An"}\n{"id": 2, "name": "Bình"\n{"id": 3, "name": "Chi"}\n', encoding="utf-8")
    good, bad = m.read_json_with_corrupt(spark, str(p))
    assert bad == 1
    assert good.columns == ["id", "name"]
    assert sorted(tuple(r) for r in good.collect()) == [(1, "An"), (3, "Chi")]


def test_write_and_count_partitioned(spark, tmp_path, m):
    df = spark.createDataFrame([(1, 2024), (2, 2024), (3, 2025), (4, 2026)], "id int, year int")
    out = str(tmp_path / "out")
    m.write_partitioned(df, out)
    m.write_partitioned(df, out)  # chạy lần 2 phải ghi đè, không lỗi, không nhân đôi
    assert sorted(d for d in os.listdir(out) if d.startswith("year=")) == ["year=2024", "year=2025", "year=2026"]
    assert m.count_year(spark, out, 2024) == 2
    assert m.count_year(spark, out, 2026) == 1
