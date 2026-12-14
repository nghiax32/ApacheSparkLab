import pytest


@pytest.fixture
def m(load):
    return load("module", "m01_intro")


def test_make_people_df(spark, m):
    df = m.make_people_df(spark, [("An", 25), ("Bình", 17)])
    assert df.columns == ["name", "age"]
    assert dict(df.dtypes) == {"name": "string", "age": "int"}
    assert df.count() == 2


def test_count_adults(spark, m):
    df = spark.createDataFrame([("An", 25), ("Bình", 17), ("Chi", 18), ("Dũng", 5)], "name string, age int")
    result = m.count_adults(df)
    assert isinstance(result, int)
    assert result == 2


def test_word_count(spark, m):
    lines = ["Spark là nhanh", "spark  LÀ dễ", ""]
    assert m.word_count(spark, lines) == {"spark": 2, "là": 2, "nhanh": 1, "dễ": 1}
