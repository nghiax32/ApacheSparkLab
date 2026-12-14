import pytest


@pytest.fixture
def m(load):
    return load("module", "m03_rdd")


def test_squares_of_evens(sc, m):
    assert m.squares_of_evens(sc, [5, 1, 2, 3, 4, 6]) == [4, 16, 36]
    assert m.squares_of_evens(sc, [1, 3]) == []


def test_word_count_rdd(sc, m):
    lines = ["Spark, Spark!", "spark là engine.", "Engine phân tán"]
    assert m.word_count_rdd(sc, lines) == {"spark": 3, "là": 1, "engine": 2, "phân": 1, "tán": 1}


def test_char_stats(sc, m):
    assert m.char_stats(sc, ["ab", "spark", "rdd", "lazy"]) == (14, "spark")
    # hai từ cùng độ dài: chọn theo alphabet
    assert m.char_stats(sc, ["bbb", "aaa", "c"]) == (7, "aaa")
