import pytest


@pytest.fixture
def m(load):
    return load("module", "m04_shuffle")


def test_stages_needed(m):
    assert m.stages_needed(["map", "filter"]) == 1
    assert m.stages_needed(["map", "filter", "reduceByKey", "map"]) == 2
    assert m.stages_needed(["flatMap", "map", "reduceByKey", "join", "filter", "sortByKey"]) == 4


def test_avg_by_key(sc, m):
    pairs = [("a", 1), ("b", 10), ("a", 3), ("b", 20), ("c", 7)]
    assert m.avg_by_key(sc, pairs) == {"a": 2.0, "b": 15.0, "c": 7.0}


def test_top_n_per_key(sc, m):
    pairs = [("x", 5), ("x", 1), ("y", 3), ("x", 9), ("x", 7), ("y", 8)]
    assert m.top_n_per_key(sc, pairs, 2) == {"x": [9, 7], "y": [8, 3]}
    assert m.top_n_per_key(sc, pairs, 5) == {"x": [9, 7, 5, 1], "y": [8, 3]}
