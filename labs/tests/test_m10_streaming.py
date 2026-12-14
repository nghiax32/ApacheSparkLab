import json

import pytest


@pytest.fixture
def m(load):
    return load("module", "m10_streaming")


@pytest.fixture
def events_dir(tmp_path):
    d = tmp_path / "events"
    d.mkdir()
    batches = [
        [("s1", 20.0, "08:01:00"), ("s1", 30.0, "08:04:00"), ("s2", 41.0, "08:02:00")],
        [("s1", 25.0, "08:12:00"), ("s2", 39.5, "08:15:00"), ("s1", 50.0, "08:09:59")],
    ]
    for i, batch in enumerate(batches):
        with open(d / f"batch_{i}.json", "w", encoding="utf-8") as f:
            for sid, temp, t in batch:
                f.write(json.dumps({"sensor_id": sid, "temperature": temp, "event_time": f"2026-12-10T{t}"}) + "\n")
    return str(d)


def test_event_schema(m):
    schema = m.event_schema()
    assert [(f.name, f.dataType.simpleString()) for f in schema.fields] == [
        ("sensor_id", "string"), ("temperature", "double"), ("event_time", "timestamp")]


def test_alerts(spark, events_dir, m):
    out = m.alerts(spark, events_dir, 40.0, query_name="test_alerts")
    assert sorted((r["sensor_id"], r["temperature"]) for r in out.collect()) == [("s1", 50.0), ("s2", 41.0)]


def test_windowed_avg(spark, events_dir, m):
    out = m.windowed_avg(spark, events_dir, query_name="test_windows")
    assert out.columns == ["window_start", "sensor_id", "avg_temp", "n"]
    got = sorted((r["window_start"].strftime("%H:%M"), r["sensor_id"], r["avg_temp"], r["n"]) for r in out.collect())
    assert got == [
        ("08:00", "s1", 33.33, 3),
        ("08:00", "s2", 41.0, 1),
        ("08:10", "s1", 25.0, 1),
        ("08:10", "s2", 39.5, 1),
    ]
