import json

import pytest


@pytest.fixture
def p(load):
    return load("project", "p3_streaming")


@pytest.fixture
def input_dir(tmp_path):
    d = tmp_path / "in"
    d.mkdir()
    batches = [
        [("s1", 20.0, "08:01:00"), ("s1", 30.0, "08:04:00"), ("s2", 999.0, "08:02:00"), ("s2", 36.0, "08:03:00")],
        [("s1", 25.0, "08:12:00"), (None, 30.0, "08:13:00"), ("s2", 40.0, "08:15:00"), ("s1", -999.0, "08:16:00")],
    ]
    for i, batch in enumerate(batches):
        with open(d / f"batch_{i}.json", "w", encoding="utf-8") as f:
            for sid, temp, t in batch:
                f.write(json.dumps({"sensor_id": sid, "temperature": temp, "event_time": f"2026-12-10T{t}"}) + "\n")
    return str(d)


def test_read_events_is_streaming(spark, input_dir, p):
    df = p.read_events(spark, input_dir)
    assert df.isStreaming
    assert [f.name for f in df.schema.fields] == ["sensor_id", "temperature", "event_time"]


def test_run_once(spark, input_dir, p):
    stats, alerts = p.run_once(spark, input_dir, threshold=33.0, prefix="test_p3")
    assert stats.columns == ["window_start", "window_end", "sensor_id", "avg_temp", "max_temp", "n"]
    got = sorted((r["window_start"].strftime("%H:%M"), r["window_end"].strftime("%H:%M"), r["sensor_id"],
                  r["avg_temp"], r["max_temp"], r["n"]) for r in stats.collect())
    assert got == [
        ("08:00", "08:10", "s1", 25.0, 30.0, 2),
        ("08:00", "08:10", "s2", 36.0, 36.0, 1),
        ("08:10", "08:20", "s1", 25.0, 25.0, 1),
        ("08:10", "08:20", "s2", 40.0, 40.0, 1),
    ]
    assert alerts.columns == ["event_time", "sensor_id", "temperature", "level"]
    assert sorted((r["sensor_id"], r["temperature"], r["level"]) for r in alerts.collect()) == [
        ("s2", 36.0, "warning"), ("s2", 40.0, "critical")]
