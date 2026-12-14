import datetime

import pytest

T = datetime.datetime

LINES = [
    '10.0.0.1 - - [01/Dec/2026:10:00:00 +0000] "GET / HTTP/1.1" 200 512',
    '10.0.0.1 - - [01/Dec/2026:10:10:00 +0000] "GET /products HTTP/1.1" 200 1024',
    '10.0.0.2 - - [01/Dec/2026:10:20:00 +0000] "POST /cart HTTP/1.1" 500 -',
    'dòng hỏng không đúng định dạng',
    '10.0.0.1 - - [01/Dec/2026:10:50:00 +0000] "GET /products HTTP/1.1" 304 -',
    '10.0.0.2 - - [01/Dec/2026:11:05:00 +0000] "GET /products HTTP/1.1" 404 128',
    '10.0.0.1 - - [01/Dec/2026:11:15:00 +0000] "GET /checkout HTTP/1.1" 503 64',
]


@pytest.fixture
def p(load):
    return load("project", "p2_logs")


@pytest.fixture
def logs(spark, p):
    raw = spark.createDataFrame([(line,) for line in LINES], "value string")
    return p.parse_logs(raw)


def test_parse_logs(logs):
    assert logs.columns == ["ip", "ts", "method", "path", "status", "bytes"]
    assert dict(logs.dtypes) == {"ip": "string", "ts": "timestamp", "method": "string", "path": "string",
                                 "status": "int", "bytes": "bigint"}
    rows = sorted(tuple(r) for r in logs.collect())
    assert len(rows) == 6
    assert rows[0] == ("10.0.0.1", T(2026, 12, 1, 10, 0), "GET", "/", 200, 512)
    assert ("10.0.0.2", T(2026, 12, 1, 10, 20), "POST", "/cart", 500, 0) in rows


def test_status_summary(p, logs):
    out = p.status_summary(logs)
    assert out.columns == ["status", "requests", "pct"]
    assert [tuple(r) for r in out.collect()] == [
        (200, 2, 33.33), (304, 1, 16.67), (404, 1, 16.67), (500, 1, 16.67), (503, 1, 16.67)]


def test_top_endpoints(p, logs):
    out = p.top_endpoints(logs, 2)
    assert [tuple(r) for r in out.collect()] == [("/products", 3), ("/", 1)]


def test_errors_by_hour(p, logs):
    out = p.errors_by_hour(logs)
    assert out.columns == ["hour", "requests", "errors", "error_rate"]
    assert [tuple(r) for r in out.collect()] == [
        (T(2026, 12, 1, 10), 4, 1, 0.25), (T(2026, 12, 1, 11), 2, 1, 0.5)]


def test_sessionize_and_stats(p, logs):
    sessions = p.sessionize(logs, gap_minutes=30)
    got = sorted((r["ip"], r["ts"].strftime("%H:%M"), r["session_id"]) for r in sessions.collect())
    assert got == [
        ("10.0.0.1", "10:00", "10.0.0.1-1"),
        ("10.0.0.1", "10:10", "10.0.0.1-1"),
        ("10.0.0.1", "10:50", "10.0.0.1-2"),   # cách 40 phút -> phiên mới
        ("10.0.0.1", "11:15", "10.0.0.1-2"),   # cách 25 phút -> cùng phiên
        ("10.0.0.2", "10:20", "10.0.0.2-1"),
        ("10.0.0.2", "11:05", "10.0.0.2-2"),
    ]
    stats = p.session_stats(sessions)
    assert stats.columns == ["session_id", "ip", "start", "end", "duration_sec", "requests"]
    got = [(r["session_id"], r["duration_sec"], r["requests"]) for r in stats.collect()]
    assert got == [("10.0.0.1-1", 600, 2), ("10.0.0.2-1", 0, 1), ("10.0.0.1-2", 1500, 2), ("10.0.0.2-2", 0, 1)]
