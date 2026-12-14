"""Module 04 - Shuffle, Narrow và Wide transformation: lời giải mẫu."""

WIDE_OPS = {"reduceByKey", "groupByKey", "join", "distinct", "repartition", "sortByKey", "aggregateByKey"}


def stages_needed(ops):
    """Bài 4.1: cho danh sách tên transformation theo thứ tự, trả về số stage Spark sẽ tạo.

    Mỗi wide transformation (có trong WIDE_OPS) tạo một ranh giới stage mới.
    Ví dụ: ["map", "filter", "reduceByKey", "map"] -> 2
    """
    return 1 + sum(1 for op in ops if op in WIDE_OPS)


def avg_by_key(sc, pairs):
    """Bài 4.2: tính trung bình value theo key, KHÔNG dùng groupByKey.

    pairs: list (key, số). Trả về dict {key: trung bình (float)}.
    """
    sums = (
        sc.parallelize(pairs)
        .mapValues(lambda v: (v, 1))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda s: s[0] / s[1])
    )
    return dict(sums.collect())


def top_n_per_key(sc, pairs, n):
    """Bài 4.3: với mỗi key, lấy n value lớn nhất, sắp xếp giảm dần.

    Trả về dict {key: [v1, v2, ...]} (v1 >= v2 >= ...).
    Yêu cầu: dùng aggregateByKey hoặc reduceByKey để mỗi partition chỉ giữ tối đa n giá trị
    trước khi shuffle.
    """
    def add(acc, v):
        return sorted(acc + [v], reverse=True)[:n]

    def merge(a, b):
        return sorted(a + b, reverse=True)[:n]

    return dict(sc.parallelize(pairs).aggregateByKey([], add, merge).collect())
