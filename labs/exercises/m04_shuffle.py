"""Module 04 - Shuffle, Narrow và Wide transformation.

Chạy:   pytest tests/test_m04_shuffle.py
"""

WIDE_OPS = {"reduceByKey", "groupByKey", "join", "distinct", "repartition", "sortByKey", "aggregateByKey"}


def stages_needed(ops):
    """Bài 4.1: cho danh sách tên transformation theo thứ tự, trả về số stage Spark sẽ tạo.

    Mỗi wide transformation (có trong WIDE_OPS) tạo một ranh giới stage mới.
    Ví dụ: ["map", "filter", "reduceByKey", "map"] -> 2
    (Bài này chỉ dùng Python thuần, để kiểm tra bạn hiểu khái niệm stage.)
    """
    # TODO
    raise NotImplementedError


def avg_by_key(sc, pairs):
    """Bài 4.2: tính trung bình value theo key, KHÔNG dùng groupByKey.

    pairs: list (key, số). Trả về dict {key: trung bình (float)}.
    Gợi ý: mapValues(lambda v: (v, 1)) rồi reduceByKey cộng từng thành phần (tổng, đếm).
    """
    # TODO
    raise NotImplementedError


def top_n_per_key(sc, pairs, n):
    """Bài 4.3: với mỗi key, lấy n value lớn nhất, sắp xếp giảm dần.

    Trả về dict {key: [v1, v2, ...]} (v1 >= v2 >= ...).
    Yêu cầu: dùng aggregateByKey hoặc reduceByKey để mỗi partition chỉ giữ tối đa n giá trị
    trước khi shuffle.
    Gợi ý: rdd.aggregateByKey(zeroValue=[], seqFunc=..., combFunc=...)
    """
    # TODO
    raise NotImplementedError
