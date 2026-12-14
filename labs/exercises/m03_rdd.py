"""Module 03 - RDD, Transformation và Action.

Chạy:   pytest tests/test_m03_rdd.py
"""
import re  # noqa: F401


def squares_of_evens(sc, nums):
    """Bài 3.1: lọc số chẵn, bình phương, trả về list đã sắp xếp tăng dần.

    Ví dụ: [1, 2, 3, 4] -> [4, 16]
    Gợi ý: sc.parallelize(nums).filter(...).map(...).collect()
    """
    # TODO
    raise NotImplementedError


def word_count_rdd(sc, lines):
    """Bài 3.2: word count bằng RDD API.

    Từ = chuỗi ký tự chữ/số liên tiếp (re.findall(r"\\w+", ...)), không phân biệt hoa thường.
    Trả về dict {từ: số lần}.
    Gợi ý: flatMap -> map thành (từ, 1) -> reduceByKey.
    """
    # TODO
    raise NotImplementedError


def char_stats(sc, words):
    """Bài 3.3: trả về tuple (tổng số ký tự, từ dài nhất).

    Nếu có nhiều từ dài nhất bằng nhau, chọn từ đứng trước theo thứ tự alphabet.
    Dùng map + reduce (không collect toàn bộ dữ liệu về driver).
    Lưu ý: hàm truyền vào reduce phải có tính giao hoán và kết hợp.
    """
    # TODO
    raise NotImplementedError
