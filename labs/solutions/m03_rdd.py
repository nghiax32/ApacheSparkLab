"""Module 03 - RDD, Transformation và Action: lời giải mẫu."""
import re


def squares_of_evens(sc, nums):
    """Bài 3.1: lọc số chẵn, bình phương, trả về list đã sắp xếp tăng dần."""
    return sorted(sc.parallelize(nums).filter(lambda x: x % 2 == 0).map(lambda x: x * x).collect())


def word_count_rdd(sc, lines):
    """Bài 3.2: word count bằng RDD API.

    Từ = chuỗi ký tự chữ/số liên tiếp (re.findall(r"\\w+", ...)), không phân biệt hoa thường.
    Trả về dict {từ: số lần}.
    """
    counts = (
        sc.parallelize(lines)
        .flatMap(lambda line: re.findall(r"\w+", line.lower()))
        .map(lambda w: (w, 1))
        .reduceByKey(lambda a, b: a + b)
    )
    return dict(counts.collect())


def char_stats(sc, words):
    """Bài 3.3: trả về tuple (tổng số ký tự, từ dài nhất).

    Nếu có nhiều từ dài nhất bằng nhau, chọn từ đứng trước theo thứ tự alphabet.
    Dùng map + reduce (không collect toàn bộ dữ liệu về driver).
    """
    rdd = sc.parallelize(words)
    total = rdd.map(len).reduce(lambda a, b: a + b)

    def longer(a, b):
        if len(a) != len(b):
            return a if len(a) > len(b) else b
        return min(a, b)

    return total, rdd.reduce(longer)
