# Apache Spark Lab

**English** | [Tiếng Việt](#tiếng-việt)

A self-study course in Apache Spark (PySpark) for beginners: lessons with interactive visualizations, quick quizzes, auto-graded coding exercises and 3 capstone projects. The course content is in Vietnamese.

## Getting started

1. **Open the website**: open `site/index.html` in a browser (no installation or server needed).
2. **Set up the exercise environment** (Java 17, Python 3.9+):

   ```bash
   cd labs
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   pytest --solutions -q        # check the environment: every test must pass
   ```

   Detailed instructions and fixes for common errors are on the website's "Cài đặt môi trường" (environment setup) page.

## Contents

| Module | Topic | Interactive visualization |
|---|---|---|
| 01 | What is Spark? | One machine and many machines |
| 02 | Spark architecture | Driver, Cluster Manager, Executor step by step |
| 03 | RDDs, transformations and actions | Lazy evaluation, lineage, cache |
| 04 | Shuffle: narrow and wide | groupByKey and reduceByKey |
| 05 | DataFrame API | Building a query step by step |
| 06 | Spark SQL and window functions | Window partition, order and frame |
| 07 | Joins | Join types; broadcast and shuffle joins |
| 08 | Reading and writing data | Row-based and columnar storage |
| 09 | Performance tuning | Data skew and salting |
| 10 | Structured Streaming | Time windows and watermarks |

Capstone projects:

1. **Sales analytics pipeline**: batch ETL on sales data.
2. **Web access log analysis**: regex, error statistics, sessionization.
3. **Real-time sensor monitoring**: Structured Streaming with a watermark.

## Doing the exercises

- Module exercises: `labs/exercises/mXX_*.py`. Replace `raise NotImplementedError` with code, then run `pytest tests/test_mXX_*.py`.
- Capstone projects: `labs/projects/pN_*/pipeline.py`. Run `pytest projects/pN_*`.
- Reference solutions: `labs/solutions/` and `labs/projects/pN_*/solution.py`.
- Learning progress (lessons read, quiz scores, exercises completed) is stored in the browser.

## Directory layout

```
site/        Static website (plain HTML/CSS/JS, runs offline)
labs/
  exercises/ Learner code
  solutions/ Reference solutions
  tests/     Automated tests for each module
  projects/  3 capstone projects (pipeline.py, solution.py, test)
  data/      Sample data and the data generator script (generate_data.py)
```

---

# Tiếng Việt

Khoá tự học Apache Spark (PySpark) cho người mới bắt đầu: bài học có minh hoạ tương tác, bài kiểm tra nhanh, bài tập code được chấm tự động và 3 bài tập lớn.

## Bắt đầu

1. **Mở website**: mở file `site/index.html` bằng trình duyệt (không cần cài đặt hay chạy server).
2. **Cài môi trường làm bài tập** (Java 17, Python 3.9+):

   ```bash
   cd labs
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   pytest --solutions -q        # kiểm tra môi trường: mọi test phải pass
   ```

   Hướng dẫn chi tiết và cách xử lý lỗi thường gặp có trong trang "Cài đặt môi trường" của website.

## Nội dung

| Module | Chủ đề | Minh hoạ tương tác |
|---|---|---|
| 01 | Spark là gì? | Một máy và nhiều máy |
| 02 | Kiến trúc Spark | Driver, Cluster Manager, Executor từng bước |
| 03 | RDD, Transformation và Action | Lazy evaluation, lineage, cache |
| 04 | Shuffle: Narrow và Wide | groupByKey và reduceByKey |
| 05 | DataFrame API | Xây truy vấn từng bước |
| 06 | Spark SQL và Window function | Partition, thứ tự và frame của window |
| 07 | Join | Các kiểu join; broadcast và shuffle join |
| 08 | Đọc và ghi dữ liệu | Lưu theo dòng và theo cột |
| 09 | Tối ưu hiệu năng | Data skew và salting |
| 10 | Structured Streaming | Cửa sổ thời gian và watermark |

Bài tập lớn:

1. **Pipeline phân tích doanh số**: batch ETL trên dữ liệu bán hàng.
2. **Phân tích log truy cập web**: regex, thống kê lỗi, sessionization.
3. **Giám sát cảm biến thời gian thực**: Structured Streaming với watermark.

## Cách làm bài tập

- Bài tập module: `labs/exercises/mXX_*.py`. Thay `raise NotImplementedError` bằng code, rồi chạy `pytest tests/test_mXX_*.py`.
- Bài tập lớn: `labs/projects/pN_*/pipeline.py`. Chạy `pytest projects/pN_*`.
- Lời giải mẫu: `labs/solutions/` và `labs/projects/pN_*/solution.py`.
- Tiến độ học (bài đã đọc, điểm quiz, bài tập đã xong) được lưu trong trình duyệt.

## Cấu trúc thư mục

```
site/        Website tĩnh (HTML/CSS/JS thuần, chạy offline)
labs/
  exercises/ Bài làm của học viên
  solutions/ Lời giải mẫu
  tests/     Test tự động cho từng module
  projects/  3 bài tập lớn (pipeline.py, solution.py, test)
  data/      Dữ liệu mẫu và script sinh dữ liệu (generate_data.py)
```
