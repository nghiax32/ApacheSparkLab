SparkLab.registerModule({
  id: 'm08',
  order: 8,
  title: 'Đọc và ghi dữ liệu',
  subtitle: 'CSV, JSON, Parquet: schema tường minh, dữ liệu hỏng, định dạng cột, chế độ ghi và phân vùng thư mục.',
  duration: '50 phút',
  level: 'Trung cấp',
  lab: 'm08_io',
  objectives: [
    'Đọc CSV/JSON/Parquet với <b>schema tường minh</b> thay vì <code>inferSchema</code>.',
    'Xử lý <b>bản ghi hỏng</b> bằng các chế độ PERMISSIVE / DROPMALFORMED / FAILFAST.',
    'Hiểu vì sao <b>Parquet</b> (định dạng cột) là lựa chọn mặc định cho dữ liệu phân tích.',
    'Ghi dữ liệu với <b>mode</b> và <b>partitionBy</b>, và tận dụng partition pruning khi đọc.'
  ],
  sections: [
    {
      title: 'DataFrameReader',
      html: `
<pre data-lang="python">
df = (spark.read
      .format("csv")                 # csv | json | parquet | orc | text | jdbc ...
      .option("header", True)
      .schema(schema)                # hoặc .option("inferSchema", True)
      .load("data/sales/orders.csv"))

# Viết tắt
spark.read.csv(path, header=True, schema=schema)
spark.read.json("data/events/")      # đọc cả thư mục
spark.read.parquet("output/orders.parquet")
</pre>
<h3>Vì sao nên khai báo schema?</h3>
<ul>
  <li><code>inferSchema</code> phải <b>đọc dữ liệu thêm một lượt</b> để đoán kiểu: chậm với file lớn.</li>
  <li>Đoán có thể sai (mã bưu điện "00123" thành số 123) hoặc thay đổi giữa các lần chạy.</li>
  <li>Schema tường minh là "hợp đồng" của pipeline: dữ liệu sai kiểu bị phát hiện ngay.</li>
</ul>
<pre data-lang="python">
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, TimestampType

schema = StructType([
    StructField("order_id", IntegerType(), nullable=False),
    StructField("customer_id", IntegerType()),
    StructField("quantity", IntegerType()),
    StructField("discount", DoubleType()),
    StructField("order_ts", TimestampType()),
])
# Hoặc ngắn gọn bằng chuỗi DDL:
schema = "order_id int, customer_id int, quantity int, discount double, order_ts timestamp"
</pre>`
    },
    {
      title: 'Dữ liệu hỏng',
      html: `
<p>Dữ liệu thật luôn có dòng hỏng: thiếu dấu ngoặc, sai kiểu, sai số cột. Tuỳ chọn <code>mode</code> quyết định cách xử lý:</p>
<table class="tbl">
  <tr><th>mode</th><th>Hành vi</th></tr>
  <tr><td><code>PERMISSIVE</code> (mặc định)</td><td>Giữ dòng, các trường không đọc được thành null; nội dung gốc đưa vào cột <code>_corrupt_record</code> nếu schema có cột này.</td></tr>
  <tr><td><code>DROPMALFORMED</code></td><td>Lặng lẽ bỏ dòng hỏng.</td></tr>
  <tr><td><code>FAILFAST</code></td><td>Dừng job ngay khi gặp dòng hỏng.</td></tr>
</table>
<pre data-lang="python">
raw = (spark.read
       .schema("id int, name string, _corrupt_record string")
       .option("mode", "PERMISSIVE")
       .option("columnNameOfCorruptRecord", "_corrupt_record")
       .json("data/people.json")
       .cache())          # bắt buộc nếu muốn lọc chỉ theo cột _corrupt_record

bad  = raw.filter(F.col("_corrupt_record").isNotNull())
good = raw.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
</pre>
<div class="callout tip"><b class="label">Thực tế</b>
Đừng âm thầm bỏ dữ liệu hỏng. Hãy tách ra, đếm, và ghi vào một nơi riêng ("quarantine") để kiểm tra sau.</div>`
    },
    {
      title: 'Định dạng theo dòng và theo cột',
      html: `
<div data-visual="storage-format"></div>
<table class="tbl">
  <tr><th></th><th>CSV</th><th>JSON</th><th>Parquet</th></tr>
  <tr><td>Lưu theo</td><td>Dòng, dạng văn bản</td><td>Dòng, dạng văn bản</td><td>Cột, nhị phân</td></tr>
  <tr><td>Có schema</td><td>Không</td><td>Một phần</td><td>Có (lưu trong file)</td></tr>
  <tr><td>Nén</td><td>Kém</td><td>Kém</td><td>Rất tốt (thường nhỏ hơn 5-10 lần)</td></tr>
  <tr><td>Chỉ đọc cột cần</td><td>Không</td><td>Không</td><td>Có (column pruning)</td></tr>
  <tr><td>Bỏ qua khối theo điều kiện</td><td>Không</td><td>Không</td><td>Có (predicate pushdown)</td></tr>
  <tr><td>Con người đọc được</td><td>Có</td><td>Có</td><td>Không</td></tr>
</table>
<p>Quy tắc: nhận dữ liệu vào ở CSV/JSON nếu buộc phải vậy, nhưng lưu trữ và xử lý tiếp bằng <b>Parquet</b> (hoặc các table format xây trên Parquet như Delta Lake, Apache Iceberg).</p>`
    },
    {
      title: 'Ghi dữ liệu',
      html: `
<pre data-lang="python">
(orders
 .write
 .mode("overwrite")                 # error (mặc định) | overwrite | append | ignore
 .partitionBy("year", "month")      # mỗi giá trị tạo một thư mục con
 .parquet("output/orders"))
</pre>
<pre data-lang="text">
output/orders/
├── _SUCCESS
├── year=2025/
│   ├── month=1/part-00000-....snappy.parquet
│   └── month=2/part-00000-....snappy.parquet
└── year=2026/
    └── month=1/part-00000-....snappy.parquet
</pre>
<ul>
  <li>Spark ghi <b>một thư mục</b> gồm nhiều file <code>part-*</code>, mỗi task ghi một file. Đây là bình thường.</li>
  <li><code>partitionBy</code> giúp truy vấn sau này đọc ít dữ liệu: <code>filter(F.col("year") == 2025)</code> chỉ đọc thư mục <code>year=2025</code> (<b>partition pruning</b>).</li>
  <li>Chọn cột phân vùng có <b>ít giá trị khác nhau</b> (năm, tháng, quốc gia). Phân vùng theo <code>user_id</code> sẽ tạo hàng triệu thư mục nhỏ: rất chậm.</li>
  <li>Quá nhiều file nhỏ? Giảm số partition trước khi ghi bằng <code>coalesce(n)</code> (module 09).</li>
</ul>`
    }
  ],
  summary: [
    'Khai báo schema tường minh cho pipeline; <code>inferSchema</code> chỉ để khám phá.',
    'Dữ liệu hỏng: PERMISSIVE + <code>_corrupt_record</code> để tách riêng, đừng âm thầm bỏ.',
    'Parquet: lưu theo cột, nén tốt, chỉ đọc cột cần, bỏ qua khối theo điều kiện.',
    '<code>write.mode(...).partitionBy(...)</code>; phân vùng theo cột ít giá trị để có partition pruning.'
  ],
  quiz: [
    {
      q: 'Nhược điểm của <code>inferSchema=True</code> với file CSV 100 GB?',
      options: ['Không đọc được header', 'Spark phải đọc thêm dữ liệu để đoán kiểu, chậm và có thể đoán sai', 'Không hỗ trợ kiểu số', 'Chỉ đọc được 1 partition'],
      answer: 1,
      explain: 'Suy luận kiểu cần thêm một lượt quét và có thể cho kết quả không ổn định.'
    },
    {
      q: 'Truy vấn <code>SELECT avg(price)</code> trên bảng 50 cột. Định dạng nào đọc ít dữ liệu nhất?',
      options: ['CSV', 'JSON', 'Parquet', 'Như nhau'],
      answer: 2,
      explain: 'Parquet lưu theo cột nên chỉ đọc cột price.'
    },
    {
      q: 'Ghi với <code>mode("append")</code> vào thư mục đã có dữ liệu sẽ...',
      options: ['Báo lỗi', 'Xoá dữ liệu cũ rồi ghi', 'Thêm file mới bên cạnh dữ liệu cũ', 'Không làm gì'],
      answer: 2,
      explain: 'append thêm dữ liệu; overwrite thay thế; error (mặc định) báo lỗi nếu đã tồn tại; ignore bỏ qua.'
    },
    {
      q: 'Dữ liệu ghi bằng <code>partitionBy("country")</code>. Truy vấn <code>filter(country == "VN")</code> đọc gì?',
      options: ['Toàn bộ dữ liệu', 'Chỉ thư mục country=VN', 'Chỉ file đầu tiên', 'Chỉ metadata'],
      answer: 1,
      explain: 'Partition pruning: Spark bỏ qua các thư mục không thoả điều kiện.'
    },
    {
      q: 'Chế độ đọc nào dừng job ngay khi gặp bản ghi hỏng?',
      options: ['PERMISSIVE', 'DROPMALFORMED', 'FAILFAST', 'IGNORE'],
      answer: 2,
      explain: 'FAILFAST ném lỗi ngay lập tức.'
    },
    {
      q: 'Cột nào <b>không</b> nên dùng cho <code>partitionBy</code>?',
      options: ['year', 'country', 'order_id (hàng triệu giá trị)', 'event_date'],
      answer: 2,
      explain: 'Quá nhiều giá trị tạo ra quá nhiều thư mục và file nhỏ.'
    }
  ],
  exercises: [
    {
      id: '8.1', func: 'read_csv_with_schema', title: 'Đọc CSV với schema', level: 'easy',
      html: '<p>Đọc CSV có header với schema: <code>id int, name string, price double, created_at date</code>.</p>',
      hints: ['<code>spark.read.option("header", True).schema(schema).csv(path)</code>', 'Ngày dạng yyyy-MM-dd là định dạng mặc định nên không cần option thêm.']
    },
    {
      id: '8.2', func: 'read_json_with_corrupt', title: 'Tách bản ghi JSON hỏng', level: 'medium',
      html: '<p>Trả về <code>(good_df, bad_count)</code>: good_df chỉ gồm cột <code>id, name</code>; bad_count là số dòng hỏng.</p>',
      hints: ['Schema thêm cột <code>_corrupt_record string</code>.', 'Gọi <code>.cache()</code> trước khi lọc theo <code>_corrupt_record</code>, nếu không Spark báo lỗi.']
    },
    {
      id: '8.3', func: 'write_partitioned', title: 'Ghi Parquet phân vùng', level: 'easy', test: 'write_and_count',
      html: '<p>Ghi df ra Parquet tại <code>path</code>, phân vùng theo <code>year</code>, ghi đè nếu đã tồn tại.</p>',
      hints: ['<code>df.write.mode("overwrite").partitionBy("year").parquet(path)</code>']
    },
    {
      id: '8.4', func: 'count_year', title: 'Đọc một phân vùng', level: 'easy', test: 'write_and_count',
      html: '<p>Đọc dữ liệu Parquet đã phân vùng, trả về số dòng của năm <code>year</code>. (Test chung với bài 8.3.)</p>',
      hints: ['Cột phân vùng <code>year</code> tự xuất hiện lại khi đọc thư mục gốc.']
    }
  ]
});
