SparkLab.registerModule({
  id: 'm05',
  order: 5,
  title: 'DataFrame API',
  subtitle: 'Làm việc với dữ liệu có cấu trúc: schema, chọn, lọc, thêm cột, gom nhóm và xử lý null.',
  duration: '70 phút',
  level: 'Cơ bản',
  lab: 'm05_dataframe',
  objectives: [
    'Hiểu DataFrame và <b>schema</b>; vì sao DataFrame nhanh hơn RDD.',
    'Dùng <code>select</code>, <code>filter</code>, <code>withColumn</code>, <code>when</code>, <code>orderBy</code>.',
    'Gom nhóm và tổng hợp với <code>groupBy().agg()</code>.',
    'Xử lý giá trị <b>null</b> và dữ liệu bẩn.'
  ],
  sections: [
    {
      title: 'DataFrame = bảng phân tán có schema',
      html: `
<p>DataFrame là tập các <b>Row</b> có cùng <b>schema</b> (tên cột + kiểu). Nhờ biết cấu trúc, Spark dùng bộ tối ưu <b>Catalyst</b> để viết lại truy vấn của bạn
(đẩy filter xuống sớm, chỉ đọc cột cần, chọn chiến lược join...) và engine <b>Tungsten</b> lưu dữ liệu dạng nhị phân gọn gàng. Kết quả: code DataFrame trong Python
chạy nhanh gần bằng Scala, còn RDD với lambda Python thì chậm hơn nhiều (vì mỗi phần tử phải chuyển qua lại giữa JVM và Python).</p>
<pre data-lang="python">
df = (spark.read
      .option("header", True)
      .option("inferSchema", True)      # cho Spark tự đoán kiểu (tiện khi khám phá)
      .csv("data/employees.csv"))

df.printSchema()
df.show(5)
print(df.columns, df.count())
</pre>
<pre data-lang="output">
root
 |-- id: integer (nullable = true)
 |-- name: string (nullable = true)
 |-- dept: string (nullable = true)
 |-- salary: integer (nullable = true)
 |-- bonus: integer (nullable = true)
 |-- age: integer (nullable = true)
</pre>`
    },
    {
      title: 'Cột (Column) và các phép cơ bản',
      html: `
<p>Có nhiều cách tham chiếu cột; cách phổ biến và an toàn nhất là <code>F.col("tên")</code>:</p>
<pre data-lang="python">
from pyspark.sql import functions as F

df.select("name", "salary")                              # chọn cột theo tên
df.select(F.col("name"), (F.col("salary") * 12).alias("yearly"))   # biểu thức + đặt tên

df.filter(F.col("salary") > 2000)                        # lọc dòng
df.filter((F.col("dept") == "Sales") & (F.col("age") < 30))   # nhiều điều kiện: & | ~ và ngoặc!

df.withColumn("yearly", F.col("salary") * 12)            # thêm / thay cột
df.withColumnRenamed("dept", "department")               # đổi tên
df.drop("bonus")                                          # bỏ cột

df.orderBy(F.col("salary").desc())                       # sắp xếp
df.distinct(); df.dropDuplicates(["name"])               # bỏ trùng
</pre>
<div class="callout warn"><b class="label">Lỗi hay gặp</b>
Trong Python, dùng <code>&amp;</code>, <code>|</code>, <code>~</code> (không phải <code>and</code>, <code>or</code>, <code>not</code>) để ghép điều kiện, và <b>luôn bọc từng điều kiện trong ngoặc</b>,
vì <code>&amp;</code> có độ ưu tiên cao hơn <code>==</code>.</div>
<div data-visual="dataframe-ops"></div>`
    },
    {
      title: 'Điều kiện với when / otherwise',
      html: `
<p>Tương đương <code>CASE WHEN</code> trong SQL:</p>
<pre data-lang="python">
df.withColumn(
    "level",
    F.when(F.col("salary") >= 3000, "senior")
     .when(F.col("salary") >= 1500, "mid")
     .otherwise("junior"),
)
</pre>
<p>Các điều kiện được xét từ trên xuống; dòng thoả điều kiện đầu tiên sẽ nhận giá trị tương ứng.</p>`
    },
    {
      title: 'groupBy và agg',
      html: `
<pre data-lang="python">
summary = (
    df.groupBy("dept")
      .agg(
          F.count("*").alias("n"),
          F.round(F.avg("salary"), 2).alias("avg_salary"),
          F.max("salary").alias("max_salary"),
          F.sum(F.when(F.col("age") < 30, 1).otherwise(0)).alias("under_30"),  # đếm có điều kiện
      )
      .orderBy("dept")
)
summary.show()
</pre>
<p>Một số hàm tổng hợp hay dùng: <code>count</code>, <code>countDistinct</code>, <code>sum</code>, <code>avg</code>, <code>min</code>, <code>max</code>,
<code>collect_list</code>, <code>collect_set</code>, <code>approx_count_distinct</code> (nhanh hơn countDistinct trên dữ liệu rất lớn).</p>
<div class="callout info"><b class="label">Bên dưới</b>
<code>groupBy().agg()</code> của DataFrame tự động gộp cục bộ trong từng partition trước khi shuffle (giống <code>reduceByKey</code>), nên bạn không phải lo chuyện <code>groupByKey</code> như ở RDD.</div>`
    },
    {
      title: 'Xử lý null và dữ liệu bẩn',
      html: `
<pre data-lang="python">
df.filter(F.col("bonus").isNull())                     # dòng thiếu bonus
df.na.drop(subset=["name"])                            # bỏ dòng có name null
df.na.fill({"bonus": 0})                               # điền giá trị mặc định
df.withColumn("bonus", F.coalesce("bonus", F.lit(0)))  # coalesce: lấy giá trị khác null đầu tiên

# Làm sạch chuỗi
df.withColumn("name", F.initcap(F.trim("name")))       # "  nguyễn an " -> "Nguyễn An"
</pre>
<div class="callout warn"><b class="label">null lan truyền</b>
Mọi phép tính với null đều cho null: <code>salary + null = null</code>, và <code>null == null</code> cũng là null (không phải True).
Vì thế <code>filter(F.col("x") == None)</code> không hoạt động; hãy dùng <code>isNull()</code>.</div>`
    },
    {
      title: 'Chuyển đổi kiểu và hàm ngày giờ',
      html: `
<pre data-lang="python">
df.withColumn("salary", F.col("salary").cast("double"))
orders = orders.withColumn("order_date", F.to_date("order_ts"))
orders.select(
    F.year("order_ts").alias("y"),
    F.month("order_ts").alias("m"),
    F.date_format("order_ts", "yyyy-MM").alias("month"),
    F.datediff(F.current_date(), "order_ts").alias("days_ago"),
)
</pre>
<p>Tra cứu đầy đủ các hàm tại trang tài liệu <i>pyspark.sql.functions</i>. Trước khi viết UDF (hàm Python tự định nghĩa), hãy tìm xem đã có hàm dựng sẵn chưa: hàm dựng sẵn nhanh hơn UDF rất nhiều.</p>`
    }
  ],
  summary: [
    'DataFrame có schema → Spark tối ưu được (Catalyst, Tungsten) → nhanh hơn RDD + lambda.',
    'Ghép điều kiện bằng <code>&amp;</code> <code>|</code> <code>~</code> và luôn có ngoặc.',
    '<code>groupBy().agg()</code> với nhiều hàm tổng hợp, nhớ <code>.alias()</code> để đặt tên cột.',
    'null lan truyền; dùng <code>isNull</code>, <code>coalesce</code>, <code>na.fill</code>.',
    'Ưu tiên hàm dựng sẵn trong <code>pyspark.sql.functions</code> thay vì UDF.'
  ],
  quiz: [
    {
      q: 'Vì sao DataFrame thường nhanh hơn RDD với lambda Python?',
      options: ['DataFrame lưu dữ liệu trên driver', 'Spark biết schema nên tối ưu được truy vấn và chạy trong JVM, không gọi Python cho từng dòng', 'DataFrame không phân tán', 'RDD không hỗ trợ filter'],
      answer: 1,
      explain: 'Catalyst tối ưu kế hoạch, Tungsten tối ưu bộ nhớ; biểu thức chạy hoàn toàn trong JVM.'
    },
    {
      q: 'Điều kiện nào viết đúng?',
      options: ['<code>df.filter(F.col("a") > 1 and F.col("b") < 2)</code>', '<code>df.filter(F.col("a") > 1 & F.col("b") < 2)</code>', '<code>df.filter((F.col("a") > 1) & (F.col("b") < 2))</code>', '<code>df.filter(a > 1, b < 2)</code>'],
      answer: 2,
      explain: 'Dùng &amp; và bọc từng điều kiện trong ngoặc.'
    },
    {
      q: 'Kết quả của <code>F.col("salary") + F.col("bonus")</code> khi bonus là null?',
      options: ['salary', '0', 'null', 'Lỗi'],
      answer: 2,
      explain: 'Phép tính với null cho null. Dùng <code>F.coalesce("bonus", F.lit(0))</code>.'
    },
    {
      q: 'Đoạn code sau cho ra bao nhiêu dòng?',
      code: 'df = spark.createDataFrame(\n    [("Eng", 100), ("Eng", 200), ("HR", 50)], "dept string, salary int")\ndf.groupBy("dept").agg(F.sum("salary").alias("total")).count()',
      options: ['1', '2', '3', '350'],
      answer: 1,
      explain: 'Có 2 phòng ban khác nhau (Eng, HR) nên có 2 dòng.'
    },
    {
      q: '<code>df.withColumn("x", F.lit(1))</code> làm gì với <code>df</code>?',
      options: ['Sửa trực tiếp df, thêm cột x', 'Trả về DataFrame mới có thêm cột x; df không đổi', 'Ghi cột x xuống file', 'Lỗi vì x chưa tồn tại'],
      answer: 1,
      explain: 'DataFrame bất biến; mọi transformation trả về DataFrame mới.'
    },
    {
      q: 'Cách đúng để lọc dòng có <code>email</code> null?',
      options: ['<code>df.filter(F.col("email") == None)</code>', '<code>df.filter(F.col("email").isNull())</code>', '<code>df.filter(F.col("email") == "null")</code>', '<code>df.dropna()</code>'],
      answer: 1,
      explain: 'So sánh với null luôn cho null, nên phải dùng isNull().'
    }
  ],
  exercises: [
    {
      id: '5.1', func: 'high_earners', title: 'Nhân viên lương cao', level: 'easy',
      html: '<p>Trả về cột <code>name</code>, <code>salary</code> của người có <code>salary &gt; threshold</code>, sắp xếp lương giảm dần.</p>',
      hints: ['<code>select</code> → <code>filter</code> → <code>orderBy(F.col("salary").desc())</code>.']
    },
    {
      id: '5.2', func: 'add_total_comp', title: 'Tổng thu nhập và cấp bậc', level: 'medium',
      html: '<p>Thêm <code>total_comp = salary + bonus</code> (bonus null tính là 0) và <code>level</code>: senior (≥ 3000), mid (≥ 1500), junior.</p>',
      hints: ['<code>F.coalesce(F.col("bonus"), F.lit(0))</code>', '<code>F.when(...).when(...).otherwise(...)</code>']
    },
    {
      id: '5.3', func: 'dept_summary', title: 'Thống kê theo phòng ban', level: 'medium',
      html: '<p>Cột <code>dept, n, avg_salary</code> (làm tròn 2 chữ số), <code>max_salary</code>, sắp theo dept.</p>',
      hints: ['<code>F.count("*")</code>, <code>F.round(F.avg("salary"), 2)</code>, <code>F.max("salary")</code>, nhớ <code>.alias()</code>.']
    },
    {
      id: '5.4', func: 'clean_names', title: 'Làm sạch tên', level: 'medium',
      html: '<p>Trim + viết hoa chữ cái đầu mỗi từ; bỏ dòng name null/rỗng; bỏ trùng theo name.</p>',
      hints: ['Làm sạch trước rồi mới lọc rỗng: <code>"   "</code> sau trim thành <code>""</code>.', '<code>dropDuplicates(["name"])</code>']
    }
  ]
});
