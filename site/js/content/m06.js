SparkLab.registerModule({
  id: 'm06',
  order: 6,
  title: 'Spark SQL và Window function',
  subtitle: 'Viết SQL trên DataFrame, và các phép tính "nhìn sang hàng xóm": xếp hạng, cộng dồn, so sánh với dòng trước.',
  duration: '60 phút',
  level: 'Trung cấp',
  lab: 'm06_sql_window',
  objectives: [
    'Đăng ký DataFrame thành <b>temp view</b> và truy vấn bằng <code>spark.sql</code>.',
    'Hiểu SQL và DataFrame API dùng chung một engine; chọn cách nào tuỳ thích.',
    'Dùng <b>window function</b>: <code>row_number</code>, <code>rank</code>, <code>dense_rank</code>, <code>lag</code>/<code>lead</code>, tổng cộng dồn.',
    'Hiểu <b>partitionBy</b>, <b>orderBy</b> và <b>frame</b> của một window.'
  ],
  sections: [
    {
      title: 'SQL trên DataFrame',
      html: `
<pre data-lang="python">
emp = spark.read.csv("data/employees.csv", header=True, inferSchema=True)
emp.createOrReplaceTempView("employees")      # đặt tên cho DataFrame để dùng trong SQL

top = spark.sql("""
    SELECT dept, COUNT(*) AS n, ROUND(AVG(salary), 2) AS avg_salary
    FROM employees
    WHERE age >= 25
    GROUP BY dept
    HAVING COUNT(*) >= 3
    ORDER BY avg_salary DESC
""")
top.show()          # kết quả cũng là DataFrame, có thể xử lý tiếp bằng API
</pre>
<p>SQL và DataFrame API được dịch về <b>cùng một kế hoạch thực thi</b> bởi Catalyst, nên hiệu năng như nhau. Dùng cái nào dễ đọc hơn cho bài toán của bạn; bạn cũng có thể trộn lẫn:</p>
<pre data-lang="python">
emp.filter("salary > 2000").selectExpr("name", "salary * 12 AS yearly")   # biểu thức SQL trong API
</pre>
<div class="callout info"><b class="label">Temp view</b>
<code>createOrReplaceTempView</code> chỉ tồn tại trong SparkSession hiện tại và không sao chép dữ liệu; nó chỉ là một cái tên trỏ tới kế hoạch của DataFrame.</div>`
    },
    {
      title: 'Window function là gì?',
      html: `
<p><code>groupBy</code> gộp nhiều dòng thành một. Nhưng nhiều câu hỏi cần giữ nguyên từng dòng và thêm thông tin từ các dòng "hàng xóm":</p>
<ul>
  <li>Xếp hạng nhân viên theo lương <i>trong từng phòng</i>.</li>
  <li>Doanh thu cộng dồn theo ngày của <i>từng cửa hàng</i>.</li>
  <li>Doanh thu hôm nay chênh bao nhiêu so với <i>hôm qua</i>.</li>
</ul>
<p>Một window được định nghĩa bởi 3 thứ:</p>
<ol>
  <li><b>partitionBy</b>: chia dòng thành các nhóm độc lập (giống groupBy nhưng không gộp).</li>
  <li><b>orderBy</b>: thứ tự các dòng trong nhóm.</li>
  <li><b>frame</b> (tuỳ chọn): những dòng nào xung quanh dòng hiện tại được đưa vào phép tính (ví dụ từ đầu nhóm đến dòng hiện tại).</li>
</ol>
<div data-visual="window-fn"></div>`
    },
    {
      title: 'Xếp hạng: row_number, rank, dense_rank',
      html: `
<pre data-lang="python">
from pyspark.sql import Window
from pyspark.sql import functions as F

w = Window.partitionBy("dept").orderBy(F.col("salary").desc())

ranked = emp.select(
    "name", "dept", "salary",
    F.row_number().over(w).alias("row_number"),   # 1, 2, 3, 4
    F.rank().over(w).alias("rank"),               # 1, 1, 3, 4  (bằng nhau cùng hạng, nhảy cóc)
    F.dense_rank().over(w).alias("dense_rank"),   # 1, 1, 2, 3  (không nhảy cóc)
)

# Mẫu kinh điển "top N mỗi nhóm":
top2 = ranked.filter(F.col("row_number") <= 2)
</pre>
<p>Trong SQL: <code>ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC)</code>.</p>`
    },
    {
      title: 'Cộng dồn, trung bình trượt, lag/lead',
      html: `
<pre data-lang="python">
w_day = Window.partitionBy("store").orderBy("day")

sales.select(
    "store", "day", "amount",
    # tổng cộng dồn: frame từ dòng đầu nhóm đến dòng hiện tại
    F.sum("amount").over(w_day.rowsBetween(Window.unboundedPreceding, Window.currentRow)).alias("running_total"),
    # trung bình trượt 3 ngày: 2 dòng trước + dòng hiện tại
    F.avg("amount").over(w_day.rowsBetween(-2, 0)).alias("moving_avg_3"),
    # giá trị dòng trước / sau
    F.lag("amount", 1).over(w_day).alias("prev_amount"),
    F.lead("amount", 1).over(w_day).alias("next_amount"),
    # tổng của cả nhóm (không orderBy → frame là cả nhóm)
    F.sum("amount").over(Window.partitionBy("store")).alias("store_total"),
)
</pre>
<div class="callout warn"><b class="label">Frame mặc định</b>
Khi window có <code>orderBy</code> mà không chỉ định frame, Spark dùng <code>rangeBetween(unboundedPreceding, currentRow)</code>: các dòng có <b>cùng giá trị orderBy</b> được tính chung.
Để cộng dồn từng dòng một cách chắc chắn, hãy ghi rõ <code>rowsBetween</code>.</div>
<div class="callout warn"><b class="label">Hiệu năng</b>
<code>Window.partitionBy()</code> không có cột (một nhóm duy nhất) đưa <b>toàn bộ dữ liệu về một partition</b>. Chỉ dùng khi dữ liệu đã nhỏ (ví dụ sau groupBy).</div>`
    }
  ],
  summary: [
    '<code>createOrReplaceTempView</code> + <code>spark.sql</code>; SQL và API cùng engine, cùng hiệu năng.',
    'Window = partitionBy + orderBy + frame; giữ nguyên số dòng.',
    'row_number (luôn khác nhau), rank (nhảy cóc), dense_rank (không nhảy).',
    'Cộng dồn: <code>rowsBetween(Window.unboundedPreceding, Window.currentRow)</code>; dòng trước: <code>lag</code>.'
  ],
  quiz: [
    {
      q: 'Lương trong một phòng: 900, 800, 800, 700 (giảm dần). Giá trị <code>rank()</code> của người lương 700 là?',
      options: ['3', '4', '2', '1'],
      answer: 1,
      explain: 'rank: 1, 2, 2, 4 (nhảy qua 3). dense_rank sẽ là 1, 2, 2, 3.'
    },
    {
      q: 'Khác biệt chính giữa window function và groupBy?',
      options: ['Window function nhanh hơn', 'Window function giữ nguyên số dòng, groupBy gộp mỗi nhóm thành một dòng', 'groupBy không dùng được với SQL', 'Không khác gì'],
      answer: 1,
      explain: 'Window thêm cột tính từ các dòng liên quan nhưng không gộp dòng.'
    },
    {
      q: 'Với dữ liệu ngày 1, 2, 3 có amount 10, 30, 20 (một cửa hàng), <code>lag("amount", 1)</code> cho ra?',
      options: ['null, 10, 30', '10, 30, 20', '30, 20, null', '0, 10, 30'],
      answer: 0,
      explain: 'lag lấy giá trị dòng trước; dòng đầu không có dòng trước nên null.'
    },
    {
      q: 'Temp view tạo bởi <code>createOrReplaceTempView</code>...',
      options: ['Sao chép dữ liệu vào database', 'Chỉ là tên gọi cho DataFrame, tồn tại trong SparkSession hiện tại', 'Tồn tại vĩnh viễn trên đĩa', 'Chỉ dùng được với RDD'],
      answer: 1,
      explain: 'Temp view không lưu dữ liệu, mất khi SparkSession kết thúc.'
    },
    {
      q: 'Cách nào lấy 3 sản phẩm bán chạy nhất <b>trong mỗi danh mục</b>?',
      options: ['<code>orderBy("sold").limit(3)</code>', '<code>groupBy("category").max("sold")</code>', 'row_number() trên window partitionBy category orderBy sold desc, rồi lọc ≤ 3', '<code>distinct().take(3)</code>'],
      answer: 2,
      explain: 'Đây là mẫu "top N mỗi nhóm" kinh điển với window function.'
    }
  ],
  exercises: [
    {
      id: '6.1', func: 'sql_dept_totals', title: 'Tổng lương theo phòng bằng SQL', level: 'easy',
      html: '<p>Đăng ký view <code>employees</code>, viết SQL trả về <code>dept, total_salary</code> với tổng &gt; <code>min_total</code>, sắp xếp giảm dần.</p>',
      hints: ['<code>GROUP BY dept HAVING SUM(salary) &gt; ...</code>', 'Có thể chèn số vào chuỗi SQL bằng f-string.']
    },
    {
      id: '6.2', func: 'rank_in_dept', title: 'Xếp hạng trong phòng', level: 'medium',
      html: '<p>Thêm cột <code>rank</code> dùng <code>dense_rank</code> theo lương giảm dần trong từng phòng.</p>',
      hints: ['<code>Window.partitionBy("dept").orderBy(F.col("salary").desc())</code>']
    },
    {
      id: '6.3', func: 'running_total', title: 'Doanh thu cộng dồn', level: 'medium',
      html: '<p>Thêm <code>running_total</code>: tổng amount cộng dồn theo ngày cho từng store.</p>',
      hints: ['Ghi rõ frame <code>rowsBetween(Window.unboundedPreceding, Window.currentRow)</code>.']
    },
    {
      id: '6.4', func: 'day_over_day', title: 'Chênh lệch so với hôm trước', level: 'medium',
      html: '<p>Thêm <code>change = amount - amount ngày trước</code> (cùng store); ngày đầu là null.</p>',
      hints: ['<code>F.col("amount") - F.lag("amount", 1).over(w)</code>; null trừ gì cũng ra null, đúng yêu cầu.']
    }
  ]
});
