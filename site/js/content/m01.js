SparkLab.registerModule({
  id: 'm01',
  order: 1,
  title: 'Spark là gì?',
  subtitle: 'Vì sao cần xử lý phân tán, Spark giải quyết vấn đề gì, và chương trình PySpark đầu tiên.',
  duration: '40 phút',
  level: 'Nhập môn',
  lab: 'm01_intro',
  objectives: [
    'Hiểu vì sao dữ liệu lớn cần xử lý <b>song song trên nhiều máy</b>.',
    'Biết Apache Spark là gì, gồm những thành phần nào, khác Hadoop MapReduce ra sao.',
    'Tạo <code>SparkSession</code>, tạo DataFrame đầu tiên và chạy một truy vấn đơn giản.',
    'Viết chương trình đếm từ (word count), "Hello World" của thế giới big data.'
  ],
  sections: [
    {
      title: 'Bài toán: dữ liệu quá lớn cho một máy',
      html: `
<p>Giả sử bạn có file log 2 TB và cần đếm số lượt truy cập mỗi trang. Laptop của bạn có 16 GB RAM và ổ cứng đọc khoảng 500 MB/giây.
Chỉ riêng việc <b>đọc</b> 2 TB đã mất hơn một tiếng, chưa kể dữ liệu không thể nằm vừa trong bộ nhớ.</p>
<p>Có hai hướng giải quyết:</p>
<ul>
  <li><b>Scale up</b>: mua máy to hơn. Đắt, và luôn có giới hạn.</li>
  <li><b>Scale out</b>: dùng nhiều máy bình thường, mỗi máy xử lý một phần dữ liệu. Rẻ, mở rộng gần như vô hạn, nhưng <i>lập trình phân tán rất khó</i>: chia dữ liệu, điều phối, xử lý máy hỏng...</li>
</ul>
<div class="callout analogy"><b class="label">Ví dụ đời thường</b>
Chấm 10.000 bài thi: một giáo viên chấm mất 2 tháng. Chia cho 50 giáo viên, mỗi người 200 bài, xong trong 1 ngày.
Nhưng cần một <b>tổ trưởng</b> chia bài, thu kết quả, và giao lại bài nếu có người nghỉ ốm. Spark chính là "tổ trưởng" đó.</div>
<div data-visual="cluster-speedup"></div>`
    },
    {
      title: 'Apache Spark là gì?',
      html: `
<p><b>Apache Spark</b> là một engine mã nguồn mở để xử lý dữ liệu lớn một cách phân tán. Bạn viết code gần giống như xử lý dữ liệu trên một máy,
Spark lo phần khó: chia dữ liệu, chạy song song trên nhiều máy, và tự chạy lại phần việc nếu một máy gặp sự cố.</p>
<p>Spark ra đời năm 2009 tại UC Berkeley để khắc phục điểm yếu của <b>Hadoop MapReduce</b>: MapReduce ghi kết quả trung gian xuống đĩa sau mỗi bước,
còn Spark giữ dữ liệu trong <b>bộ nhớ (RAM)</b> giữa các bước, nên nhanh hơn nhiều với các tác vụ nhiều bước như học máy hay truy vấn tương tác.</p>
<table class="tbl">
  <tr><th></th><th>Hadoop MapReduce</th><th>Apache Spark</th></tr>
  <tr><td>Kết quả trung gian</td><td>Ghi xuống đĩa (HDFS)</td><td>Giữ trong RAM khi có thể</td></tr>
  <tr><td>Mô hình lập trình</td><td>Chỉ map và reduce</td><td>Hàng chục phép biến đổi, SQL, DataFrame</td></tr>
  <tr><td>Ngôn ngữ</td><td>Chủ yếu Java</td><td>Python, Scala, Java, R, SQL</td></tr>
  <tr><td>Streaming, ML</td><td>Cần hệ thống khác</td><td>Có sẵn trong cùng một engine</td></tr>
</table>
<h3>Hệ sinh thái Spark</h3>
<ul>
  <li><b>Spark Core</b>: nền tảng, quản lý task, bộ nhớ, và API RDD (module 03).</li>
  <li><b>Spark SQL &amp; DataFrame</b>: xử lý dữ liệu có cấu trúc bằng SQL hoặc DataFrame (module 05-06). Đây là API bạn sẽ dùng nhiều nhất.</li>
  <li><b>Structured Streaming</b>: xử lý dữ liệu đến liên tục (module 10).</li>
  <li><b>MLlib</b>: thư viện học máy phân tán.</li>
</ul>
<p>Trong khoá này ta dùng <b>PySpark</b>, giao diện Python của Spark. Code Python của bạn điều khiển engine Spark (viết bằng Scala, chạy trên JVM), vì vậy máy cần cài Java.</p>`
    },
    {
      title: 'SparkSession: cửa ngõ vào Spark',
      html: `
<p>Mọi chương trình PySpark bắt đầu bằng việc tạo <code>SparkSession</code>. Ở chế độ <code>local[*]</code>, Spark chạy ngay trên máy bạn và dùng tất cả CPU core để mô phỏng một cluster.
Code viết ở chế độ local chạy được trên cluster thật mà không cần sửa logic.</p>
<pre data-lang="python">
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[*]")          # chạy local, dùng mọi CPU core
    .appName("hello-spark")      # tên ứng dụng, hiện trên Spark UI
    .getOrCreate()
)

print(spark.version)
</pre>
<div class="callout info"><b class="label">Spark UI</b>
Khi SparkSession đang chạy, mở <code>http://localhost:4040</code> để xem các job, stage, task. Đây là công cụ quan trọng nhất để hiểu và tối ưu Spark; ta sẽ dùng nó nhiều ở module 09.</div>`
    },
    {
      title: 'DataFrame đầu tiên',
      html: `
<p><b>DataFrame</b> là một bảng dữ liệu phân tán, có tên cột và kiểu dữ liệu, giống bảng trong Excel hay pandas nhưng có thể chứa hàng tỷ dòng trải trên nhiều máy.</p>
<pre data-lang="python">
people = spark.createDataFrame(
    [("An", 25), ("Bình", 17), ("Chi", 32)],
    "name string, age int",       # schema dạng DDL
)

people.printSchema()
people.show()

adults = people.filter(people.age >= 18)
print(adults.count())
</pre>
<pre data-lang="output">
root
 |-- name: string (nullable = true)
 |-- age: integer (nullable = true)

+----+---+
|name|age|
+----+---+
|  An| 25|
|Bình| 17|
| Chi| 32|
+----+---+

2
</pre>
<p>Để ý: dòng <code>people.filter(...)</code> chạy tức thì vì nó chưa làm gì cả, chỉ ghi lại "kế hoạch". Chỉ khi gọi <code>count()</code> hay <code>show()</code>, Spark mới thực sự tính toán.
Đây là <b>lazy evaluation</b>, ý tưởng cốt lõi bạn sẽ gặp lại ở module 03.</p>`
    },
    {
      title: 'Word count: "Hello World" của big data',
      html: `
<p>Đếm số lần xuất hiện của mỗi từ trong văn bản là bài toán kinh điển, vì nó cho thấy đủ các bước: đọc, tách, nhóm, đếm.</p>
<pre data-lang="python">
from pyspark.sql import functions as F

lines = spark.read.text("data/text/spark_intro.txt")   # mỗi dòng là một row, cột "value"

counts = (
    lines
    .select(F.explode(F.split(F.lower("value"), r"\\s+")).alias("word"))  # tách thành từng từ
    .filter(F.col("word") != "")
    .groupBy("word")
    .count()
    .orderBy(F.desc("count"))
)
counts.show(5)
</pre>
<ul>
  <li><code>F.split</code> tách chuỗi thành mảng; <code>F.explode</code> biến mỗi phần tử của mảng thành một dòng riêng.</li>
  <li><code>groupBy("word").count()</code> gom các dòng cùng từ và đếm.</li>
  <li><code>F</code> là module <code>pyspark.sql.functions</code>, chứa hàng trăm hàm xử lý cột. Quy ước import <code>F</code> rất phổ biến.</li>
</ul>
<div class="callout tip"><b class="label">Thử ngay</b>
Mở terminal trong thư mục <code>labs/</code>, chạy <code>pyspark</code> (shell tương tác, đã có sẵn biến <code>spark</code>) và gõ lại các ví dụ trên.</div>`
    }
  ],
  summary: [
    'Spark xử lý dữ liệu lớn bằng cách chia nhỏ và chạy song song trên nhiều máy (scale out).',
    'Spark nhanh hơn MapReduce chủ yếu nhờ giữ dữ liệu trung gian trong bộ nhớ.',
    '<code>SparkSession</code> là điểm bắt đầu; <code>local[*]</code> chạy Spark ngay trên máy bạn.',
    'DataFrame = bảng phân tán có schema. Transformation (filter, select...) thì lười; action (count, show...) mới chạy.'
  ],
  quiz: [
    {
      q: 'Lý do chính khiến Spark thường nhanh hơn Hadoop MapReduce với tác vụ nhiều bước là gì?',
      options: ['Spark viết bằng Python', 'Spark giữ dữ liệu trung gian trong bộ nhớ thay vì ghi xuống đĩa sau mỗi bước', 'Spark không cần nhiều máy', 'Spark nén dữ liệu tốt hơn'],
      answer: 1,
      explain: 'MapReduce ghi kết quả mỗi bước xuống HDFS; Spark giữ trong RAM khi có thể, tránh I/O đĩa tốn kém.'
    },
    {
      q: '"Scale out" nghĩa là gì?',
      options: ['Nâng cấp CPU và RAM cho một máy', 'Thêm nhiều máy và chia việc cho chúng', 'Giảm kích thước dữ liệu', 'Chuyển dữ liệu lên cloud'],
      answer: 1,
      explain: 'Scale out = mở rộng theo chiều ngang bằng nhiều máy. Scale up = mở rộng theo chiều dọc bằng máy mạnh hơn.'
    },
    {
      q: '<code>master("local[*]")</code> có ý nghĩa gì?',
      options: ['Kết nối tới cluster tên "local"', 'Chạy Spark trên máy hiện tại, dùng tất cả CPU core', 'Chỉ dùng 1 core', 'Chạy không cần Java'],
      answer: 1,
      explain: '<code>local[*]</code> = chạy local với số luồng bằng số core. <code>local[2]</code> = 2 luồng.'
    },
    {
      q: 'Đoạn code sau in ra gì?',
      code: 'df = spark.createDataFrame([(1,), (2,), (3,), (4,)], "x int")\nresult = df.filter(df.x > 2)\nprint(result.count())',
      options: ['4', '2', '<code>DataFrame[x: int]</code>', 'Lỗi vì chưa gọi show()'],
      answer: 1,
      explain: 'Hai giá trị 3 và 4 thoả <code>x > 2</code>; <code>count()</code> là action nên trả về số 2.'
    },
    {
      q: 'Thành phần nào của Spark dùng để xử lý dữ liệu đến liên tục theo thời gian thực?',
      options: ['MLlib', 'Spark SQL', 'Structured Streaming', 'GraphX'],
      answer: 2,
      explain: 'Structured Streaming xử lý luồng dữ liệu bằng chính API DataFrame (module 10).'
    },
    {
      q: 'Vì sao cần cài Java để chạy PySpark?',
      options: ['PySpark được viết hoàn toàn bằng Java', 'Engine Spark chạy trên JVM; Python chỉ điều khiển engine đó', 'Để chạy Spark UI', 'Không cần Java'],
      answer: 1,
      explain: 'Spark viết bằng Scala, chạy trên JVM. PySpark gửi lệnh từ Python tới JVM qua thư viện Py4J.'
    }
  ],
  exercises: [
    {
      id: '1.1', func: 'make_people_df', title: 'Tạo DataFrame có schema', level: 'easy',
      html: '<p>Nhận <code>rows</code> là list tuple <code>(name, age)</code>, trả về DataFrame có đúng 2 cột <code>name</code> (string) và <code>age</code> (int).</p>',
      hints: ['Schema có thể viết dạng chuỗi DDL: <code>"name string, age int"</code>.', 'Nếu không truyền schema, Spark suy ra <code>age</code> là <code>bigint</code> (long), sai yêu cầu.']
    },
    {
      id: '1.2', func: 'count_adults', title: 'Đếm người trưởng thành', level: 'easy',
      html: '<p>Trả về số dòng có <code>age &gt;= 18</code>, dưới dạng <code>int</code> của Python.</p>',
      hints: ['<code>df.filter(F.col("age") >= 18).count()</code>']
    },
    {
      id: '1.3', func: 'word_count', title: 'Word count bằng DataFrame', level: 'medium',
      html: '<p>Nhận list các dòng văn bản, trả về <code>dict</code> {từ: số lần}. Không phân biệt hoa thường, tách theo khoảng trắng, bỏ chuỗi rỗng.</p>',
      hints: ['Tạo DataFrame một cột: <code>spark.createDataFrame([(l,) for l in lines], "line string")</code>.',
        '<code>F.explode(F.split(F.lower("line"), r"\\s+"))</code> cho mỗi từ một dòng.',
        'Chuyển kết quả về dict: <code>{r["word"]: r["count"] for r in df.collect()}</code>.']
    }
  ]
});
