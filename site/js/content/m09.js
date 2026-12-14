SparkLab.registerModule({
  id: 'm09',
  order: 9,
  title: 'Tối ưu hiệu năng',
  subtitle: 'Đọc kế hoạch thực thi, dùng Spark UI, cache đúng lúc, điều chỉnh partition và xử lý lệch dữ liệu.',
  duration: '70 phút',
  level: 'Nâng cao',
  lab: 'm09_performance',
  objectives: [
    'Đọc kế hoạch thực thi bằng <code>explain()</code>; nhận ra <b>Exchange</b> (shuffle) và <b>pushdown</b>.',
    'Biết dùng <b>Spark UI</b> để tìm stage chậm và task bất thường.',
    'Chọn đúng giữa <code>repartition</code> và <code>coalesce</code>; khi nào nên <code>cache</code>.',
    'Nhận diện và xử lý <b>data skew</b> bằng salting và AQE.'
  ],
  sections: [
    {
      title: 'Quy trình tối ưu',
      html: `
<ol>
  <li><b>Đo trước</b>: đừng đoán. Xem Spark UI để biết stage nào chậm, task nào chậm.</li>
  <li><b>Đọc kế hoạch</b>: <code>explain()</code> cho biết Spark thực sự sẽ làm gì.</li>
  <li><b>Giảm dữ liệu sớm</b>: lọc sớm, chọn ít cột, dùng Parquet + phân vùng.</li>
  <li><b>Giảm shuffle</b>: broadcast bảng nhỏ, tránh sắp xếp toàn cục không cần thiết.</li>
  <li><b>Cân bằng</b>: số partition hợp lý, xử lý lệch dữ liệu.</li>
</ol>
<div class="callout info"><b class="label">Ưu tiên</b>
Phần lớn vấn đề hiệu năng đến từ: đọc quá nhiều dữ liệu, shuffle quá nhiều, hoặc một vài task quá lớn (skew). Hãy kiểm tra ba điều này trước khi chỉnh cấu hình bộ nhớ.</div>`
    },
    {
      title: 'Đọc kế hoạch với explain()',
      html: `
<pre data-lang="python">
q = (spark.read.parquet("output/p1_sales/enriched_orders")
     .filter(F.col("category") == "Sách")
     .groupBy("city").agg(F.sum("revenue").alias("revenue")))
q.explain()          # physical plan
q.explain("formatted")   # dễ đọc hơn, kèm chi tiết từng bước
</pre>
<pre data-lang="output">
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[city], functions=[sum(revenue)])
   +- Exchange hashpartitioning(city, 200)                  ← shuffle
      +- HashAggregate(keys=[city], functions=[partial_sum(revenue)])   ← gộp trước
         +- Project [city, revenue]
            +- Filter (isnotnull(category) AND (category = Sách))
               +- FileScan parquet [city,category,revenue]           ← chỉ 3 cột
                  PushedFilters: [IsNotNull(category), EqualTo(category,Sách)]   ← pushdown
</pre>
<p>Đọc từ <b>dưới lên</b>. Những điều cần tìm:</p>
<ul>
  <li><code>Exchange</code>: shuffle. Càng ít càng tốt.</li>
  <li><code>PushedFilters</code> và danh sách cột trong <code>FileScan</code>: Spark có đẩy điều kiện và chọn cột xuống tầng đọc file không.</li>
  <li><code>BroadcastHashJoin</code> hay <code>SortMergeJoin</code>.</li>
  <li><code>partial_sum</code> rồi <code>sum</code>: gộp hai pha (gộp cục bộ trước shuffle).</li>
</ul>`
    },
    {
      title: 'Spark UI',
      html: `
<p>Mở <code>http://localhost:4040</code> khi ứng dụng đang chạy. Các tab quan trọng:</p>
<ul>
  <li><b>Jobs / Stages</b>: thời gian từng stage; trong một stage, xem <b>Summary Metrics</b> của task: nếu <i>Max</i> lớn hơn <i>Median</i> rất nhiều → <b>skew</b>.</li>
  <li><b>Shuffle Read / Write</b>: bao nhiêu dữ liệu đi qua mạng.</li>
  <li><b>Spill (memory/disk)</b>: task không đủ bộ nhớ, phải tràn ra đĩa → tăng số partition hoặc bộ nhớ.</li>
  <li><b>SQL / DataFrame</b>: kế hoạch thực thi dạng đồ hoạ kèm số dòng thực tế mỗi bước.</li>
  <li><b>Storage</b>: các DataFrame đang được cache và dung lượng.</li>
</ul>`
    },
    {
      title: 'Partition: repartition và coalesce',
      html: `
<table class="tbl">
  <tr><th></th><th><code>repartition(n)</code> / <code>repartition("col")</code></th><th><code>coalesce(n)</code></th></tr>
  <tr><td>Shuffle</td><td>Có (full shuffle)</td><td>Không: gộp các partition sẵn có</td></tr>
  <tr><td>Tăng / giảm</td><td>Cả hai</td><td>Chỉ giảm</td></tr>
  <tr><td>Kích thước partition</td><td>Đều nhau</td><td>Có thể lệch</td></tr>
  <tr><td>Dùng khi</td><td>Cần tăng song song, hoặc chia theo cột trước khi ghi</td><td>Giảm số file nhỏ trước khi ghi</td></tr>
</table>
<pre data-lang="python">
spark.conf.set("spark.sql.shuffle.partitions", 64)   # số partition sau mỗi shuffle (mặc định 200)
spark.conf.set("spark.sql.adaptive.enabled", True)   # AQE: tự gộp partition nhỏ sau shuffle (mặc định bật từ 3.2)

big.repartition(200, "customer_id")   # chia lại theo khoá
result.coalesce(4).write.parquet("out/")   # ghi ra 4 file thay vì 200 file nhỏ
</pre>`
    },
    {
      title: 'Cache và persist',
      html: `
<p>Cache khi một DataFrame <b>được dùng lại nhiều lần</b> và <b>tốn kém để tính</b> (ví dụ sau join + làm sạch). Không cache những thứ chỉ dùng một lần.</p>
<pre data-lang="python">
from pyspark import StorageLevel

enriched = orders.join(customers, "customer_id").filter(...)
enriched.persist(StorageLevel.MEMORY_AND_DISK)   # cache() của DataFrame cũng dùng MEMORY_AND_DISK
enriched.count()        # action đầu tiên thực sự tính và lưu

report1 = enriched.groupBy("city").count()
report2 = enriched.groupBy("category").sum("revenue")
...
enriched.unpersist()    # giải phóng khi xong
</pre>
<div class="callout warn"><b class="label">Cache không miễn phí</b>
Cache chiếm bộ nhớ executor, có thể đẩy dữ liệu khác ra hoặc gây spill. Cache dữ liệu quá lớn đôi khi chậm hơn đọc lại từ Parquet.</div>`
    },
    {
      title: 'Data skew',
      html: `
<p><b>Lệch dữ liệu</b> xảy ra khi một vài key chiếm phần lớn dữ liệu (ví dụ một khách hàng doanh nghiệp có hàng triệu đơn, hay key null).
Sau shuffle, key đó dồn vào <b>một task</b>; cả stage phải chờ task đó.</p>
<div data-visual="skew"></div>
<h3>Cách xử lý</h3>
<ul>
  <li><b>Lọc key rác</b>: nhiều khi key nóng là null hoặc "unknown"; xử lý riêng hoặc loại bỏ.</li>
  <li><b>AQE skew join</b> (Spark 3+): <code>spark.sql.adaptive.skewJoin.enabled=true</code> tự tách partition lệch khi join.</li>
  <li><b>Broadcast</b> bảng nhỏ để tránh shuffle hoàn toàn.</li>
  <li><b>Salting</b>: thêm số ngẫu nhiên vào key để chia key nóng ra nhiều task, rồi gộp lại:</li>
</ul>
<pre data-lang="python">
N = 8
partial = (df.withColumn("salt", F.floor(F.rand() * N))
             .groupBy("key", "salt").agg(F.count("*").alias("cnt")))     # key nóng chia ra N task
result = partial.groupBy("key").agg(F.sum("cnt").alias("count"))         # gộp N phần lại
</pre>`
    },
    {
      title: 'Thêm vài mẹo',
      html: `
<ul>
  <li><b>Tránh UDF Python</b> khi có hàm dựng sẵn. Nếu bắt buộc, dùng <b>pandas UDF</b> (vectorized, qua Apache Arrow) nhanh hơn UDF thường nhiều lần.</li>
  <li><b>Tránh <code>collect()</code>, <code>toPandas()</code></b> trên dữ liệu lớn.</li>
  <li><b>Đừng gọi <code>count()</code> chỉ để debug</b> giữa pipeline: mỗi lần là một job chạy lại từ đầu.</li>
  <li><b>Chọn ít cột sớm</b>, đặc biệt trước join và trước cache.</li>
</ul>`
    }
  ],
  summary: [
    'Đo bằng Spark UI, hiểu bằng <code>explain()</code>, rồi mới tối ưu.',
    '<code>Exchange</code> = shuffle; <code>PushedFilters</code> = lọc tại tầng đọc file.',
    '<code>coalesce</code> giảm partition không shuffle; <code>repartition</code> có shuffle.',
    'Cache dữ liệu dùng lại nhiều lần; nhớ <code>unpersist</code>.',
    'Skew: một task quá dài. Xử lý bằng AQE, broadcast, hoặc salting.'
  ],
  quiz: [
    {
      q: 'Bạn muốn giảm từ 200 partition xuống 10 trước khi ghi file, tránh shuffle. Dùng gì?',
      options: ['<code>repartition(10)</code>', '<code>coalesce(10)</code>', '<code>spark.sql.shuffle.partitions=10</code>', '<code>cache()</code>'],
      answer: 1,
      explain: 'coalesce gộp các partition sẵn có, không shuffle.'
    },
    {
      q: 'Trên Spark UI, một stage có task median 2 giây nhưng max 9 phút. Nhiều khả năng là?',
      options: ['Thiếu executor', 'Data skew', 'Dùng quá nhiều cache', 'Mạng chậm đều'],
      answer: 1,
      explain: 'Một task xử lý lượng dữ liệu lớn bất thường: dấu hiệu kinh điển của skew.'
    },
    {
      q: 'Khi nào <code>cache()</code> có ích?',
      options: ['Luôn luôn', 'Khi DataFrame được dùng lại cho nhiều action và tốn kém để tính', 'Khi DataFrame chỉ dùng một lần', 'Khi dữ liệu lớn hơn bộ nhớ cluster nhiều lần'],
      answer: 1,
      explain: 'Cache tránh tính lại; dùng một lần thì chỉ tốn bộ nhớ.'
    },
    {
      q: 'Trong <code>explain()</code>, dòng <code>PushedFilters: [EqualTo(country,VN)]</code> nghĩa là?',
      options: ['Bộ lọc bị bỏ qua', 'Điều kiện được đẩy xuống tầng đọc file để bỏ qua dữ liệu không cần', 'Spark sẽ shuffle theo country', 'Dữ liệu bị cache'],
      answer: 1,
      explain: 'Predicate pushdown giúp Parquet bỏ qua các khối không thoả điều kiện.'
    },
    {
      q: 'Ý tưởng của salting là gì?',
      options: ['Mã hoá dữ liệu', 'Thêm thành phần ngẫu nhiên vào key để chia key nóng thành nhiều task, rồi gộp lại', 'Nén dữ liệu shuffle', 'Xoá key bị lệch'],
      answer: 1,
      explain: 'Salting phân tán key nóng ra nhiều partition, đổi lại cần một bước gộp nhỏ.'
    }
  ],
  exercises: [
    {
      id: '9.1', func: 'has_shuffle', title: 'Phát hiện shuffle trong kế hoạch', level: 'medium',
      html: '<p>Trả về <code>True</code> nếu physical plan của df có toán tử <code>Exchange</code>.</p>',
      hints: ['<code>df.explain()</code> in ra màn hình; bắt output bằng <code>contextlib.redirect_stdout(io.StringIO())</code>.', 'Kiểm tra <code>"Exchange" in text</code>.']
    },
    {
      id: '9.2', func: 'reduce_partitions', title: 'Giảm partition không shuffle', level: 'easy',
      html: '<p>Giảm số partition xuống n; test kiểm tra kế hoạch không có <code>Exchange</code>.</p>',
      hints: ['repartition luôn shuffle; coalesce thì không.']
    },
    {
      id: '9.3', func: 'salted_count', title: 'Đếm với salting', level: 'hard',
      html: '<p>Đếm số dòng theo key bằng hai bước: groupBy(key, salt) rồi groupBy(key). Trả về cột <code>key_col, count</code> (kiểu long) sắp theo key.</p>',
      hints: ['<code>F.floor(F.rand(seed=7) * buckets)</code> tạo salt.', 'Bước 2: <code>F.sum("partial_count").cast("long").alias("count")</code>.']
    }
  ]
});
