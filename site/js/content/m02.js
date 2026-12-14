SparkLab.registerModule({
  id: 'm02',
  order: 2,
  title: 'Kiến trúc Spark',
  subtitle: 'Driver, Executor, Cluster Manager; Job, Stage, Task và Partition: ai làm gì khi bạn chạy một chương trình Spark.',
  duration: '45 phút',
  level: 'Nhập môn',
  lab: 'm02_architecture',
  objectives: [
    'Giải thích vai trò của <b>Driver</b>, <b>Executor</b> và <b>Cluster Manager</b>.',
    'Phân biệt <b>Application → Job → Stage → Task</b>.',
    'Hiểu <b>partition</b> là đơn vị song song: 1 partition = 1 task.',
    'Xem và điều chỉnh số partition của dữ liệu.'
  ],
  sections: [
    {
      title: 'Ba nhân vật chính',
      html: `
<ul>
  <li><b>Driver</b>: tiến trình chạy chương trình của bạn (hàm main, nơi tạo <code>SparkSession</code>). Driver phân tích code, lập kế hoạch thực thi,
  chia việc thành các task và theo dõi tiến độ. Chỉ có <b>một</b> driver cho mỗi ứng dụng.</li>
  <li><b>Executor</b>: các tiến trình "công nhân" chạy trên các máy worker. Mỗi executor có một số <b>core</b> (mỗi core chạy 1 task tại một thời điểm) và bộ nhớ để xử lý và cache dữ liệu.</li>
  <li><b>Cluster Manager</b>: cấp phát tài nguyên (CPU, RAM) cho ứng dụng. Có thể là YARN (Hadoop), Kubernetes, Spark Standalone, hoặc không có gì ở chế độ local.</li>
</ul>
<div class="callout analogy"><b class="label">Ví dụ đời thường</b>
Driver là bếp trưởng đọc công thức và phân việc. Executor là các phụ bếp, mỗi người có vài cái bếp (core). Cluster manager là quản lý nhà hàng quyết định ca này có bao nhiêu phụ bếp.</div>
<div data-visual="architecture"></div>
<p>Ở chế độ <code>local[*]</code>, driver và executor nằm chung trong một tiến trình trên máy bạn, nhưng mô hình vẫn y hệt; vì vậy những gì bạn học ở local áp dụng được cho cluster thật.</p>`
    },
    {
      title: 'Partition: đơn vị của song song',
      html: `
<p>Spark chia dữ liệu thành các <b>partition</b>, mỗi partition là một phần dữ liệu nằm trọn trên một executor. Mỗi partition được xử lý bởi đúng một <b>task</b>.
Vì vậy số partition quyết định mức độ song song tối đa:</p>
<ul>
  <li>Quá <b>ít</b> partition (ví dụ 2 partition trên cluster 100 core) → 98 core ngồi chơi.</li>
  <li>Quá <b>nhiều</b> partition nhỏ xíu → tốn chi phí lập lịch cho hàng nghìn task tí hon.</li>
  <li>Quy tắc kinh nghiệm: mỗi partition khoảng <b>100-200 MB</b>, số partition bằng <b>2-4 lần</b> tổng số core.</li>
</ul>
<pre data-lang="python">
df = spark.range(0, 1_000_000)          # DataFrame có cột id từ 0 đến 999.999
print(df.rdd.getNumPartitions())        # ví dụ: 8 (bằng số core máy bạn)

df4 = df.repartition(4)                 # chia lại thành 4 partition
print(df4.rdd.getNumPartitions())       # 4

# Xem mỗi partition chứa bao nhiêu phần tử
rdd = spark.sparkContext.parallelize(range(10), 3)
print(rdd.glom().collect())             # [[0, 1, 2], [3, 4, 5], [6, 7, 8, 9]]
</pre>
<p>Khi đọc file, Spark tự chia partition dựa trên kích thước file (mặc định tối đa 128 MB mỗi partition, cấu hình qua <code>spark.sql.files.maxPartitionBytes</code>).</p>`
    },
    {
      title: 'Application, Job, Stage, Task',
      html: `
<table class="tbl">
  <tr><th>Khái niệm</th><th>Là gì</th><th>Sinh ra khi</th></tr>
  <tr><td><b>Application</b></td><td>Toàn bộ chương trình của bạn, có 1 driver và các executor</td><td>Tạo SparkSession</td></tr>
  <tr><td><b>Job</b></td><td>Toàn bộ công việc để trả lời một action</td><td>Mỗi lần gọi action: <code>count()</code>, <code>collect()</code>, <code>write</code>...</td></tr>
  <tr><td><b>Stage</b></td><td>Một đoạn của job chạy được mà không cần trao đổi dữ liệu giữa các máy</td><td>Job bị cắt tại mỗi điểm <b>shuffle</b> (module 04)</td></tr>
  <tr><td><b>Task</b></td><td>Đơn vị việc nhỏ nhất: 1 stage áp dụng lên 1 partition</td><td>Mỗi stage có số task = số partition</td></tr>
</table>
<pre data-lang="python">
df = spark.range(0, 100, numPartitions=4)
df.filter("id % 2 = 0").count()
# Action count() → 1 job.
# Job này có stage đọc + lọc + đếm cục bộ (4 task, mỗi task 1 partition),
# rồi một stage nhỏ gộp 4 kết quả đếm lại.
</pre>
<div class="callout tip"><b class="label">Thử ngay</b>
Chạy đoạn code trên trong <code>pyspark</code>, rồi mở <code>http://localhost:4040</code>, vào tab <b>Jobs</b> → bấm vào job → xem các stage và số task.</div>`
    },
    {
      title: 'Driver không phải là nơi chứa dữ liệu',
      html: `
<p>Một lỗi kinh điển của người mới: gọi <code>collect()</code> trên DataFrame lớn. <code>collect()</code> kéo <b>toàn bộ</b> dữ liệu từ mọi executor về bộ nhớ của driver.
Với dữ liệu hàng chục GB, driver sẽ hết bộ nhớ (<code>OutOfMemoryError</code>).</p>
<ul>
  <li>Muốn xem thử dữ liệu: dùng <code>show(20)</code>, <code>take(5)</code>, <code>limit(100)</code>.</li>
  <li>Muốn lưu kết quả lớn: dùng <code>df.write...</code> để executor ghi thẳng ra file, không đi qua driver.</li>
  <li>Chỉ <code>collect()</code> khi kết quả chắc chắn nhỏ (ví dụ đã groupBy thành vài chục dòng).</li>
</ul>`
    }
  ],
  summary: [
    'Driver lập kế hoạch và điều phối; executor thực thi task; cluster manager cấp tài nguyên.',
    'Action → Job → (cắt tại shuffle) Stage → (mỗi partition) Task.',
    'Số partition quyết định mức song song; xem bằng <code>df.rdd.getNumPartitions()</code>.',
    'Đừng <code>collect()</code> dữ liệu lớn về driver.'
  ],
  quiz: [
    {
      q: 'Thành phần nào chạy hàm main và tạo SparkSession?',
      options: ['Executor', 'Driver', 'Cluster Manager', 'Worker node'],
      answer: 1,
      explain: 'Driver chạy chương trình chính, lập kế hoạch và phân phối task.'
    },
    {
      q: 'Một stage áp dụng lên DataFrame có 8 partition sẽ có bao nhiêu task?',
      options: ['1', '4', '8', 'Bằng số executor'],
      answer: 2,
      explain: 'Mỗi task xử lý đúng 1 partition, nên số task = số partition = 8.'
    },
    {
      q: 'Điều gì tạo ra một <b>job</b> mới?',
      options: ['Gọi một transformation như filter()', 'Gọi một action như count()', 'Tạo SparkSession', 'Import pyspark'],
      answer: 1,
      explain: 'Mỗi action kích hoạt một job. Transformation chỉ ghi lại kế hoạch.'
    },
    {
      q: 'Cluster có 3 executor, mỗi executor 4 core. Tối đa bao nhiêu task chạy song song cùng lúc?',
      options: ['3', '4', '7', '12'],
      answer: 3,
      explain: '3 × 4 = 12 core, mỗi core chạy 1 task tại một thời điểm.'
    },
    {
      q: 'Đoạn code sau in ra gì?',
      code: 'rdd = sc.parallelize([1, 2, 3, 4, 5, 6], 3)\nprint(rdd.glom().collect())',
      options: ['[1, 2, 3, 4, 5, 6]', '[[1, 2], [3, 4], [5, 6]]', '[[1, 2, 3], [4, 5, 6]]', '3'],
      answer: 1,
      explain: '<code>glom()</code> gom mỗi partition thành một list; 6 phần tử chia đều vào 3 partition.'
    },
    {
      q: 'Bạn có DataFrame 50 GB và muốn lưu kết quả. Cách nào đúng?',
      options: ['<code>rows = df.collect()</code> rồi ghi file bằng Python', '<code>df.write.parquet("out/")</code>', '<code>df.show(1000000000)</code>', '<code>df.toPandas().to_csv(...)</code>'],
      answer: 1,
      explain: '<code>write</code> để các executor ghi song song, không kéo dữ liệu về driver. collect và toPandas đều kéo toàn bộ về driver.'
    }
  ],
  exercises: [
    {
      id: '2.1', func: 'num_partitions', title: 'Đếm số partition', level: 'easy',
      html: '<p>Trả về số partition của một DataFrame.</p>',
      hints: ['DataFrame có thuộc tính <code>.rdd</code>; RDD có phương thức <code>getNumPartitions()</code>.']
    },
    {
      id: '2.2', func: 'partition_sizes', title: 'Kích thước từng partition', level: 'easy',
      html: '<p>Chia <code>data</code> thành <code>n</code> partition bằng <code>sc.parallelize</code>, trả về list số phần tử của từng partition. Ví dụ <code>[1,2,3,4,5]</code> với n=2 → <code>[2, 3]</code>.</p>',
      hints: ['<code>glom()</code> biến mỗi partition thành một list.', 'Sau đó <code>map(len)</code> và <code>collect()</code>.']
    },
    {
      id: '2.3', func: 'rows_per_partition', title: 'Dòng nào nằm ở partition nào?', level: 'medium',
      html: '<p>Trả về dict <code>{partition_id: số dòng}</code> của DataFrame, dùng hàm <code>F.spark_partition_id()</code>.</p>',
      hints: ['<code>F.spark_partition_id()</code> trả về id partition chứa mỗi dòng.', 'groupBy theo cột đó rồi count.']
    }
  ]
});
