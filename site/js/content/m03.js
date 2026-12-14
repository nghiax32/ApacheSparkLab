SparkLab.registerModule({
  id: 'm03',
  order: 3,
  title: 'RDD, Transformation và Action',
  subtitle: 'Nền móng của Spark: tập dữ liệu phân tán bất biến, đánh giá lười, và lineage giúp Spark tự phục hồi.',
  duration: '60 phút',
  level: 'Cơ bản',
  lab: 'm03_rdd',
  objectives: [
    'Hiểu RDD là gì và 3 tính chất: <b>phân tán, bất biến, có khả năng phục hồi</b>.',
    'Phân biệt <b>transformation</b> (lười) và <b>action</b> (kích hoạt tính toán).',
    'Dùng thành thạo <code>map</code>, <code>filter</code>, <code>flatMap</code>, <code>reduce</code>, <code>reduceByKey</code>.',
    'Hiểu <b>lineage</b> và vì sao <code>cache()</code> quan trọng khi dùng lại dữ liệu.'
  ],
  sections: [
    {
      title: 'RDD là gì?',
      html: `
<p><b>RDD</b> (Resilient Distributed Dataset) là cấu trúc dữ liệu gốc của Spark: một tập phần tử</p>
<ul>
  <li><b>Distributed</b>: chia thành nhiều partition nằm trên nhiều executor;</li>
  <li><b>Immutable</b> (bất biến): không sửa được; mỗi phép biến đổi tạo ra một RDD <i>mới</i>;</li>
  <li><b>Resilient</b> (phục hồi được): Spark nhớ <i>cách</i> tạo ra mỗi RDD (lineage), nên nếu một partition bị mất do máy hỏng, Spark tính lại đúng partition đó.</li>
</ul>
<pre data-lang="python">
sc = spark.sparkContext                        # SparkContext: cửa ngõ của RDD API

nums = sc.parallelize([1, 2, 3, 4, 5, 6], 3)   # từ list Python, 3 partition
lines = sc.textFile("data/text/spark_intro.txt")  # từ file, mỗi dòng là 1 phần tử
</pre>
<div class="callout info"><b class="label">RDD hay DataFrame?</b>
Ngày nay bạn sẽ dùng <b>DataFrame</b> (module 05) cho hầu hết công việc vì nó được tối ưu tự động. Nhưng DataFrame được xây trên RDD,
và các khái niệm partition, lazy evaluation, shuffle học qua RDD sẽ giúp bạn hiểu DataFrame chạy thế nào bên dưới.</div>`
    },
    {
      title: 'Transformation và Action',
      html: `
<table class="tbl">
  <tr><th>Transformation (lười, trả về RDD mới)</th><th>Action (chạy thật, trả kết quả)</th></tr>
  <tr><td><code>map(f)</code>: áp f lên từng phần tử</td><td><code>collect()</code>: lấy toàn bộ về driver</td></tr>
  <tr><td><code>filter(f)</code>: giữ phần tử f trả về True</td><td><code>count()</code>: đếm số phần tử</td></tr>
  <tr><td><code>flatMap(f)</code>: f trả về list, "trải phẳng" kết quả</td><td><code>take(n)</code>: lấy n phần tử đầu</td></tr>
  <tr><td><code>distinct()</code>, <code>union(other)</code></td><td><code>reduce(f)</code>: gộp tất cả bằng f</td></tr>
  <tr><td><code>reduceByKey(f)</code>, <code>groupByKey()</code>, <code>sortBy(f)</code></td><td><code>saveAsTextFile(path)</code>, <code>foreach(f)</code></td></tr>
</table>
<p>Transformation <b>không chạy ngay</b>. Spark chỉ ghi lại "công thức" (lineage). Khi gặp action, Spark mới nhìn toàn bộ chuỗi biến đổi, lập kế hoạch tối ưu rồi chạy.</p>
<div data-visual="rdd-pipeline"></div>
<p>Vì sao lười lại tốt? Vì khi thấy toàn bộ chuỗi, Spark có thể <b>gộp các bước</b> (map rồi filter được chạy liền trong một lượt duyệt, không tạo dữ liệu trung gian),
và chỉ tính những gì thực sự cần (ví dụ <code>take(1)</code> có thể chỉ cần đọc partition đầu tiên).</p>`
    },
    {
      title: 'map, filter, flatMap',
      html: `
<pre data-lang="python">
nums = sc.parallelize([1, 2, 3, 4, 5, 6])

nums.map(lambda x: x * 10).collect()          # [10, 20, 30, 40, 50, 60]
nums.filter(lambda x: x % 2 == 0).collect()   # [2, 4, 6]

lines = sc.parallelize(["xin chào spark", "spark nhanh"])
lines.map(lambda s: s.split()).collect()       # [['xin', 'chào', 'spark'], ['spark', 'nhanh']]
lines.flatMap(lambda s: s.split()).collect()   # ['xin', 'chào', 'spark', 'spark', 'nhanh']
</pre>
<p>Khác biệt giữa <code>map</code> và <code>flatMap</code>: map luôn cho ra đúng 1 phần tử cho mỗi phần tử đầu vào; flatMap cho ra 0, 1 hoặc nhiều phần tử.</p>`
    },
    {
      title: 'Cặp key-value và reduceByKey',
      html: `
<p>Rất nhiều bài toán xoay quanh "nhóm theo khoá rồi tổng hợp". RDD có các phép dành riêng cho RDD gồm các cặp <code>(key, value)</code>:</p>
<pre data-lang="python">
words = sc.parallelize(["spark", "là", "spark", "nhanh", "là"])

pairs = words.map(lambda w: (w, 1))             # [('spark', 1), ('là', 1), ...]
counts = pairs.reduceByKey(lambda a, b: a + b)  # cộng các value cùng key
print(sorted(counts.collect()))
# [('là', 2), ('nhanh', 1), ('spark', 2)]
</pre>
<p>Hàm truyền vào <code>reduce</code>/<code>reduceByKey</code> phải có tính <b>giao hoán</b> và <b>kết hợp</b> (như cộng, max, min),
vì Spark gộp từng phần trong mỗi partition trước, rồi mới gộp các phần lại, theo thứ tự không xác định.</p>
<div class="callout warn"><b class="label">Cẩn thận</b>
<code>reduce(lambda a, b: a - b)</code> cho kết quả khác nhau tuỳ cách chia partition, vì phép trừ không giao hoán, không kết hợp.</div>`
    },
    {
      title: 'Lineage và cache',
      html: `
<p>Mỗi action chạy lại <b>toàn bộ lineage từ đầu</b>. Nếu bạn dùng cùng một RDD/DataFrame cho nhiều action, hãy <code>cache()</code> nó:</p>
<pre data-lang="python">
cleaned = lines.flatMap(lambda s: s.split()).filter(lambda w: len(w) > 2)
cleaned.cache()             # đánh dấu: lần đầu tính xong thì giữ trong bộ nhớ executor

print(cleaned.count())      # job 1: tính cleaned và lưu cache
print(cleaned.take(5))      # job 2: đọc từ cache, không tính lại flatMap/filter
cleaned.unpersist()         # giải phóng khi không cần nữa
</pre>
<p><code>cache()</code> cũng là transformation lười: nó chỉ có hiệu lực từ action đầu tiên. Xem lại minh hoạ phía trên và bật ô "cache()" để thấy sự khác biệt.</p>`
    }
  ],
  summary: [
    'RDD: phân tán, bất biến, phục hồi được nhờ lineage.',
    'Transformation lười (map, filter, flatMap, reduceByKey...); action mới chạy (collect, count, reduce...).',
    'Mỗi action chạy lại lineage từ đầu; dùng <code>cache()</code> khi tái sử dụng dữ liệu.',
    'Hàm cho reduce phải giao hoán và kết hợp.'
  ],
  quiz: [
    {
      q: 'Đoạn code sau in ra gì?',
      code: 'rdd = sc.parallelize([1, 2, 3, 4])\nresult = rdd.map(lambda x: x * 2).filter(lambda x: x > 4)\nprint(result.collect())',
      options: ['[2, 4, 6, 8]', '[6, 8]', '[3, 4]', 'PythonRDD[...]'],
      answer: 1,
      explain: 'map → [2, 4, 6, 8], filter x &gt; 4 → [6, 8].'
    },
    {
      q: 'Sau khi chạy dòng <code>x = rdd.map(f)</code>, điều gì đã xảy ra?',
      options: ['f đã chạy trên mọi phần tử', 'Spark chỉ ghi nhận phép biến đổi vào lineage, chưa chạy f', 'Dữ liệu đã được gửi về driver', 'Một job đã được tạo'],
      answer: 1,
      explain: 'map là transformation: lười, chỉ ghi lại kế hoạch.'
    },
    {
      q: '<code>sc.parallelize(["a b", "c"]).flatMap(lambda s: s.split()).count()</code> trả về?',
      options: ['2', '3', '1', '["a", "b", "c"]'],
      answer: 1,
      explain: 'flatMap trải phẳng thành ["a", "b", "c"] nên có 3 phần tử.'
    },
    {
      q: 'Hàm nào <b>không</b> an toàn khi dùng với <code>reduce</code>?',
      options: ['<code>lambda a, b: a + b</code>', '<code>lambda a, b: max(a, b)</code>', '<code>lambda a, b: a - b</code>', '<code>lambda a, b: a * b</code>'],
      answer: 2,
      explain: 'Phép trừ không giao hoán và không kết hợp, kết quả phụ thuộc cách chia partition.'
    },
    {
      q: 'Bạn gọi <code>count()</code> rồi <code>collect()</code> trên cùng một RDD không cache. Spark tính lineage bao nhiêu lần?',
      options: ['1 lần', '2 lần', '0 lần', 'Tuỳ số partition'],
      answer: 1,
      explain: 'Mỗi action chạy một job và tính lại lineage từ đầu, trừ khi RDD được cache.'
    },
    {
      q: 'Nhờ đâu Spark khôi phục được partition bị mất khi một executor chết?',
      options: ['Mỗi partition được sao lưu 3 bản', 'Lineage: Spark biết cách tính lại partition từ dữ liệu nguồn', 'Driver giữ bản sao mọi dữ liệu', 'Không khôi phục được'],
      answer: 1,
      explain: 'Đó là chữ "Resilient" trong RDD: lineage cho phép tính lại đúng phần bị mất.'
    }
  ],
  exercises: [
    {
      id: '3.1', func: 'squares_of_evens', title: 'Bình phương các số chẵn', level: 'easy',
      html: '<p>Lọc số chẵn, bình phương, trả về list đã sắp xếp tăng dần. <code>[1, 2, 3, 4]</code> → <code>[4, 16]</code>.</p>',
      hints: ['<code>sc.parallelize(nums).filter(...).map(...).collect()</code>', 'Thứ tự kết quả của collect phụ thuộc partition; dùng <code>sorted()</code> cho chắc.']
    },
    {
      id: '3.2', func: 'word_count_rdd', title: 'Word count bằng RDD', level: 'medium',
      html: '<p>Đếm từ bằng RDD API. Từ = chuỗi ký tự chữ/số liên tiếp, tìm bằng <code>re.findall(r"\\w+", line.lower())</code>. Trả về dict.</p>',
      hints: ['flatMap mỗi dòng thành list từ.', 'map thành <code>(w, 1)</code>, rồi <code>reduceByKey</code>.', '<code>dict(rdd.collect())</code> chuyển list cặp thành dict.']
    },
    {
      id: '3.3', func: 'char_stats', title: 'Tổng ký tự và từ dài nhất', level: 'medium',
      html: '<p>Trả về tuple <code>(tổng số ký tự, từ dài nhất)</code>. Nếu nhiều từ dài bằng nhau, chọn từ đứng trước theo alphabet. Không collect toàn bộ dữ liệu.</p>',
      hints: ['Tổng: <code>rdd.map(len).reduce(lambda a, b: a + b)</code>.', 'Hàm chọn từ dài hơn phải giao hoán: khi bằng độ dài, trả về <code>min(a, b)</code> thay vì luôn trả về a.']
    }
  ]
});
