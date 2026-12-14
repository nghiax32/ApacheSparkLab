SparkLab.registerModule({
  id: 'm04',
  order: 4,
  title: 'Shuffle: Narrow và Wide',
  subtitle: 'Khi nào dữ liệu phải di chuyển giữa các máy, vì sao nó đắt, và cách giảm thiểu.',
  duration: '50 phút',
  level: 'Cơ bản',
  lab: 'm04_shuffle',
  objectives: [
    'Phân biệt <b>narrow transformation</b> và <b>wide transformation</b>.',
    'Hiểu <b>shuffle</b> là gì và vì sao nó là phần tốn kém nhất của một job.',
    'Biết shuffle tạo ra <b>ranh giới stage</b> và đọc được DAG đơn giản.',
    'Chọn <code>reduceByKey</code>/<code>aggregateByKey</code> thay cho <code>groupByKey</code>.'
  ],
  sections: [
    {
      title: 'Narrow và Wide transformation',
      html: `
<p>Hãy hỏi: <i>để tính một partition đầu ra, cần dữ liệu từ bao nhiêu partition đầu vào?</i></p>
<ul>
  <li><b>Narrow</b>: mỗi partition đầu ra chỉ cần <b>một</b> partition đầu vào. Ví dụ <code>map</code>, <code>filter</code>, <code>flatMap</code>.
  Mỗi executor tự làm trên dữ liệu của mình, không cần trao đổi với ai.</li>
  <li><b>Wide</b>: một partition đầu ra cần dữ liệu từ <b>nhiều</b> partition đầu vào. Ví dụ <code>groupByKey</code>, <code>reduceByKey</code>, <code>join</code>, <code>distinct</code>, <code>orderBy</code>, <code>repartition</code>.
  Dữ liệu phải được sắp xếp lại giữa các máy: đó là <b>shuffle</b>.</li>
</ul>
<div class="callout analogy"><b class="label">Ví dụ đời thường</b>
Mỗi lớp tự chấm bài của lớp mình là narrow. Muốn xếp hạng toàn trường theo từng môn, bài môn Toán của mọi lớp phải gom về một người: đó là shuffle.</div>`
    },
    {
      title: 'Shuffle hoạt động thế nào?',
      html: `
<p>Khi gặp một wide transformation, Spark:</p>
<ol>
  <li><b>Phía map</b>: mỗi task tính xem mỗi bản ghi thuộc về partition đích nào (thường là <code>hash(key) % số_partition</code>) và <b>ghi ra đĩa cục bộ</b> theo từng partition đích.</li>
  <li><b>Phía reduce</b>: mỗi task của stage sau <b>kéo qua mạng</b> phần dữ liệu thuộc về mình từ tất cả các task phía map.</li>
</ol>
<p>Shuffle tốn kém vì cùng lúc tốn <b>I/O đĩa</b>, <b>băng thông mạng</b>, và chi phí <b>serialize</b> dữ liệu. Đây thường là nút thắt hiệu năng số 1.</p>
<div data-visual="shuffle"></div>`
    },
    {
      title: 'Shuffle cắt job thành các stage',
      html: `
<p>Spark gộp mọi narrow transformation liên tiếp vào cùng một stage (chạy liền một mạch trong một task, gọi là <b>pipelining</b>).
Mỗi wide transformation bắt đầu một stage mới, vì stage sau phải chờ stage trước ghi xong dữ liệu shuffle.</p>
<pre data-lang="python">
(sc.textFile("logs.txt")                     # ┐
   .flatMap(lambda l: l.split())             # │ Stage 1 (narrow: chạy liền một mạch)
   .map(lambda w: (w, 1))                    # ┘
   .reduceByKey(lambda a, b: a + b)          # ── shuffle ──> Stage 2
   .filter(lambda kv: kv[1] > 10)            #   (vẫn Stage 2)
   .sortBy(lambda kv: -kv[1])                # ── shuffle ──> Stage 3
   .take(10))
</pre>
<p>Xem lineage và các ranh giới shuffle bằng <code>rdd.toDebugString()</code>; với DataFrame dùng <code>df.explain()</code> (tìm toán tử <code>Exchange</code>).</p>`
    },
    {
      title: 'groupByKey và reduceByKey',
      html: `
<p>Cả hai đều cho cùng kết quả khi tính tổng theo key, nhưng hiệu năng rất khác:</p>
<pre data-lang="python">
pairs = words.map(lambda w: (w, 1))

# Không nên: gửi MỌI cặp (w, 1) qua mạng, rồi mới cộng
pairs.groupByKey().mapValues(sum)

# Nên: cộng trước trong từng partition (map-side combine), chỉ gửi tổng cục bộ
pairs.reduceByKey(lambda a, b: a + b)
</pre>
<p><code>groupByKey</code> còn nguy hiểm vì toàn bộ value của một key phải nằm vừa trong bộ nhớ một task. Với key "nóng" có hàng trăm triệu value, task đó sẽ chết.</p>
<h3>aggregateByKey: khi kiểu kết quả khác kiểu value</h3>
<p>Muốn tính trung bình, bạn cần mang theo cả (tổng, số lượng):</p>
<pre data-lang="python">
scores = sc.parallelize([("an", 8), ("bình", 6), ("an", 10)])

sum_count = scores.aggregateByKey(
    (0, 0),                                    # giá trị khởi đầu cho mỗi key trong mỗi partition
    lambda acc, v: (acc[0] + v, acc[1] + 1),   # gộp 1 value vào accumulator (trong partition)
    lambda a, b: (a[0] + b[0], a[1] + b[1]),   # gộp 2 accumulator (sau shuffle)
)
sum_count.mapValues(lambda s: s[0] / s[1]).collect()   # [('an', 9.0), ('bình', 6.0)]
</pre>`
    },
    {
      title: 'Mẹo giảm shuffle',
      html: `
<ul>
  <li><b>Lọc sớm</b>: <code>filter</code> và <code>select</code> trước khi join hoặc groupBy để có ít dữ liệu shuffle hơn.</li>
  <li><b>Gộp trước</b>: dùng <code>reduceByKey</code>/<code>aggregateByKey</code>. DataFrame <code>groupBy().agg()</code> tự làm việc này (partial aggregation).</li>
  <li><b>Broadcast</b> bảng nhỏ khi join (module 07) để tránh shuffle bảng lớn.</li>
  <li>Điều chỉnh số partition sau shuffle của DataFrame bằng <code>spark.sql.shuffle.partitions</code> (mặc định 200; AQE ở Spark 3+ có thể tự gộp bớt).</li>
</ul>`
    }
  ],
  summary: [
    'Narrow: không cần dữ liệu của partition khác. Wide: cần, nên sinh ra shuffle.',
    'Shuffle = ghi đĩa + gửi qua mạng; là ranh giới giữa các stage.',
    'Ưu tiên <code>reduceByKey</code>/<code>aggregateByKey</code> hơn <code>groupByKey</code>.',
    'Lọc sớm, gộp sớm, broadcast bảng nhỏ để giảm shuffle.'
  ],
  quiz: [
    {
      q: 'Transformation nào là <b>narrow</b>?',
      options: ['<code>groupByKey</code>', '<code>filter</code>', '<code>join</code>', '<code>distinct</code>'],
      answer: 1,
      explain: 'filter xử lý từng phần tử trong partition của nó, không cần dữ liệu từ partition khác.'
    },
    {
      q: 'Chuỗi sau tạo bao nhiêu stage?',
      code: 'rdd.map(f).filter(g).reduceByKey(h).map(k).collect()',
      options: ['1', '2', '3', '4'],
      answer: 1,
      explain: 'Chỉ reduceByKey là wide, nên có 1 ranh giới: stage 1 (map, filter) và stage 2 (reduce, map).'
    },
    {
      q: 'Vì sao <code>reduceByKey</code> thường nhanh hơn <code>groupByKey</code> khi tính tổng?',
      options: ['Nó không cần shuffle', 'Nó gộp trước trong từng partition nên shuffle ít dữ liệu hơn', 'Nó chạy trên driver', 'Nó dùng GPU'],
      answer: 1,
      explain: 'reduceByKey vẫn shuffle, nhưng chỉ gửi kết quả gộp cục bộ thay vì mọi bản ghi.'
    },
    {
      q: 'Trong shuffle, bản ghi được gửi tới partition nào (mặc định)?',
      options: ['Ngẫu nhiên', 'Partition có ít dữ liệu nhất', '<code>hash(key) % số_partition</code>', 'Luôn partition 0'],
      answer: 2,
      explain: 'HashPartitioner bảo đảm mọi bản ghi cùng key về cùng một partition.'
    },
    {
      q: 'Kết quả của đoạn code?',
      code: 'sc.parallelize([("a", 1), ("b", 2), ("a", 3)]) \\\n  .reduceByKey(lambda x, y: x + y) \\\n  .sortByKey().collect()',
      options: ["[('a', 4), ('b', 2)]", "[('a', [1, 3]), ('b', [2])]", "[('a', 1), ('a', 3), ('b', 2)]", "6"],
      answer: 0,
      explain: 'Cộng theo key: a = 1 + 3 = 4, b = 2; sortByKey sắp theo key.'
    },
    {
      q: 'Trong <code>df.explain()</code>, toán tử nào cho biết có shuffle?',
      options: ['<code>Filter</code>', '<code>Project</code>', '<code>Exchange</code>', '<code>Scan</code>'],
      answer: 2,
      explain: 'Exchange là shuffle (trao đổi dữ liệu giữa các partition).'
    }
  ],
  exercises: [
    {
      id: '4.1', func: 'stages_needed', title: 'Đếm stage', level: 'easy',
      html: '<p>Bài Python thuần: cho danh sách tên transformation, trả về số stage. Mỗi wide transformation (có trong <code>WIDE_OPS</code>) thêm một stage.</p>',
      hints: ['Số stage = 1 + số wide transformation.']
    },
    {
      id: '4.2', func: 'avg_by_key', title: 'Trung bình theo key không dùng groupByKey', level: 'medium',
      html: '<p>Tính trung bình value theo key. Trả về dict <code>{key: float}</code>.</p>',
      hints: ['<code>mapValues(lambda v: (v, 1))</code> biến mỗi value thành (tổng, đếm).', '<code>reduceByKey</code> cộng từng thành phần, cuối cùng chia.']
    },
    {
      id: '4.3', func: 'top_n_per_key', title: 'Top N mỗi key', level: 'hard',
      html: '<p>Với mỗi key, lấy n value lớn nhất (giảm dần). Mỗi partition chỉ được giữ tối đa n giá trị/key trước khi shuffle.</p>',
      hints: ['<code>aggregateByKey([], seq, comb)</code> với accumulator là list.', 'seq: thêm v vào list, sắp xếp giảm dần, cắt còn n.', 'comb: nối 2 list, sắp xếp, cắt còn n.']
    }
  ]
});
