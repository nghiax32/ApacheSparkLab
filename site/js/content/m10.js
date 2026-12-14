SparkLab.registerModule({
  id: 'm10',
  order: 10,
  title: 'Structured Streaming',
  subtitle: 'Xử lý dữ liệu đến liên tục bằng chính DataFrame API: micro-batch, output mode, cửa sổ thời gian và watermark.',
  duration: '70 phút',
  level: 'Nâng cao',
  lab: 'm10_streaming',
  objectives: [
    'Hiểu mô hình <b>bảng không giới hạn</b> (unbounded table) và <b>micro-batch</b>.',
    'Viết query streaming: nguồn (source), biến đổi, đích (sink), trigger, checkpoint.',
    'Phân biệt <b>output mode</b>: append, update, complete.',
    'Gom nhóm theo <b>cửa sổ thời gian sự kiện</b> và xử lý dữ liệu đến trễ bằng <b>watermark</b>.'
  ],
  sections: [
    {
      title: 'Ý tưởng: luồng dữ liệu là một bảng không ngừng dài ra',
      html: `
<p>Structured Streaming coi luồng dữ liệu (log, sự kiện cảm biến, giao dịch...) như một <b>bảng mà các dòng mới liên tục được thêm vào</b>.
Bạn viết truy vấn như với DataFrame bình thường; Spark tự chạy truy vấn đó <b>tăng dần</b> trên dữ liệu mới, theo từng <b>micro-batch</b> (mặc định: ngay khi batch trước xong).</p>
<pre data-lang="python">
events = (spark.readStream
          .schema("sensor_id string, temperature double, event_time timestamp")   # bắt buộc với nguồn file
          .json("input/events/"))           # mỗi file mới thả vào thư mục = dữ liệu mới

hot = events.filter(F.col("temperature") > 35)   # API giống hệt DataFrame tĩnh

query = (hot.writeStream
         .format("console")                # đích: console, parquet, kafka, memory, foreachBatch...
         .outputMode("append")
         .option("checkpointLocation", "chk/hot")   # nơi lưu tiến độ để chạy tiếp sau khi dừng
         .trigger(processingTime="10 seconds")      # chạy micro-batch mỗi 10 giây
         .start())

query.awaitTermination()                   # chờ (Ctrl+C để dừng)
</pre>
<ul>
  <li><b>Source</b> phổ biến: Kafka, thư mục file, socket (chỉ để thử), <code>rate</code> (sinh dữ liệu giả).</li>
  <li><b>Checkpoint</b> lưu offset đã đọc và state, nhờ đó query khởi động lại không mất hay trùng dữ liệu (với source/sink hỗ trợ).</li>
  <li><b>Trigger</b>: mặc định (liên tục từng micro-batch), <code>processingTime</code>, hoặc <code>availableNow=True</code> (xử lý hết dữ liệu đang có rồi dừng, tiện cho job theo lịch và cho test).</li>
</ul>`
    },
    {
      title: 'Output mode',
      html: `
<table class="tbl">
  <tr><th>Mode</th><th>Mỗi micro-batch ghi ra</th><th>Dùng với</th></tr>
  <tr><td><code>append</code></td><td>Chỉ các dòng <b>mới, sẽ không thay đổi nữa</b></td><td>Lọc/biến đổi không aggregation; aggregation có watermark (dòng ra khi cửa sổ chốt)</td></tr>
  <tr><td><code>update</code></td><td>Các dòng <b>vừa thay đổi</b> trong batch này</td><td>Aggregation, khi đích hỗ trợ cập nhật (database, console)</td></tr>
  <tr><td><code>complete</code></td><td><b>Toàn bộ bảng kết quả</b> mỗi lần</td><td>Aggregation có kết quả nhỏ (dashboard tổng)</td></tr>
</table>
<p>Ví dụ đếm số sự kiện theo sensor: với <code>complete</code>, mỗi batch in lại toàn bộ bảng đếm; với <code>update</code>, chỉ in các sensor có số đếm vừa thay đổi.</p>`
    },
    {
      title: 'Event time và cửa sổ thời gian',
      html: `
<p>Có hai loại thời gian:</p>
<ul>
  <li><b>Event time</b>: lúc sự kiện thực sự xảy ra (ghi trong dữ liệu).</li>
  <li><b>Processing time</b>: lúc Spark nhận được sự kiện.</li>
</ul>
<p>Điện thoại mất sóng 10 phút rồi gửi bù dữ liệu: event time là 10 phút trước, processing time là bây giờ. Phân tích đúng phải theo <b>event time</b>.</p>
<pre data-lang="python">
stats = (events
         .groupBy(F.window("event_time", "10 minutes"), "sensor_id")      # tumbling window 10 phút
         .agg(F.avg("temperature").alias("avg_temp"), F.count("*").alias("n")))

# Sliding window: cửa sổ dài 10 phút, trượt mỗi 5 phút (một sự kiện thuộc 2 cửa sổ)
events.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "sensor_id").count()
</pre>
<p>Cột <code>window</code> là struct gồm <code>start</code> và <code>end</code>; lấy ra bằng <code>F.col("window.start")</code>.</p>`
    },
    {
      title: 'Dữ liệu trễ và watermark',
      html: `
<p>Để đón dữ liệu đến trễ, Spark phải giữ <b>state</b> (kết quả tạm) của các cửa sổ cũ. Nhưng không thể giữ mãi, vì bộ nhớ sẽ tăng vô hạn.
<b>Watermark</b> là lời hứa: "Tôi chấp nhận dữ liệu trễ tối đa X phút".</p>
<pre data-lang="python">
stats = (events
         .withWatermark("event_time", "15 minutes")      # watermark = max(event_time đã thấy) - 15 phút
         .groupBy(F.window("event_time", "10 minutes"), "sensor_id")
         .agg(F.avg("temperature").alias("avg_temp")))
</pre>
<ul>
  <li>Khi watermark vượt qua thời điểm kết thúc của một cửa sổ, cửa sổ đó được <b>chốt</b>: ở mode append, kết quả được ghi ra; state bị xoá.</li>
  <li>Sự kiện đến sau khi cửa sổ của nó đã chốt bị <b>bỏ qua</b>.</li>
  <li>Watermark lớn: chính xác hơn với dữ liệu trễ, nhưng tốn state và kết quả ra chậm hơn. Watermark nhỏ: ngược lại.</li>
</ul>
<div data-visual="streaming-window"></div>`
    },
    {
      title: 'Thử và test query streaming',
      html: `
<p>Đích <code>memory</code> kết hợp trigger <code>availableNow</code> rất tiện để thử nghiệm và viết test: query xử lý hết dữ liệu hiện có, dừng lại, và kết quả nằm trong một bảng tạm.</p>
<pre data-lang="python">
q = (stats.writeStream
     .format("memory").queryName("sensor_stats")   # kết quả vào bảng tạm "sensor_stats"
     .outputMode("complete")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()

spark.table("sensor_stats").orderBy("window").show(truncate=False)
</pre>
<p>Bài tập lớn 3 có script <code>simulate.py</code> thả dần file vào thư mục đầu vào để bạn xem query chạy liên tục với dữ liệu "thật".</p>
<div class="callout info"><b class="label">Đi xa hơn</b>
Trong thực tế, nguồn phổ biến nhất là <b>Apache Kafka</b> (<code>format("kafka")</code>), và đích thường là Delta Lake/Iceberg, database, hoặc Kafka. Với logic ghi phức tạp, dùng <code>foreachBatch</code> để xử lý mỗi micro-batch như một DataFrame tĩnh.</div>`
    }
  ],
  summary: [
    'Streaming = bảng không giới hạn; viết truy vấn như DataFrame, Spark chạy tăng dần theo micro-batch.',
    'Nguồn file cần schema; checkpoint giúp chạy tiếp an toàn.',
    'append / update / complete quyết định mỗi batch ghi ra những dòng nào.',
    'Gom theo <b>event time</b> với <code>F.window</code>; watermark giới hạn độ trễ chấp nhận và dọn state.'
  ],
  quiz: [
    {
      q: 'Vì sao nên gom nhóm theo <b>event time</b> thay vì processing time?',
      options: ['Event time nhanh hơn', 'Kết quả phản ánh đúng thời điểm sự kiện xảy ra, kể cả khi dữ liệu đến trễ', 'Processing time không có trong Spark', 'Không cần schema'],
      answer: 1,
      explain: 'Processing time phụ thuộc độ trễ mạng, hệ thống; event time phản ánh thực tế.'
    },
    {
      q: 'Output mode nào ghi <b>toàn bộ bảng kết quả</b> sau mỗi micro-batch?',
      options: ['append', 'update', 'complete', 'overwrite'],
      answer: 2,
      explain: 'complete ghi lại cả bảng; chỉ phù hợp khi kết quả nhỏ.'
    },
    {
      q: 'Watermark 10 phút; sự kiện mới nhất có event time 12:30. Cửa sổ [12:10, 12:20) có còn nhận sự kiện trễ không?',
      options: ['Còn, vì sự kiện trễ chưa quá 10 phút so với 12:20', 'Không: watermark là 12:20, đã chạm thời điểm kết thúc cửa sổ nên cửa sổ đã chốt', 'Còn nhận mãi mãi vì có checkpoint', 'Tuỳ số partition'],
      answer: 1,
      explain: 'Watermark = 12:30 − 10 phút = 12:20 ≥ thời điểm kết thúc cửa sổ, nên cửa sổ đã chốt và sự kiện trễ của nó bị bỏ.'
    },
    {
      q: 'Checkpoint location dùng để làm gì?',
      options: ['Lưu log lỗi', 'Lưu offset đã xử lý và state để khởi động lại không mất hay trùng dữ liệu', 'Lưu bản sao dữ liệu đầu vào', 'Tăng tốc shuffle'],
      answer: 1,
      explain: 'Checkpoint ghi lại tiến độ và state của query.'
    },
    {
      q: 'Trigger <code>availableNow=True</code> làm gì?',
      options: ['Chạy mãi mãi mỗi giây', 'Xử lý hết dữ liệu hiện có (có thể nhiều batch) rồi dừng', 'Chỉ xử lý 1 dòng', 'Tắt checkpoint'],
      answer: 1,
      explain: 'Tiện cho job chạy theo lịch và cho test.'
    },
    {
      q: 'Query chỉ <code>filter</code> (không aggregation) nên dùng output mode nào?',
      options: ['append', 'complete', 'update', 'Không cần output mode'],
      answer: 0,
      explain: 'Dòng đã lọc không thay đổi về sau nên append là tự nhiên; complete không được hỗ trợ khi không có aggregation.'
    }
  ],
  exercises: [
    {
      id: '10.1', func: 'event_schema', title: 'Schema sự kiện', level: 'easy',
      html: '<p>Trả về <code>StructType</code>: <code>sensor_id string, temperature double, event_time timestamp</code>.</p>',
      hints: ['<code>StructType([StructField("sensor_id", StringType()), ...])</code>']
    },
    {
      id: '10.2', func: 'alerts', title: 'Cảnh báo nhiệt độ', level: 'medium',
      html: '<p>Stream đọc JSON trong <code>input_dir</code>, giữ sự kiện <code>temperature &gt; threshold</code>, ghi vào memory sink (append, availableNow), trả về <code>spark.table(query_name)</code>.</p>',
      hints: ['<code>spark.readStream.schema(event_schema()).json(input_dir)</code>', 'Nhớ <code>query.awaitTermination()</code> trước khi đọc bảng kết quả.']
    },
    {
      id: '10.3', func: 'windowed_avg', title: 'Trung bình theo cửa sổ 10 phút', level: 'hard',
      html: '<p>Trung bình nhiệt độ mỗi sensor theo cửa sổ tumbling 10 phút. Cột: <code>window_start, sensor_id, avg_temp</code> (làm tròn 2), <code>n</code>. Mode complete.</p>',
      hints: ['<code>groupBy(F.window("event_time", "10 minutes"), "sensor_id")</code>', '<code>select(F.col("window.start").alias("window_start"), ...)</code>']
    }
  ]
});
