SparkLab.registerProject({
  id: 'p1',
  order: 1,
  short: 'BTL 1',
  title: 'Pipeline phân tích doanh số',
  subtitle: 'Batch ETL trên dữ liệu bán hàng: đọc, làm sạch, ghép bảng, tổng hợp, xếp hạng và ghi Parquet phân vùng.',
  duration: '3-4 giờ',
  modules: '05-09',
  skills: ['Schema', 'Làm sạch dữ liệu', 'Join', 'groupBy/agg', 'Window', 'Parquet'],
  intro: `
<h2>Bối cảnh</h2>
<p>Bạn là kỹ sư dữ liệu của một cửa hàng online. Bộ phận kinh doanh cần báo cáo: doanh thu theo tháng và danh mục, tăng trưởng so với tháng trước,
khách hàng chi tiêu nhiều nhất mỗi thành phố, và tỷ trọng doanh thu từng danh mục. Dữ liệu thô là 3 file CSV, có lẫn dữ liệu bẩn.</p>
<h2>Dữ liệu (<code>labs/data/sales/</code>)</h2>
<table class="tbl">
  <tr><th>File</th><th>Cột</th><th>Ghi chú</th></tr>
  <tr><td><code>orders.csv</code> (~5.000 dòng)</td><td>order_id, customer_id, product_id, quantity, discount, order_ts</td><td>Có đơn thiếu customer_id, quantity ≤ 0, và đơn bị trùng</td></tr>
  <tr><td><code>customers.csv</code> (200)</td><td>customer_id, name, city, signup_date</td><td></td></tr>
  <tr><td><code>products.csv</code> (21)</td><td>product_id, product_name, category, unit_price</td><td>Bảng rất nhỏ: ứng viên broadcast</td></tr>
</table>
<h2>Cách làm</h2>
<p>Mở <code>labs/projects/p1_sales/pipeline.py</code> và hoàn thành 7 hàm theo thứ tự. Mỗi hàm có docstring mô tả chính xác đầu vào và đầu ra. Kiểm tra:</p>
<pre data-lang="bash">
cd labs
pytest projects/p1_sales -v                 # kiểm tra từng bước
python -m projects.p1_sales.pipeline        # chạy toàn bộ trên dữ liệu mẫu, ghi ra labs/output/p1_sales
</pre>`,
  steps: [
    { id: 's1', func: 'load_data', title: 'Đọc dữ liệu với schema', html: '<p>Đọc 3 file CSV bằng schema tường minh (hằng <code>*_SCHEMA</code> có sẵn). Cột <code>order_ts</code> có dạng <code>yyyy-MM-dd HH:mm:ss</code>.</p>', hints: ['<code>.option("timestampFormat", "yyyy-MM-dd HH:mm:ss")</code>'] },
    { id: 's2', func: 'clean_orders', title: 'Làm sạch đơn hàng', html: '<p>Loại đơn thiếu khách hàng, quantity ≤ 0, và đơn trùng order_id.</p>', hints: ['<code>dropDuplicates(["order_id"])</code>'] },
    { id: 's3', func: 'enrich', title: 'Ghép bảng và tính doanh thu', html: '<p>Join với customers và products; thêm <code>month</code> (yyyy-MM) và <code>revenue = round(quantity × unit_price × (1 − discount), 2)</code>; chọn cột đúng thứ tự.</p>', hints: ['<code>F.broadcast(products)</code>', '<code>F.date_format("order_ts", "yyyy-MM")</code>'] },
    { id: 's4', func: 'monthly_category_revenue', title: 'Doanh thu theo tháng và danh mục', html: '<p>Cột <code>month, category, revenue, orders</code> (số đơn khác nhau).</p>', hints: ['<code>F.countDistinct("order_id")</code>'] },
    { id: 's5', func: 'revenue_growth', title: 'Tăng trưởng so với tháng trước', html: '<p>Dùng <code>lag</code> theo từng danh mục để có <code>prev_revenue</code> và <code>growth_pct</code>.</p>', hints: ['Window: <code>partitionBy("category").orderBy("month")</code>.'] },
    { id: 's6', func: 'top_customers_per_city', title: 'Top khách hàng mỗi thành phố', html: '<p>Tổng chi tiêu mỗi khách, xếp hạng trong từng thành phố bằng <code>row_number</code>, giữ top n.</p>', hints: ['Hoà doanh thu thì <code>customer_id</code> nhỏ hơn đứng trước: thêm cột thứ hai vào orderBy.'] },
    { id: 's7', func: 'category_share', title: 'Tỷ trọng danh mục', html: '<p>Doanh thu mỗi danh mục và % trên tổng.</p>', hints: ['Tổng toàn bảng: <code>F.sum("revenue").over(Window.partitionBy())</code>.'] }
  ],
  outro: `
<h2>Mở rộng (không bắt buộc)</h2>
<ul>
  <li>Ghi các đơn hàng bị loại ở bước làm sạch ra thư mục <code>quarantine/</code> kèm lý do.</li>
  <li>Tính <b>tỷ lệ khách quay lại</b>: khách có đơn trong ít nhất 2 tháng khác nhau.</li>
  <li>Mở Spark UI khi chạy pipeline: có bao nhiêu job? Stage nào có shuffle? <code>enrich</code> có dùng BroadcastHashJoin không?</li>
  <li>So sánh dung lượng <code>orders.csv</code> với thư mục Parquet đầu ra.</li>
</ul>
<h2>Tự đánh giá</h2>
<ul>
  <li>Tất cả test trong <code>projects/p1_sales</code> pass.</li>
  <li>Pipeline chạy trọn vẹn và ghi kết quả ra <code>labs/output/p1_sales</code>.</li>
  <li>Bạn giải thích được vì sao <code>enrich</code> được cache trong hàm <code>run</code>.</li>
</ul>`
});

SparkLab.registerProject({
  id: 'p2',
  order: 2,
  short: 'BTL 2',
  title: 'Phân tích log truy cập web',
  subtitle: 'Từ file log thô đến thống kê lỗi theo giờ, trang được truy cập nhiều nhất và phiên người dùng (sessionization).',
  duration: '3-4 giờ',
  modules: '05, 06, 08, 09',
  skills: ['Regex', 'Timestamp', 'Window lag', 'Sessionization', 'Tổng hợp có điều kiện'],
  intro: `
<h2>Bối cảnh</h2>
<p>Website gặp lỗi 5xx rải rác. Đội vận hành cần biết lỗi tập trung vào giờ nào, trang nào được truy cập nhiều nhất, và hành vi người dùng theo <b>phiên</b>
(một phiên là chuỗi request liên tiếp của cùng một IP, không cách nhau quá 30 phút).</p>
<h2>Dữ liệu (<code>labs/data/logs/access.log</code>, ~6.000 dòng)</h2>
<pre data-lang="text">
10.0.4.49 - - [01/Dec/2026:00:00:25 +0000] "GET /api/recommend HTTP/1.1" 200 23461
10.0.7.180 - - [01/Dec/2026:00:00:47 +0000] "GET /about HTTP/1.1" 200 43712
10.0.3.12 - - [01/Dec/2026:00:01:30 +0000] "GET /cart HTTP/1.1" 304 -
#### dòng log hỏng ####
</pre>
<p>Định dạng: IP, thời gian, phương thức, đường dẫn, mã trạng thái, số byte (<code>-</code> khi không có nội dung). Có lẫn vài dòng hỏng.</p>
<h2>Cách làm</h2>
<pre data-lang="bash">
cd labs
pytest projects/p2_logs -v
python -m projects.p2_logs.pipeline
</pre>`,
  steps: [
    { id: 's1', func: 'parse_logs', title: 'Tách trường bằng regex', html: '<p>Từ cột <code>value</code> (như <code>spark.read.text</code>), tách ra <code>ip, ts, method, path, status, bytes</code>; loại dòng không khớp mẫu.</p>', hints: ['<code>F.regexp_extract("value", LOG_PATTERN, i)</code> lấy nhóm thứ i.', '<code>F.to_timestamp(s, "dd/MMM/yyyy:HH:mm:ss Z")</code>', 'Dòng không khớp: <code>filter(F.col("value").rlike(LOG_PATTERN))</code>.'] },
    { id: 's2', func: 'status_summary', title: 'Phân bố mã trạng thái', html: '<p>Số request và % theo status.</p>' },
    { id: 's3', func: 'top_endpoints', title: 'Trang được truy cập nhiều nhất', html: '<p>Top n path theo số lượt.</p>' },
    { id: 's4', func: 'errors_by_hour', title: 'Lỗi server theo giờ', html: '<p>Mỗi giờ: tổng request, số lỗi 5xx, tỷ lệ lỗi.</p>', hints: ['<code>F.date_trunc("hour", "ts")</code>', 'Đếm có điều kiện: <code>F.sum(F.when(cond, 1).otherwise(0))</code>.'] },
    { id: 's5', func: 'sessionize', title: 'Gán phiên truy cập', html: '<p>Request bắt đầu phiên mới nếu là request đầu tiên của IP, hoặc cách request trước <b>hơn</b> 30 phút. <code>session_id = ip + "-" + số thứ tự phiên</code>.</p>', hints: ['Khoảng cách: <code>ts.cast("long") - lag(ts).cast("long")</code> (giây).', 'Cờ phiên mới (0/1), rồi tổng cộng dồn của cờ = số thứ tự phiên.'] },
    { id: 's6', func: 'session_stats', title: 'Thống kê phiên', html: '<p>Mỗi phiên: thời điểm bắt đầu, kết thúc, thời lượng (giây), số request.</p>' }
  ],
  outro: `
<h2>Mở rộng (không bắt buộc)</h2>
<ul>
  <li>Tìm các IP có tỷ lệ lỗi 404 cao bất thường (dấu hiệu dò quét).</li>
  <li>Tính "đường đi" phổ biến nhất trong phiên: cặp (trang trước, trang sau) bằng <code>lead</code>.</li>
  <li>Thay vì file tĩnh, đọc log dạng streaming từ thư mục và đếm lỗi theo cửa sổ 5 phút (kết hợp module 10).</li>
</ul>`
});

SparkLab.registerProject({
  id: 'p3',
  order: 3,
  short: 'BTL 3',
  title: 'Giám sát cảm biến thời gian thực',
  subtitle: 'Structured Streaming: đọc luồng sự kiện, loại dữ liệu lỗi, thống kê theo cửa sổ thời gian với watermark, và phát cảnh báo.',
  duration: '3 giờ',
  modules: '08, 10',
  skills: ['readStream', 'Watermark', 'Tumbling window', 'Output mode', 'Memory/console sink'],
  intro: `
<h2>Bối cảnh</h2>
<p>Một nhà kho có 5 cảm biến nhiệt độ gửi số liệu liên tục. Bạn cần một job streaming: tính nhiệt độ trung bình/cao nhất mỗi cảm biến theo cửa sổ 10 phút,
và phát cảnh báo ngay khi có số đo vượt ngưỡng. Cảm biến đôi khi gửi giá trị lỗi (-999, 999) và có sự kiện đến trễ.</p>
<h2>Dữ liệu (<code>labs/data/events/</code>)</h2>
<pre data-lang="text">
{"sensor_id": "sensor-3", "temperature": 29.4, "event_time": "2026-12-10T08:02:15"}
</pre>
<p>6 file, mỗi file là một "đợt" sự kiện. Script <code>simulate.py</code> thả lần lượt từng file vào thư mục đầu vào để mô phỏng dữ liệu đến dần.</p>
<h2>Cách làm</h2>
<pre data-lang="bash">
cd labs
pytest projects/p3_streaming -v

# Xem chạy "trực tiếp": mở 2 terminal trong thư mục labs/
python -m projects.p3_streaming.simulate --delay 8     # terminal 1
python -m projects.p3_streaming.pipeline               # terminal 2 (Ctrl+C để dừng)
</pre>`,
  steps: [
    { id: 's1', func: 'read_events', title: 'Đọc luồng sự kiện', html: '<p>Streaming DataFrame đọc JSON với <code>EVENT_SCHEMA</code>, tối đa 1 file mỗi micro-batch.</p>', hints: ['<code>.option("maxFilesPerTrigger", 1)</code>'] },
    { id: 's2', func: 'clean_events', title: 'Loại dữ liệu lỗi', html: '<p>Bỏ sự kiện thiếu sensor_id/event_time hoặc nhiệt độ ngoài khoảng [-50, 80].</p>', hints: ['<code>F.col("temperature").between(MIN_VALID_TEMP, MAX_VALID_TEMP)</code> (between đã loại null).'] },
    { id: 's3', func: 'window_stats', title: 'Thống kê theo cửa sổ', html: '<p>Watermark trên event_time, cửa sổ tumbling 10 phút, theo sensor: avg, max, count.</p>', hints: ['<code>withWatermark</code> phải gọi trước <code>groupBy</code>.'] },
    { id: 's4', func: 'anomalies', title: 'Phát hiện bất thường', html: '<p>Giữ sự kiện vượt ngưỡng, gắn mức <code>warning</code>/<code>critical</code>.</p>' }
  ],
  outro: `
<h2>Câu hỏi suy ngẫm</h2>
<ul>
  <li>Trong <code>run_live</code>, thống kê dùng output mode <code>update</code>. Nếu đổi sang <code>append</code>, khi nào một cửa sổ mới được in ra?</li>
  <li>Xoá thư mục checkpoint rồi chạy lại: điều gì xảy ra với các file đã xử lý?</li>
  <li>Giảm watermark xuống 1 phút: những sự kiện trễ nào bị bỏ?</li>
</ul>
<h2>Mở rộng (không bắt buộc)</h2>
<ul>
  <li>Ghi thống kê ra Parquet (mode append, cần watermark) thay vì console.</li>
  <li>Dùng <code>foreachBatch</code> để mỗi micro-batch ghi cảnh báo vào một file CSV riêng.</li>
  <li>Phát hiện cảm biến "im lặng": không gửi dữ liệu trong một cửa sổ (gợi ý: so sánh với danh sách sensor).</li>
</ul>`
});
