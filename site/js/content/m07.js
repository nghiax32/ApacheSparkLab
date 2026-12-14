SparkLab.registerModule({
  id: 'm07',
  order: 7,
  title: 'Join',
  subtitle: 'Kết hợp nhiều bảng: các kiểu join, cách Spark thực thi join, và broadcast join.',
  duration: '55 phút',
  level: 'Trung cấp',
  lab: 'm07_joins',
  objectives: [
    'Dùng các kiểu join: <b>inner, left, right, full, left_semi, left_anti</b>.',
    'Tránh các lỗi hay gặp: cột trùng tên, khoá null, nhân bản dòng.',
    'Hiểu Spark thực thi join bằng <b>sort-merge join</b> (shuffle) hoặc <b>broadcast hash join</b>.',
    'Biết khi nào nên <code>F.broadcast()</code> và kiểm tra bằng <code>explain()</code>.'
  ],
  sections: [
    {
      title: 'Cú pháp join',
      html: `
<pre data-lang="python">
customers = spark.read.csv("data/sales/customers.csv", header=True, inferSchema=True)
orders    = spark.read.csv("data/sales/orders.csv", header=True, inferSchema=True)

# Cách 1: khoá cùng tên → truyền tên cột (kết quả chỉ có MỘT cột customer_id)
orders.join(customers, "customer_id", "inner")
orders.join(customers, ["customer_id"], "left")       # nhiều khoá: list tên cột

# Cách 2: điều kiện tuỳ ý (kết quả có HAI cột customer_id, cần xử lý trùng tên)
o, c = orders.alias("o"), customers.alias("c")
o.join(c, F.col("o.customer_id") == F.col("c.customer_id"), "left") \\
 .select("o.order_id", "c.name")
</pre>
<p>Tham số thứ ba (<code>how</code>) mặc định là <code>"inner"</code>.</p>`
    },
    {
      title: 'Các kiểu join',
      html: `
<div data-visual="joins"></div>
<table class="tbl">
  <tr><th>how</th><th>Giữ lại</th><th>Dùng khi</th></tr>
  <tr><td><code>inner</code></td><td>Cặp khớp ở cả hai bên</td><td>Chỉ quan tâm dữ liệu đầy đủ hai phía</td></tr>
  <tr><td><code>left</code></td><td>Mọi dòng bên trái</td><td>Bổ sung thông tin, không muốn mất dòng gốc</td></tr>
  <tr><td><code>right</code></td><td>Mọi dòng bên phải</td><td>Ít dùng; thường đổi chỗ và dùng left</td></tr>
  <tr><td><code>full</code></td><td>Mọi dòng của cả hai</td><td>Đối soát hai nguồn dữ liệu</td></tr>
  <tr><td><code>left_semi</code></td><td>Dòng trái có khớp (chỉ cột trái)</td><td>Lọc "tồn tại trong bảng kia"</td></tr>
  <tr><td><code>left_anti</code></td><td>Dòng trái không khớp</td><td>Tìm "chưa có", "bị thiếu"</td></tr>
</table>`
    },
    {
      title: 'Bẫy thường gặp',
      html: `
<ul>
  <li><b>Nhân bản dòng</b>: nếu khoá không duy nhất ở cả hai bên, mỗi cặp khớp tạo một dòng. 1.000 dòng × 1.000 dòng cùng khoá = 1 triệu dòng! Kiểm tra tính duy nhất của khoá trước khi join.</li>
  <li><b>Khoá null không bao giờ khớp</b>: <code>null == null</code> không phải True. Dùng <code>eqNullSafe</code> (toán tử <code>&lt;=&gt;</code> trong SQL) nếu thật sự muốn null khớp null.</li>
  <li><b>Cột trùng tên</b> khi join bằng điều kiện: dùng <code>alias</code> hoặc đổi tên trước, nếu không sẽ gặp lỗi "ambiguous column".</li>
  <li><b>Kiểu khoá khác nhau</b> (string vs int): Spark sẽ ép kiểu ngầm, có thể chậm hoặc sai. Chuẩn hoá kiểu trước khi join.</li>
</ul>`
    },
    {
      title: 'Spark thực thi join thế nào?',
      html: `
<p>Để ghép hai dòng cùng khoá, chúng phải nằm trên <b>cùng một executor</b>. Spark có hai chiến lược chính:</p>
<h3>Sort-merge join (mặc định cho hai bảng lớn)</h3>
<p>Shuffle <b>cả hai bảng</b> theo khoá (cùng <code>hash(key)</code> → cùng partition), sắp xếp mỗi partition theo khoá, rồi duyệt song song để ghép. Chạy được với dữ liệu cực lớn nhưng tốn shuffle.</p>
<h3>Broadcast hash join (một bảng nhỏ)</h3>
<p>Gửi <b>toàn bộ bảng nhỏ</b> tới mọi executor, mỗi executor dựng bảng băm trong bộ nhớ rồi ghép với partition bảng lớn tại chỗ. <b>Bảng lớn không phải di chuyển</b>, không shuffle.</p>
<pre data-lang="python">
from pyspark.sql import functions as F

result = orders.join(F.broadcast(products), "product_id")   # gợi ý broadcast bảng products
result.explain()
</pre>
<pre data-lang="output">
== Physical Plan ==
*(2) Project [...]
+- *(2) BroadcastHashJoin [product_id], [product_id], Inner, BuildRight
   :- *(2) Filter isnotnull(product_id)
   :  +- FileScan csv [...]
   +- BroadcastExchange HashedRelationBroadcastMode(...)
      +- *(1) Filter isnotnull(product_id)
         +- FileScan csv [...]
</pre>
<p>Spark tự broadcast khi ước lượng bảng nhỏ hơn <code>spark.sql.autoBroadcastJoinThreshold</code> (mặc định 10 MB). Với AQE (Spark 3+), Spark còn có thể đổi sang broadcast <i>trong lúc chạy</i> khi phát hiện một bên thực tế nhỏ.</p>
<div class="callout warn"><b class="label">Đừng broadcast bảng lớn</b>
Bảng broadcast phải vừa bộ nhớ driver (nơi thu thập nó) và của từng executor. Broadcast một bảng vài GB có thể làm sập job.</div>`
    }
  ],
  summary: [
    '<code>df1.join(df2, "key", how)</code>; nối bằng tên cột để tránh cột trùng.',
    '<code>left_anti</code> tìm dòng không khớp; <code>left_semi</code> lọc dòng có khớp.',
    'Coi chừng khoá trùng (nhân bản dòng) và khoá null (không khớp).',
    'Sort-merge join shuffle cả hai bảng; broadcast join chỉ sao chép bảng nhỏ. Kiểm tra bằng <code>explain()</code>.'
  ],
  quiz: [
    {
      q: 'Muốn tìm khách hàng <b>chưa từng</b> đặt hàng, dùng kiểu join nào?',
      options: ['inner', 'left_semi', 'left_anti', 'full'],
      answer: 2,
      explain: 'left_anti giữ dòng bên trái không có dòng khớp bên phải.'
    },
    {
      q: 'Bảng A có 3 dòng với key=1, bảng B có 4 dòng với key=1. Inner join theo key cho bao nhiêu dòng?',
      options: ['3', '4', '7', '12'],
      answer: 3,
      explain: 'Mỗi cặp khớp sinh một dòng: 3 × 4 = 12.'
    },
    {
      q: 'Lợi ích chính của broadcast join là gì?',
      options: ['Không cần bộ nhớ', 'Bảng lớn không phải shuffle', 'Hỗ trợ full outer join tốt hơn', 'Join được hai bảng lớn bất kỳ'],
      answer: 1,
      explain: 'Chỉ bảng nhỏ được gửi đi; bảng lớn ở yên tại chỗ.'
    },
    {
      q: 'Left join customers (4 dòng, customer_id duy nhất) với orders; khách 4 không có đơn. Dòng của khách 4 trong kết quả có order_id là gì?',
      options: ['0', 'null', 'Dòng bị loại', '4'],
      answer: 1,
      explain: 'Left join giữ dòng trái; các cột bên phải không khớp nhận null.'
    },
    {
      q: 'Toán tử nào trong <code>explain()</code> cho thấy Spark dùng broadcast join?',
      options: ['SortMergeJoin', 'BroadcastHashJoin', 'CartesianProduct', 'HashAggregate'],
      answer: 1,
      explain: 'BroadcastHashJoin (đi kèm BroadcastExchange).'
    },
    {
      q: 'Hai dòng đều có key = null. Inner join <code>"key"</code> có ghép chúng không?',
      options: ['Có', 'Không, vì null == null không phải True', 'Chỉ khi dùng left join', 'Lỗi'],
      answer: 1,
      explain: 'So sánh với null cho null; muốn khớp null dùng eqNullSafe.'
    }
  ],
  exercises: [
    {
      id: '7.1', func: 'orders_with_customer', title: 'Đơn hàng kèm tên khách', level: 'easy',
      html: '<p>Inner join, trả về <code>order_id, name, amount</code> sắp theo order_id.</p>',
      hints: ['<code>orders.join(customers, "customer_id")</code> rồi <code>select</code>.']
    },
    {
      id: '7.2', func: 'customers_without_orders', title: 'Khách chưa mua hàng', level: 'easy',
      html: '<p>Trả về các khách (đủ cột của customers) không có đơn nào.</p>',
      hints: ['Kiểu join <code>"left_anti"</code>.']
    },
    {
      id: '7.3', func: 'total_by_city', title: 'Doanh thu theo thành phố', level: 'medium',
      html: '<p>Tổng amount theo city cho <b>mọi</b> city có khách; city không có đơn có total = 0. Sắp total giảm dần, rồi city tăng dần.</p>',
      hints: ['Bắt đầu từ customers, left join orders.', 'sum của toàn null là null → <code>F.coalesce(F.sum("amount"), F.lit(0.0))</code>.']
    },
    {
      id: '7.4', func: 'broadcast_join', title: 'Broadcast join', level: 'medium',
      html: '<p>Join orders với customers, gợi ý broadcast bảng customers. Test tắt broadcast tự động, nên chỉ gợi ý tường minh mới tạo <code>BroadcastHashJoin</code>.</p>',
      hints: ['<code>orders.join(F.broadcast(customers), "customer_id")</code>', 'Tự kiểm tra bằng <code>.explain()</code>.']
    }
  ]
});
