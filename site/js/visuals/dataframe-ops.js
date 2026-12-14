/* Module 05: chain DataFrame operations and watch the table change. */
SparkLab.registerVisual('dataframe-ops', function (host, u) {
  var BASE = {
    cols: ['name', 'dept', 'salary', 'age'],
    rows: [
      { name: 'An', dept: 'Eng', salary: 3200, age: 30 },
      { name: 'Bình', dept: 'Eng', salary: 2500, age: 25 },
      { name: 'Chi', dept: 'Sales', salary: 1500, age: 28 },
      { name: 'Dũng', dept: 'Sales', salary: 2100, age: 35 },
      { name: 'Hà', dept: 'HR', salary: 1800, age: 41 },
      { name: 'Khoa', dept: 'Eng', salary: 1900, age: 23 }
    ]
  };
  function has(st) { var need = [].slice.call(arguments, 1); return need.every(function (c) { return st.cols.indexOf(c) >= 0; }); }
  var OPS = [
    { label: 'filter salary > 2000', code: '.filter(F.col("salary") > 2000)', can: function (s) { return has(s, 'salary'); },
      apply: function (s) { return { cols: s.cols, rows: s.rows.filter(function (r) { return r.salary > 2000; }) }; },
      note: '<b>filter</b> giữ lại các dòng thoả điều kiện. Số cột giữ nguyên, số dòng giảm.' },
    { label: 'select name, dept, salary', code: '.select("name", "dept", "salary")', can: function (s) { return has(s, 'name', 'dept', 'salary'); },
      apply: function (s) { return { cols: ['name', 'dept', 'salary'], rows: s.rows }; },
      note: '<b>select</b> chọn cột. Spark chỉ đọc những cột cần thiết (column pruning), rất hiệu quả với Parquet.' },
    { label: 'withColumn bonus', code: '.withColumn("bonus", F.col("salary") * 0.1)', can: function (s) { return has(s, 'salary') && !has(s, 'bonus'); },
      apply: function (s) { return { cols: s.cols.concat(['bonus']), rows: s.rows.map(function (r) { var o = Object.assign({}, r); o.bonus = Math.round(r.salary * 0.1 * 10) / 10; return o; }), fresh: 'bonus' }; },
      note: '<b>withColumn</b> thêm (hoặc thay) một cột tính từ các cột khác. DataFrame gốc <b>không bị sửa</b>: mỗi phép biến đổi tạo DataFrame mới (immutable).' },
    { label: 'orderBy salary desc', code: '.orderBy(F.col("salary").desc())', can: function (s) { return has(s, 'salary'); },
      apply: function (s) { return { cols: s.cols, rows: s.rows.slice().sort(function (a, b) { return b.salary - a.salary; }) }; },
      note: '<b>orderBy</b> sắp xếp toàn cục. Trên cluster, sắp xếp toàn cục cần <b>shuffle</b> nên khá tốn kém.' },
    { label: 'groupBy dept → avg, count', code: '.groupBy("dept").agg(F.avg("salary").alias("avg_salary"), F.count("*").alias("n"))',
      can: function (s) { return has(s, 'dept', 'salary') && !has(s, 'n'); },
      apply: function (s) {
        var g = {}; var order = [];
        s.rows.forEach(function (r) { if (!g[r.dept]) { g[r.dept] = []; order.push(r.dept); } g[r.dept].push(r.salary); });
        return { cols: ['dept', 'avg_salary', 'n'], rows: order.map(function (d) {
          var v = g[d]; return { dept: d, avg_salary: Math.round(v.reduce(function (a, b) { return a + b; }, 0) / v.length * 10) / 10, n: v.length };
        }), fresh: 'avg_salary' };
      },
      note: '<b>groupBy + agg</b> gom các dòng cùng giá trị khoá rồi tính tổng hợp. Đây là <b>wide transformation</b> (cần shuffle).' }
  ];
  var chain = [];
  var state = BASE;

  host.innerHTML = '<div class="vz-title">Xây truy vấn DataFrame từng bước</div>' +
    '<p class="vz-sub">Bấm các phép biến đổi theo thứ tự bạn muốn. Nút bị mờ khi phép đó không còn hợp lệ (ví dụ cột đã bị loại).</p>' +
    '<div class="vz-controls ops"></div><div class="vz-code code"></div>' +
    '<div class="vz-row"><div class="vz-col"><div class="part-h"><span>Kết quả</span><span class="cnt"></span></div><div class="dtable-wrap tbl"></div></div>' +
    '<div class="vz-col" style="max-width:220px"><div class="part-h"><span>Schema</span></div><div class="vz-code sch" style="background:#f4f5f7;color:#2b3140"></div></div></div>' +
    '<div class="vz-note"></div>';

  var opsBox = u.$('.ops', host);
  OPS.forEach(function (op) {
    var b = u.el('button', { class: 'btn btn-sm', type: 'button' }, u.esc(op.label));
    b.addEventListener('click', function () {
      if (!op.can(state)) return;
      chain.push(op);
      state = op.apply(state);
      draw(op.note);
    });
    op.btn = b;
    opsBox.appendChild(b);
  });
  var rs = u.el('button', { class: 'btn btn-sm', type: 'button' }, '↺ Làm lại');
  rs.addEventListener('click', function () { chain = []; state = BASE; draw(); });
  opsBox.appendChild(rs);

  function type(c) { return ['name', 'dept'].indexOf(c) >= 0 ? 'string' : (c === 'bonus' || c === 'avg_salary' ? 'double' : (c === 'n' ? 'long' : 'int')); }

  function draw(note) {
    u.$('.code', host).textContent = 'df = spark.read.csv("employees.csv", header=True, inferSchema=True)\nresult = df' +
      chain.map(function (op) { return '\n    ' + op.code; }).join('') + '\nresult.show()';
    u.$('.tbl', host).innerHTML = '<table class="dtable"><tr>' + state.cols.map(function (c) { return '<th' + (c === state.fresh ? ' class="new"' : '') + '>' + c + '</th>'; }).join('') + '</tr>' +
      state.rows.map(function (r) { return '<tr>' + state.cols.map(function (c) { return '<td' + (c === state.fresh ? ' class="new"' : '') + '>' + u.esc(r[c]) + '</td>'; }).join('') + '</tr>'; }).join('') + '</table>';
    u.$('.cnt', host).textContent = state.rows.length + ' dòng × ' + state.cols.length + ' cột';
    u.$('.sch', host).textContent = 'root\n' + state.cols.map(function (c) { return ' |-- ' + c + ': ' + type(c); }).join('\n');
    OPS.forEach(function (op) { op.btn.disabled = !op.can(state); });
    u.$('.vz-note', host).innerHTML = note || 'DataFrame giống một bảng có <b>tên cột và kiểu dữ liệu</b> (schema). Nhờ biết schema, Spark tối ưu được truy vấn của bạn.';
  }
  draw();
});
