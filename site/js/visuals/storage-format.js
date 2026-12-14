/* Module 08: row-based (CSV) vs columnar (Parquet) layout and what a query has to read. */
SparkLab.registerVisual('storage-format', function (host, u) {
  var COLS = ['id', 'name', 'city', 'price', 'qty'];
  var ROWS = [
    [1, 'Bút', 'HN', 5, 10], [2, 'Vở', 'HCM', 12, 3], [3, 'Thước', 'HN', 7, 8],
    [4, 'Tẩy', 'ĐN', 3, 20], [5, 'Màu', 'HCM', 30, 2], [6, 'Kéo', 'HN', 18, 5]
  ];
  var QUERIES = [
    { label: 'SELECT AVG(price)', cols: ['price'], where: null },
    { label: "SELECT name, price WHERE city = 'HN'", cols: ['name', 'price', 'city'], where: function (r) { return r[2] === 'HN'; } },
    { label: 'SELECT *', cols: COLS, where: null }
  ];
  var layout = 'row';
  var q = 0;

  host.innerHTML = '<div class="vz-title">Lưu theo dòng hay theo cột?</div>' +
    '<p class="vz-sub">Cùng một bảng 6 dòng × 5 cột, sắp xếp trên đĩa theo hai cách. Ô cam là dữ liệu Spark phải đọc để trả lời truy vấn.</p>' +
    '<div class="vz-controls"><button class="btn btn-sm l-row is-on" type="button">Theo dòng (CSV, JSON)</button><button class="btn btn-sm l-col" type="button">Theo cột (Parquet, ORC)</button></div>' +
    '<div class="vz-controls qs"></div>' +
    '<div class="disk" style="display:flex;flex-direction:column;gap:6px"></div>' +
    '<div class="vz-stats"><div class="vz-stat">Ô phải đọc<b class="rd"></b></div><div class="vz-stat">Tỷ lệ<b class="pc"></b></div></div>' +
    '<div class="vz-note"></div>';

  QUERIES.forEach(function (qq, i) {
    var b = u.el('button', { class: 'btn btn-sm' + (i === q ? ' is-on' : ''), type: 'button', 'data-q': i }, u.esc(qq.label));
    b.addEventListener('click', function () { q = i; u.$all('.qs .btn', host).forEach(function (x) { x.classList.toggle('is-on', +x.dataset.q === i); }); draw(); });
    u.$('.qs', host).appendChild(b);
  });
  function setLayout(l) {
    layout = l;
    u.$('.l-row', host).classList.toggle('is-on', l === 'row');
    u.$('.l-col', host).classList.toggle('is-on', l === 'col');
    draw();
  }
  u.$('.l-row', host).addEventListener('click', function () { setLayout('row'); });
  u.$('.l-col', host).addEventListener('click', function () { setLayout('col'); });

  function cell(v, read, colIdx) {
    return '<span class="chip" title="' + COLS[colIdx] + '" style="min-width:44px;' + (read ? 'background:#e25a1c;color:#fff' : 'background:#eef0f4;color:#9aa1b5') + '">' + u.esc(v) + '</span>';
  }

  function draw() {
    var qq = QUERIES[q];
    var need = qq.cols.map(function (c) { return COLS.indexOf(c); });
    var read = 0;
    var html = '';
    if (layout === 'row') {
      // must read every row entirely (cannot skip columns inside a line of text)
      ROWS.forEach(function (r, i) {
        html += '<div style="display:flex;align-items:center;gap:6px"><span class="muted" style="font-size:.75rem;width:60px">dòng ' + (i + 1) + '</span><div class="chips">' +
          r.map(function (v, c) { return cell(v, true, c); }).join('') + '</div></div>';
        read += r.length;
      });
    } else {
      COLS.forEach(function (c, ci) {
        var use = need.indexOf(ci) >= 0;
        html += '<div style="display:flex;align-items:center;gap:6px"><span class="muted" style="font-size:.75rem;width:60px">cột ' + c + '</span><div class="chips">' +
          ROWS.map(function (r) { return cell(r[ci], use, ci); }).join('') + '</div></div>';
        if (use) read += ROWS.length;
      });
    }
    u.$('.disk', host).innerHTML = html;
    var total = ROWS.length * COLS.length;
    u.$('.rd', host).textContent = read + '/' + total;
    u.$('.pc', host).textContent = Math.round(read / total * 100) + '%';
    u.$('.vz-note', host).innerHTML = layout === 'row'
      ? 'Với định dạng theo dòng, các giá trị của một dòng nằm liền nhau. Muốn lấy cột <code>price</code> vẫn phải đọc (và parse) <b>toàn bộ</b> từng dòng.'
      : 'Với định dạng theo cột, mỗi cột nằm liền nhau nên Spark <b>chỉ đọc các cột cần</b> (column pruning). ' +
        'Parquet còn lưu min/max của từng khối, giúp bỏ qua cả khối không thoả <code>WHERE</code> (predicate pushdown), và nén cột rất tốt vì giá trị cùng kiểu.' +
        (q === 2 ? ' Với <code>SELECT *</code> thì hai cách tương đương: lợi thế của Parquet đến từ việc chỉ chọn cột cần.' : '');
  }
  draw();
});
