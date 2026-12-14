/* Module 06: window functions - partitions, ordering and frames. */
SparkLab.registerVisual('window-fn', function (host, u) {
  var DATA = [
    { store: 'A', day: 1, amount: 10 }, { store: 'A', day: 2, amount: 30 }, { store: 'A', day: 3, amount: 20 }, { store: 'A', day: 4, amount: 30 },
    { store: 'B', day: 1, amount: 5 }, { store: 'B', day: 2, amount: 15 }, { store: 'B', day: 3, amount: 15 },
    { store: 'C', day: 1, amount: 8 }, { store: 'C', day: 2, amount: 12 }
  ];
  var FNS = {
    row_number: { order: 'amount', desc: true, code: 'F.row_number().over(Window.partitionBy("store").orderBy(F.desc("amount")))',
      note: '<b>row_number</b>: đánh số 1, 2, 3... trong từng nhóm theo thứ tự. Hai dòng bằng nhau vẫn nhận số khác nhau.' },
    rank: { order: 'amount', desc: true, code: 'F.rank().over(Window.partitionBy("store").orderBy(F.desc("amount")))',
      note: '<b>rank</b>: dòng bằng nhau cùng hạng, hạng sau bị <i>nhảy cóc</i> (1, 1, 3). <code>dense_rank</code> thì không nhảy (1, 1, 2).' },
    dense_rank: { order: 'amount', desc: true, code: 'F.dense_rank().over(Window.partitionBy("store").orderBy(F.desc("amount")))',
      note: '<b>dense_rank</b>: giống rank nhưng không nhảy cóc (1, 1, 2).' },
    running_sum: { order: 'day', code: 'F.sum("amount").over(Window.partitionBy("store").orderBy("day")\n    .rowsBetween(Window.unboundedPreceding, Window.currentRow))',
      note: '<b>Tổng cộng dồn</b>: frame từ dòng đầu nhóm đến dòng hiện tại. Bấm vào một dòng để thấy frame của nó.' },
    lag: { order: 'day', code: 'F.lag("amount", 1).over(Window.partitionBy("store").orderBy("day"))',
      note: '<b>lag</b>: lấy giá trị của dòng <i>trước đó</i> trong cùng nhóm. Dòng đầu nhóm không có dòng trước → null.' },
    avg_all: { order: 'day', code: 'F.avg("amount").over(Window.partitionBy("store"))',
      note: '<b>Hàm tổng hợp trên cả nhóm</b> (không orderBy): mọi dòng trong nhóm nhận cùng một giá trị, nhưng <i>không bị gộp</i> như groupBy.' }
  };
  var fn = 'running_sum';
  var picked = null;

  host.innerHTML = '<div class="vz-title">Window function: tính toán "nhìn sang hàng xóm"</div>' +
    '<p class="vz-sub">Khác groupBy, window function giữ nguyên số dòng và thêm một cột kết quả. Mỗi màu là một nhóm (partitionBy store).</p>' +
    '<div class="vz-controls"><label>Hàm: <select class="fn">' + Object.keys(FNS).map(function (k) {
      return '<option value="' + k + '"' + (k === fn ? ' selected' : '') + '>' + { row_number: 'row_number()', rank: 'rank()', dense_rank: 'dense_rank()', running_sum: 'sum() cộng dồn', lag: 'lag(amount, 1)', avg_all: 'avg() cả nhóm' }[k] + '</option>';
    }).join('') + '</select></label></div>' +
    '<div class="vz-code code"></div><div class="dtable-wrap tbl"></div><div class="vz-note"></div>';

  var SC = { A: '#fdf0e9', B: '#e8f2fa', C: '#e7f6ee' };

  function compute() {
    var f = FNS[fn];
    var groups = {};
    DATA.forEach(function (r) { (groups[r.store] = groups[r.store] || []).push(Object.assign({}, r)); });
    var out = [];
    Object.keys(groups).sort().forEach(function (s) {
      var g = groups[s].sort(function (a, b) { return f.desc ? b[f.order] - a[f.order] : a[f.order] - b[f.order]; });
      var total = g.reduce(function (a, r) { return a + r.amount; }, 0);
      var run = 0; var rank = 0; var dense = 0; var prev = null;
      g.forEach(function (r, i) {
        run += r.amount;
        if (r.amount !== prev) { rank = i + 1; dense += 1; prev = r.amount; }
        r.idx = i;
        r.frame = fn === 'running_sum' ? [0, i] : fn === 'lag' ? (i ? [i - 1, i - 1] : null) : [0, g.length - 1];
        r.val = { row_number: i + 1, rank: rank, dense_rank: dense, running_sum: run, lag: i ? g[i - 1].amount : null, avg_all: Math.round(total / g.length * 100) / 100 }[fn];
        out.push(r);
      });
    });
    return out;
  }

  function draw() {
    var f = FNS[fn];
    var rows = compute();
    u.$('.code', host).textContent = 'df.withColumn("result",\n    ' + f.code + ')';
    var sel = picked !== null ? rows[picked] : null;
    u.$('.tbl', host).innerHTML = '<table class="dtable"><tr><th>store</th><th>day</th><th>amount</th><th class="new">result</th></tr>' +
      rows.map(function (r, i) {
        var inFrame = sel && sel.store === r.store && sel.frame && r.idx >= sel.frame[0] && r.idx <= sel.frame[1];
        var style = 'background:' + SC[r.store] + ';cursor:pointer;' + (inFrame ? 'outline:2px solid #e25a1c;outline-offset:-2px;font-weight:700' : '') + (sel === r ? ';box-shadow:inset 4px 0 #e25a1c' : '');
        return '<tr data-i="' + i + '" style="' + style + '"><td>' + r.store + '</td><td>' + r.day + '</td><td>' + r.amount + '</td><td class="new' + (r.val === null ? ' null' : '') + '">' + (r.val === null ? 'null' : r.val) + '</td></tr>';
      }).join('') + '</table>';
    u.$all('tr[data-i]', host).forEach(function (tr) {
      tr.addEventListener('click', function () { picked = +tr.dataset.i; draw(); });
    });
    var extra = '';
    if (sel) {
      extra = sel.frame
        ? '<br>Dòng được chọn (store ' + sel.store + ', day ' + sel.day + ') dùng <b>' + (sel.frame[1] - sel.frame[0] + 1) + ' dòng</b> được viền cam để tính kết quả <b>' + sel.val + '</b>.'
        : '<br>Dòng được chọn là dòng đầu nhóm nên không có dòng trước → <b>null</b>.';
    }
    u.$('.vz-note', host).innerHTML = f.note + ' Thứ tự trong nhóm: <code>' + f.order + (f.desc ? ' giảm dần' : ' tăng dần') + '</code>.' + extra;
  }
  u.$('.fn', host).addEventListener('change', function (e) { fn = e.target.value; picked = null; draw(); });
  draw();
});
