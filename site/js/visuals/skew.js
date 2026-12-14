/* Module 09: data skew - one huge task decides the stage time; salting splits it. */
SparkLab.registerVisual('skew', function (host, u) {
  var BASE = [{ k: 'k0', n: 6 }, { k: 'k1', n: 5 }, { k: 'HOT', n: 48 }, { k: 'k3', n: 7 }, { k: 'k4', n: 4 },
    { k: 'k5', n: 6 }, { k: 'k6', n: 5 }, { k: 'k7', n: 7 }];
  var CORES = 4;
  var salt = 1;

  host.innerHTML = '<div class="vz-title">Lệch dữ liệu (data skew) và salting</div>' +
    '<p class="vz-sub">Sau <code>groupBy(key)</code>, mỗi key về một task. Key <b>HOT</b> chiếm phần lớn dữ liệu. 4 core xử lý các task; stage chỉ xong khi task <i>cuối cùng</i> xong.</p>' +
    '<div class="vz-controls"><label>Số bucket salt cho key HOT: <input type="range" class="s" min="1" max="8" value="1"> <b class="sv">1 (không salt)</b></label></div>' +
    '<div class="gantt" style="position:relative"></div>' +
    '<div class="vz-stats"><div class="vz-stat">Thời gian stage<b class="t"></b></div><div class="vz-stat">Core ngồi chơi<b class="idle"></b></div><div class="vz-stat">Task dài nhất<b class="mx"></b></div></div>' +
    '<div class="vz-code code"></div><div class="vz-note"></div>';

  function tasks() {
    var out = [];
    BASE.forEach(function (t) {
      if (t.k === 'HOT' && salt > 1) {
        var each = t.n / salt;
        for (var i = 0; i < salt; i++) out.push({ k: 'HOT#' + i, n: each, hot: true });
      } else out.push({ k: t.k, n: t.n, hot: t.k === 'HOT' });
    });
    return out;
  }

  function schedule(list) {
    var free = []; var lanes = [];
    for (var c = 0; c < CORES; c++) { free.push(0); lanes.push([]); }
    list.forEach(function (t) {
      var c = free.indexOf(Math.min.apply(null, free));
      lanes[c].push({ t: t, start: free[c] });
      free[c] += t.n;
    });
    return { lanes: lanes, end: Math.max.apply(null, free), busy: free };
  }

  function draw() {
    var list = tasks();
    var s = schedule(list);
    var merge = salt > 1 ? 2 : 0; // small second aggregation stage
    var total = s.end + merge;
    var scale = 100 / 60;
    var html = '';
    s.lanes.forEach(function (lane, c) {
      html += '<div style="display:flex;align-items:center;gap:8px;margin:5px 0"><span style="width:52px;font-size:.78rem;font-weight:600;color:var(--muted)">Core ' + (c + 1) + '</span>' +
        '<div style="position:relative;flex:1;height:26px;background:#f4f5f8;border-radius:6px">' +
        lane.map(function (x) {
          return '<span title="' + x.t.k + ': ' + x.t.n.toFixed(1) + ' đơn vị" style="position:absolute;top:2px;bottom:2px;left:' + (x.start * scale) + '%;width:calc(' + (x.t.n * scale) + '% - 2px);' +
            'background:' + (x.t.hot ? '#e25a1c' : '#2b7bb9') + ';border-radius:4px;color:#fff;font:600 .7rem var(--mono);display:flex;align-items:center;justify-content:center;overflow:hidden;transition:all .4s">' + x.t.k + '</span>';
        }).join('') +
        (merge ? '<span style="position:absolute;top:2px;bottom:2px;left:' + (s.end * scale) + '%;width:' + (merge * scale) + '%;background:#8e5cc4;border-radius:4px;opacity:.8"></span>' : '') +
        '</div></div>';
    });
    html += '<div style="margin-left:60px;position:relative;height:16px;font-size:.7rem;color:var(--muted)"><span style="position:absolute;left:' + (total * scale) + '%;transform:translateX(-50%)">▲ xong</span></div>';
    u.$('.gantt', host).innerHTML = html;
    var busy = s.busy.reduce(function (a, b) { return a + b; }, 0);
    u.$('.t', host).textContent = total.toFixed(0) + ' đơn vị';
    u.$('.idle', host).textContent = Math.round((1 - busy / (s.end * CORES)) * 100) + '%';
    u.$('.mx', host).textContent = Math.max.apply(null, list.map(function (t) { return t.n; })).toFixed(1);
    u.$('.sv', host).textContent = salt === 1 ? '1 (không salt)' : salt;
    u.$('.code', host).textContent = salt === 1
      ? 'df.groupBy("key").count()'
      : '(df.withColumn("salt", F.floor(F.rand() * ' + salt + '))\n   .groupBy("key", "salt").count()       # bước 1\n   .groupBy("key").agg(F.sum("count")))  # bước 2 (tím)';
    u.$('.vz-note', host).innerHTML = salt === 1
      ? 'Task HOT chạy rất lâu trong khi 3 core còn lại xong sớm và <b>ngồi chờ</b>. Trên Spark UI, bạn sẽ thấy một task có thời gian lớn bất thường so với trung vị. Thử tăng số bucket salt.'
      : 'Thêm cột <b>salt</b> ngẫu nhiên khiến key HOT bị chia thành ' + salt + ' phần chạy song song. Đổi lại phải thêm một bước gộp nhỏ (tím). ' +
        'Spark 3+ còn có <b>AQE</b> (<code>spark.sql.adaptive.skewJoin.enabled</code>) tự tách partition lệch khi join.';
  }
  u.$('.s', host).addEventListener('input', function (e) { salt = +e.target.value; draw(); });
  draw();
});
