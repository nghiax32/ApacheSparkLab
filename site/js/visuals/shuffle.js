/* Module 04: what a shuffle moves across the network, groupByKey vs reduceByKey. */
SparkLab.registerVisual('shuffle', function (host, u) {
  var INPUT = [['a', 'b', 'a', 'c', 'a'], ['b', 'a', 'd', 'b'], ['c', 'c', 'a', 'd', 'b']];
  var KEYS = ['a', 'b', 'c', 'd'];
  var TARGET = { a: 0, b: 1, c: 2, d: 0 }; // hash(key) % 3, fixed for the demo
  var COLOR = { a: u.colors[0], b: u.colors[1], c: u.colors[2], d: u.colors[3] };
  var mode = 'reduceByKey';
  var step = 0;

  host.innerHTML = '<div class="vz-title">Shuffle: dữ liệu đi qua mạng</div>' +
    '<p class="vz-sub">Đếm từ: mỗi phần tử là cặp (từ, 1). Chọn cách gom rồi bấm "Bước tiếp" để xem từng giai đoạn.</p>' +
    '<div class="vz-controls"><button class="btn btn-sm m-r is-on" type="button">reduceByKey</button><button class="btn btn-sm m-g" type="button">groupByKey</button>' +
    '<button class="btn btn-sm btn-primary nx" type="button">Bước tiếp ▶</button><button class="btn btn-sm rs" type="button">↺ Làm lại</button></div>' +
    '<div class="vz-code code"></div>' +
    '<div class="part-h" style="margin-top:8px"><span>Stage 1 · phía map (mỗi executor làm trên partition của mình)</span></div><div class="vz-row s1"></div>' +
    '<div class="net" style="text-align:center;margin:8px 0;font:700 .8rem var(--mono);color:var(--muted)">⇣ ⇣ ⇣ &nbsp; SHUFFLE: ghi ra đĩa, gửi qua mạng theo hash(key) % 3 &nbsp; ⇣ ⇣ ⇣</div>' +
    '<div class="part-h"><span>Stage 2 · phía reduce</span></div><div class="vz-row s2"></div>' +
    '<div class="vz-stats"><div class="vz-stat">Bản ghi gửi qua mạng<b class="moved">–</b></div><div class="vz-stat">Số stage<b>2</b></div></div>' +
    '<div class="vz-note"></div>';

  function chip(k, v, fresh) {
    return '<span class="chip' + (fresh ? ' c-new' : '') + '" style="background:' + COLOR[k] + ';color:#fff">(' + k + ', ' + v + ')</span>';
  }

  function mapSide() {
    // returns list per partition of [key, value] after the map-side step
    return INPUT.map(function (p) {
      if (mode === 'groupByKey' || step < 1) return p.map(function (k) { return [k, 1]; });
      var c = {};
      p.forEach(function (k) { c[k] = (c[k] || 0) + 1; });
      return KEYS.filter(function (k) { return c[k]; }).map(function (k) { return [k, c[k]]; });
    });
  }

  function draw() {
    var ms = mapSide();
    u.$('.code', host).textContent = mode === 'reduceByKey'
      ? 'words.map(lambda w: (w, 1)).reduceByKey(lambda a, b: a + b)'
      : 'words.map(lambda w: (w, 1)).groupByKey().mapValues(lambda vs: sum(vs))';
    u.$('.s1', host).innerHTML = ms.map(function (p, i) {
      return '<div class="vz-col"><div class="part"><div class="part-h"><span>Partition ' + i + '</span><span>' + p.length + ' bản ghi</span></div><div class="chips">' +
        p.map(function (kv) { return chip(kv[0], kv[1], step === 1 && mode === 'reduceByKey'); }).join('') + '</div></div></div>';
    }).join('');
    var reduce = [[], [], []];
    if (step >= 2) {
      ms.forEach(function (p) { p.forEach(function (kv) { reduce[TARGET[kv[0]]].push(kv); }); });
    }
    u.$('.s2', host).innerHTML = reduce.map(function (p, i) {
      var body;
      if (step >= 3) {
        var c = {};
        p.forEach(function (kv) { c[kv[0]] = (c[kv[0]] || 0) + kv[1]; });
        body = KEYS.filter(function (k) { return c[k]; }).map(function (k) { return chip(k, c[k], true); }).join('');
      } else if (step === 2 && mode === 'groupByKey') {
        var g = {};
        p.forEach(function (kv) { (g[kv[0]] = g[kv[0]] || []).push(kv[1]); });
        body = KEYS.filter(function (k) { return g[k]; }).map(function (k) {
          return '<span class="chip c-new" style="background:' + COLOR[k] + ';color:#fff">(' + k + ', [' + g[k].join(',') + '])</span>';
        }).join('');
      } else {
        body = p.map(function (kv) { return chip(kv[0], kv[1], true); }).join('');
      }
      return '<div class="vz-col"><div class="part"><div class="part-h"><span>Partition ' + i + '</span><span>' +
        KEYS.filter(function (k) { return TARGET[k] === i; }).join(', ') + '</span></div><div class="chips">' + (body || '<span class="muted" style="font-size:.8rem">chờ dữ liệu...</span>') + '</div></div></div>';
    }).join('');
    var moved = ms.reduce(function (a, p) { return a + p.length; }, 0);
    u.$('.moved', host).textContent = step >= 2 ? moved : '–';
    var notes = [
      'Mỗi partition chứa các cặp (từ, 1). Các từ giống nhau đang nằm rải rác ở nhiều partition, nên muốn đếm thì phải <b>gom chúng về một chỗ</b>.',
      mode === 'reduceByKey'
        ? '<b>reduceByKey cộng trước trong từng partition</b> (map-side combine). Partition 0 có 3 chữ "a" giờ chỉ còn 1 bản ghi (a, 3).'
        : '<b>groupByKey không gộp trước</b>: mọi cặp (từ, 1) giữ nguyên và sẽ bị gửi hết qua mạng.',
      'Shuffle: mỗi bản ghi được gửi tới partition <code>hash(key) % 3</code>, nên tất cả bản ghi cùng key về cùng một chỗ. Đây là ranh giới giữa 2 <b>stage</b>. ' +
        (mode === 'reduceByKey' ? 'Chỉ <b>' + moved + '</b> bản ghi phải gửi đi.' : 'Phải gửi <b>' + moved + '</b> bản ghi, nhiều hơn reduceByKey.'),
      'Phía reduce cộng nốt và cho kết quả cuối. ' + (mode === 'reduceByKey'
        ? 'Thử chuyển sang <b>groupByKey</b> để so sánh số bản ghi phải shuffle.'
        : 'Với dữ liệu thật (hàng tỷ bản ghi), groupByKey còn có thể làm tràn bộ nhớ vì phải giữ cả list giá trị của một key.')
    ];
    u.$('.vz-note', host).innerHTML = notes[step];
    u.$('.nx', host).disabled = step >= 3;
  }

  function setMode(m) {
    mode = m; step = 0;
    u.$('.m-r', host).classList.toggle('is-on', m === 'reduceByKey');
    u.$('.m-g', host).classList.toggle('is-on', m === 'groupByKey');
    draw();
  }
  u.$('.m-r', host).addEventListener('click', function () { setMode('reduceByKey'); });
  u.$('.m-g', host).addEventListener('click', function () { setMode('groupByKey'); });
  u.$('.nx', host).addEventListener('click', function () { if (step < 3) { step++; draw(); } });
  u.$('.rs', host).addEventListener('click', function () { step = 0; draw(); });
  draw();
});
