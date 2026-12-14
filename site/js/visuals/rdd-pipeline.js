/* Module 03: lazy transformations build a lineage; an action executes it partition by partition. */
SparkLab.registerVisual('rdd-pipeline', function (host, u) {
  var INITIAL = [[1, 2, 3, 4], [5, 6, 7, 8], [9, 10, 11, 12]];
  var TRANSFORMS = [
    { code: '.map(lambda x: x * 2)', fn: function (p) { return p.map(function (x) { return x * 2; }); } },
    { code: '.filter(lambda x: x % 3 == 0)', fn: function (p) { return p.filter(function (x) { return x % 3 === 0; }); } },
    { code: '.map(lambda x: x + 1)', fn: function (p) { return p.map(function (x) { return x + 1; }); } },
    { code: '.flatMap(lambda x: [x, -x])', fn: function (p) { var o = []; p.forEach(function (x) { o.push(x, -x); }); return o; } }
  ];
  var ACTIONS = [
    { code: '.collect()', run: function (parts) { return '[' + [].concat.apply([], parts).join(', ') + ']'; } },
    { code: '.count()', run: function (parts) { return String(parts.reduce(function (a, p) { return a + p.length; }, 0)); } },
    { code: '.reduce(lambda a, b: a + b)', run: function (parts) {
      var all = [].concat.apply([], parts);
      return all.length ? String(all.reduce(function (a, b) { return a + b; })) : 'Lỗi: RDD rỗng';
    } }
  ];
  var lineage = [];
  var jobs = 0;
  var busy = false;
  var useCache = false;
  var cached = null; // { key, parts }

  host.innerHTML = '<div class="vz-title">Transformation lười, Action mới chạy</div>' +
    '<p class="vz-sub">RDD gồm 12 số chia vào 3 partition. Thêm vài transformation, để ý dữ liệu <b>chưa hề thay đổi</b>; rồi gọi một action.</p>' +
    '<div class="vz-code lin"></div>' +
    '<div class="vz-controls tf"><span class="muted" style="font-size:.82rem">Transformation:</span></div>' +
    '<div class="vz-controls ac"><span class="muted" style="font-size:.82rem">Action:</span></div>' +
    '<div class="vz-controls"><label><input type="checkbox" class="cache"> .cache() kết quả cuối</label>' +
    '<button class="btn btn-sm reset" type="button">↺ Làm lại</button></div>' +
    '<div class="vz-row parts"></div>' +
    '<div class="vz-row" style="margin-top:10px"><div class="vz-col"><div class="part" style="border-style:solid;border-color:#e25a1c">' +
    '<div class="part-h"><span>Driver nhận kết quả</span><span class="jobs"></span></div><div class="res" style="font-family:var(--mono);font-size:.9rem">–</div></div></div></div>' +
    '<div class="vz-note"></div>';

  TRANSFORMS.forEach(function (t, i) {
    var b = u.el('button', { class: 'btn btn-sm', type: 'button' }, u.esc(t.code));
    b.addEventListener('click', function () {
      if (busy || lineage.length >= 5) return;
      lineage.push(i);
      note('Đã thêm <code>' + u.esc(t.code) + '</code> vào lineage. <b>Không có gì được tính cả</b>: Spark chỉ ghi nhớ kế hoạch. Dữ liệu trong partition vẫn y nguyên.');
      draw(INITIAL, -1);
    });
    u.$('.tf', host).appendChild(b);
  });
  ACTIONS.forEach(function (a) {
    var b = u.el('button', { class: 'btn btn-sm btn-primary', type: 'button' }, u.esc(a.code));
    b.addEventListener('click', function () { run(a); });
    u.$('.ac', host).appendChild(b);
  });
  u.$('.cache', host).addEventListener('change', function (e) { useCache = e.target.checked; cached = null; });
  u.$('.reset', host).addEventListener('click', function () {
    if (busy) return;
    lineage = []; jobs = 0; cached = null;
    u.$('.res', host).textContent = '–';
    note('Bắt đầu với <code>rdd = sc.parallelize(range(1, 13), 3)</code>.');
    draw(INITIAL, -1);
  });

  function note(h) { u.$('.vz-note', host).innerHTML = h; }

  function draw(parts, step, fresh) {
    var lin = 'rdd = sc.parallelize(range(1, 13), 3)';
    lineage.forEach(function (i, k) {
      var mark = k === step ? '   ◀ đang chạy' : '';
      lin += '\n    ' + TRANSFORMS[i].code + mark;
    });
    u.$('.lin', host).textContent = lin;
    u.$('.parts', host).innerHTML = parts.map(function (p, i) {
      return '<div class="vz-col"><div class="part"><div class="part-h"><span>Partition ' + i + '</span><span>' + p.length + ' phần tử</span></div><div class="chips">' +
        p.map(function (x) { return '<span class="chip' + (fresh ? ' c-new' : '') + '" style="background:' + (fresh ? '#fdf0e9' : '#eef0f4') + '">' + x + '</span>'; }).join('') +
        (p.length ? '' : '<span class="muted" style="font-size:.8rem">(rỗng)</span>') + '</div></div></div>';
    }).join('');
    u.$('.jobs', host).textContent = jobs ? 'Số job đã chạy: ' + jobs : '';
  }

  async function run(action) {
    if (busy) return;
    busy = true;
    jobs += 1;
    var key = lineage.join(',');
    var parts;
    if (useCache && cached && cached.key === key) {
      parts = cached.parts;
      draw(parts, -1, true);
      note('Dữ liệu đã được <b>cache</b> ở lần chạy trước → action dùng lại ngay, <b>không tính lại</b> lineage.');
    } else {
      parts = INITIAL.map(function (p) { return p.slice(); });
      draw(parts, -1);
      note('Action <code>' + u.esc(action.code) + '</code> kích hoạt một <b>job</b>. Spark chạy lineage từ đầu, trên từng partition song song...');
      await u.sleep(700);
      for (var k = 0; k < lineage.length; k++) {
        var t = TRANSFORMS[lineage[k]];
        parts = parts.map(t.fn);
        draw(parts, k, true);
        await u.sleep(900);
      }
      if (useCache) cached = { key: key, parts: parts };
      note((jobs > 1 && !useCache ? 'Để ý: mỗi action <b>tính lại toàn bộ lineage từ đầu</b>, vì RDD không được cache. ' : '') +
        'Kết quả từng partition được gửi về driver và gộp lại.' + (useCache ? ' Kết quả đã được lưu cache cho lần sau.' : ''));
    }
    draw(parts, -1);
    u.$('.res', host).textContent = 'rdd' + lineage.map(function (i) { return TRANSFORMS[i].code; }).join('') + action.code + '  →  ' + action.run(parts);
    busy = false;
  }

  note('Bắt đầu với <code>rdd = sc.parallelize(range(1, 13), 3)</code>.');
  draw(INITIAL, -1);
});
