/* Module 07: join types on two small tables, and broadcast vs shuffle join cost. */
SparkLab.registerVisual('joins', function (host, u) {
  var C = [{ customer_id: 1, name: 'An', city: 'Hà Nội' }, { customer_id: 2, name: 'Bình', city: 'Huế' },
    { customer_id: 3, name: 'Chi', city: 'Hà Nội' }, { customer_id: 4, name: 'Dũng', city: 'Cần Thơ' }];
  var O = [{ order_id: 101, customer_id: 1, amount: 50 }, { order_id: 102, customer_id: 3, amount: 20 },
    { order_id: 103, customer_id: 1, amount: 30 }, { order_id: 104, customer_id: 9, amount: 99 },
    { order_id: 105, customer_id: 2, amount: 40 }];
  var TYPES = {
    inner: 'Chỉ giữ các cặp khớp khoá ở <b>cả hai</b> bảng. Dũng (không có đơn) và đơn 104 (khách 9 không tồn tại) bị loại.',
    left: 'Giữ <b>mọi dòng bảng trái</b> (customers). Dòng không khớp có cột bên phải là null (Dũng).',
    right: 'Giữ <b>mọi dòng bảng phải</b> (orders). Đơn 104 không có khách → các cột khách hàng là null.',
    full: 'Giữ mọi dòng của <b>cả hai bảng</b>; bên nào thiếu thì null.',
    left_semi: 'Giữ các dòng bảng trái <b>có</b> khớp, chỉ lấy cột bảng trái, và mỗi dòng tối đa một lần (giống <code>WHERE EXISTS</code>).',
    left_anti: 'Giữ các dòng bảng trái <b>không có</b> khớp (giống <code>WHERE NOT EXISTS</code>). Rất hay dùng để tìm "khách chưa mua hàng".'
  };
  var type = 'inner';

  host.innerHTML = '<div class="vz-title">Các kiểu join</div>' +
    '<p class="vz-sub"><code>customers.join(orders, "customer_id", how)</code>. Chọn kiểu join để xem kết quả.</p>' +
    '<div class="vz-controls types"></div>' +
    '<div class="vz-row"><div class="vz-col"><div class="part-h"><span>customers (trái)</span></div><div class="dtable-wrap tl"></div></div>' +
    '<div class="vz-col"><div class="part-h"><span>orders (phải)</span></div><div class="dtable-wrap tr"></div></div>' +
    '<div class="vz-col" style="max-width:150px;text-align:center"><svg class="venn" viewBox="0 0 140 90" width="140"></svg></div></div>' +
    '<div class="part-h" style="margin-top:8px"><span>Kết quả</span><span class="cnt"></span></div><div class="dtable-wrap res"></div>' +
    '<div class="vz-note"></div>' +
    '<hr style="border:0;border-top:1px solid var(--line);margin:18px 0">' +
    '<div class="vz-title">Shuffle join hay Broadcast join?</div>' +
    '<p class="vz-sub">Ước lượng lượng dữ liệu phải gửi qua mạng khi join một bảng lớn với một bảng nhỏ.</p>' +
    '<div class="vz-controls"><label>Bảng lớn: <input type="range" class="big" min="1" max="500" value="100"> <b class="bigv"></b></label>' +
    '<label>Bảng nhỏ: <input type="range" class="small" min="1" max="2000" value="20"> <b class="smallv"></b></label>' +
    '<label>Số executor: <input type="range" class="ex" min="2" max="50" value="10"> <b class="exv"></b></label></div>' +
    '<div class="vz-row cost"></div><div class="vz-note costnote"></div>';

  Object.keys(TYPES).forEach(function (t) {
    var b = u.el('button', { class: 'btn btn-sm' + (t === type ? ' is-on' : ''), type: 'button', 'data-t': t }, t);
    b.addEventListener('click', function () { type = t; u.$all('.types .btn', host).forEach(function (x) { x.classList.toggle('is-on', x.dataset.t === t); }); draw(); });
    u.$('.types', host).appendChild(b);
  });

  function table(cols, rows, cls) {
    return '<table class="dtable"><tr>' + cols.map(function (c) { return '<th>' + c + '</th>'; }).join('') + '</tr>' +
      rows.map(function (r, i) {
        return '<tr class="' + (cls ? cls(r, i) : '') + '">' + cols.map(function (c) {
          var v = r[c];
          return v === null || v === undefined ? '<td class="null">null</td>' : '<td>' + u.esc(v) + '</td>';
        }).join('') + '</tr>';
      }).join('') + '</table>';
  }

  function joinRows() {
    var out = [];
    var matchedO = {};
    if (type === 'left_semi' || type === 'left_anti') {
      return C.filter(function (c) {
        var m = O.some(function (o) { return o.customer_id === c.customer_id; });
        return type === 'left_semi' ? m : !m;
      });
    }
    if (type !== 'right') {
      C.forEach(function (c) {
        var ms = O.filter(function (o) { return o.customer_id === c.customer_id; });
        ms.forEach(function (o) { matchedO[o.order_id] = true; out.push({ customer_id: c.customer_id, name: c.name, city: c.city, order_id: o.order_id, amount: o.amount }); });
        if (!ms.length && (type === 'left' || type === 'full')) out.push({ customer_id: c.customer_id, name: c.name, city: c.city, order_id: null, amount: null, _l: 1 });
      });
    }
    if (type === 'right') {
      O.forEach(function (o) {
        var ms = C.filter(function (c) { return c.customer_id === o.customer_id; });
        ms.forEach(function (c) { out.push({ customer_id: o.customer_id, name: c.name, city: c.city, order_id: o.order_id, amount: o.amount }); });
        if (!ms.length) out.push({ customer_id: o.customer_id, name: null, city: null, order_id: o.order_id, amount: o.amount, _r: 1 });
      });
    }
    if (type === 'full') {
      O.forEach(function (o) { if (!matchedO[o.order_id]) out.push({ customer_id: o.customer_id, name: null, city: null, order_id: o.order_id, amount: o.amount, _r: 1 }); });
    }
    return out;
  }

  function venn() {
    var fillL = { inner: 0, left: 1, right: 0, full: 1, left_semi: 0, left_anti: 1 }[type];
    var fillR = { inner: 0, left: 0, right: 1, full: 1, left_semi: 0, left_anti: 0 }[type];
    var fillM = type !== 'left_anti';
    var on = '#e25a1c', off = '#eef0f4';
    return '<defs><clipPath id="vl"><circle cx="50" cy="45" r="34"/></clipPath></defs>' +
      '<circle cx="50" cy="45" r="34" fill="' + (fillL ? on : off) + '" opacity=".85"/>' +
      '<circle cx="90" cy="45" r="34" fill="' + (fillR ? on : off) + '" opacity=".85"/>' +
      '<circle cx="90" cy="45" r="34" clip-path="url(#vl)" fill="' + (fillM ? on : off) + '"/>' +
      '<circle cx="50" cy="45" r="34" fill="none" stroke="#9aa1b5"/><circle cx="90" cy="45" r="34" fill="none" stroke="#9aa1b5"/>' +
      '<text x="30" y="88" font-size="10" fill="#4a5160">trái</text><text x="98" y="88" font-size="10" fill="#4a5160">phải</text>';
  }

  function draw() {
    var res = joinRows();
    var semi = type === 'left_semi' || type === 'left_anti';
    var keysC = {}; var keysO = {};
    res.forEach(function (r) { keysC[r.customer_id] = true; if (r.order_id) keysO[r.order_id] = true; });
    u.$('.tl', host).innerHTML = table(['customer_id', 'name', 'city'], C, function (r) { return keysC[r.customer_id] ? 'hl' : ''; });
    u.$('.tr', host).innerHTML = table(['order_id', 'customer_id', 'amount'], O, function (r) { return !semi && keysO[r.order_id] ? 'hl' : ''; });
    u.$('.res', host).innerHTML = table(semi ? ['customer_id', 'name', 'city'] : ['customer_id', 'name', 'city', 'order_id', 'amount'], res);
    u.$('.cnt', host).textContent = res.length + ' dòng';
    u.$('.venn', host).innerHTML = venn();
    u.$('.vz-note', host).innerHTML = TYPES[type] + ' Các dòng nguồn có mặt trong kết quả được tô cam.';
  }

  function fmt(mb) { return mb >= 1024 ? (mb / 1024).toFixed(mb >= 10240 ? 0 : 1) + ' GB' : Math.round(mb) + ' MB'; }
  function cost() {
    var big = +u.$('.big', host).value * 1024; // MB
    var small = +u.$('.small', host).value;   // MB
    var ex = +u.$('.ex', host).value;
    u.$('.bigv', host).textContent = fmt(big);
    u.$('.smallv', host).textContent = fmt(small);
    u.$('.exv', host).textContent = ex;
    var shuffle = big + small;
    var bc = small * ex;
    var max = Math.max(shuffle, bc);
    function bar(label, v, color, sub) {
      return '<div class="vz-col"><div style="font-size:.85rem;font-weight:600">' + label + '</div>' +
        '<div style="height:16px;background:#eef0f4;border-radius:5px;overflow:hidden;margin:4px 0"><i style="display:block;height:100%;width:' + Math.max(1, v / max * 100) + '%;background:' + color + '"></i></div>' +
        '<div style="font-size:.82rem;color:var(--muted)">' + fmt(v) + ' qua mạng · ' + sub + '</div></div>';
    }
    u.$('.cost', host).innerHTML =
      bar('Sort-merge join (shuffle cả hai bảng)', shuffle, u.colors[1], 'cả hai bảng chia lại theo khoá') +
      bar('Broadcast join', bc, u.colors[0], 'gửi bảng nhỏ tới ' + ex + ' executor');
    var win = bc < shuffle;
    u.$('.costnote', host).innerHTML = win
      ? 'Broadcast rẻ hơn: bảng nhỏ được sao chép tới mọi executor, bảng lớn <b>không phải di chuyển</b>. Spark tự broadcast khi bảng nhỏ hơn <code>spark.sql.autoBroadcastJoinThreshold</code> (mặc định 10 MB), hoặc khi bạn gợi ý <code>F.broadcast(df)</code>.'
      : 'Bảng "nhỏ" giờ không còn nhỏ: sao chép nó tới mọi executor còn tốn hơn shuffle, và có thể làm tràn bộ nhớ executor. Lúc này sort-merge join là lựa chọn đúng.';
  }
  ['.big', '.small', '.ex'].forEach(function (s) { u.$(s, host).addEventListener('input', cost); });
  draw();
  cost();
});
