/* Module 10: event-time tumbling windows, late events and the watermark. */
SparkLab.registerVisual('streaming-window', function (host, u) {
  // [event time in minutes, label]; listed in arrival (processing) order
  var EVENTS = [2, 5, 8, 12, 4, 15, 9, 19, 23, 13, 27, 6, 29, 17, 33, 21];
  var WIN = 10;
  var MAXT = 40;
  var delay = 5;
  var n = 0;
  var timer = null;

  host.innerHTML = '<div class="vz-title">Cửa sổ thời gian, dữ liệu trễ và watermark</div>' +
    '<p class="vz-sub">Mỗi chấm là một sự kiện, đặt theo <b>thời gian xảy ra</b> (event time). Sự kiện đến theo thứ tự khác với thời gian xảy ra. ' +
    'Cửa sổ tumbling 10 phút; watermark = thời gian sự kiện lớn nhất đã thấy − độ trễ cho phép.</p>' +
    '<div class="vz-controls"><label>Độ trễ cho phép: <input type="range" class="d" min="0" max="15" value="5"> <b class="dv"></b></label>' +
    '<button class="btn btn-sm btn-primary nx" type="button">Sự kiện tiếp ▶</button><button class="btn btn-sm auto" type="button">⏵ Tự chạy</button><button class="btn btn-sm rs" type="button">↺ Làm lại</button></div>' +
    '<svg class="tl" viewBox="0 0 640 170" style="width:100%;display:block"></svg>' +
    '<div class="vz-row wins"></div>' +
    '<div class="vz-note"></div>';

  var X0 = 20, W = 600;
  function x(t) { return X0 + t / MAXT * W; }

  function state() {
    var maxSeen = -Infinity;
    var wm = -Infinity;
    var counts = {}; var dropped = 0; var out = [];
    for (var i = 0; i < n; i++) {
      var t = EVENTS[i];
      var w = Math.floor(t / WIN);
      var winEnd = (w + 1) * WIN;
      // Spark drops a late row when its window has already been finalized (window end <= watermark)
      var late = winEnd <= wm;
      if (late) dropped += 1; else counts[w] = (counts[w] || 0) + 1;
      out.push({ t: t, late: late, order: i, behind: t < maxSeen });
      maxSeen = Math.max(maxSeen, t);
      wm = maxSeen - delay; // watermark advances after each micro-batch (one event per batch here)
    }
    return { events: out, maxSeen: maxSeen, wm: wm, counts: counts, dropped: dropped };
  }

  function draw() {
    var s = state();
    var svg = '';
    for (var w = 0; w < MAXT / WIN; w++) {
      var closed = (w + 1) * WIN <= s.wm;
      svg += '<rect x="' + x(w * WIN) + '" y="20" width="' + (x(WIN) - X0 - 2) + '" height="110" rx="6" fill="' + (closed ? '#e7f6ee' : (w % 2 ? '#f6f7f9' : '#fbfbfc')) + '" stroke="' + (closed ? '#9fd8b9' : '#e4e6eb') + '"/>' +
        '<text x="' + (x(w * WIN) + 6) + '" y="34" font-size="11" fill="#7a8190">[' + (w * WIN) + ', ' + ((w + 1) * WIN) + ')' + (closed ? ' ✓ đã chốt' : '') + '</text>';
    }
    for (var t = 0; t <= MAXT; t += 5) {
      svg += '<line x1="' + x(t) + '" x2="' + x(t) + '" y1="130" y2="135" stroke="#9aa1b5"/><text x="' + x(t) + '" y="148" font-size="10" text-anchor="middle" fill="#7a8190">' + t + '\'</text>';
    }
    var stack = {};
    s.events.forEach(function (e, i) {
      var key = e.t;
      stack[key] = (stack[key] || 0) + 1;
      var y = 120 - (e.order % 6) * 14;
      var last = i === s.events.length - 1;
      var fill = e.late ? '#d0453b' : e.behind ? '#d4a017' : '#2b7bb9';
      svg += '<g' + (last ? ' class="c-new" style="transform-origin:' + x(e.t) + 'px ' + y + 'px"' : '') + '><circle cx="' + x(e.t) + '" cy="' + y + '" r="' + (last ? 8 : 6) + '" fill="' + fill + '" stroke="#fff" stroke-width="1.5"/>' +
        (e.late ? '<text x="' + x(e.t) + '" y="' + (y + 4) + '" font-size="10" text-anchor="middle" fill="#fff" font-weight="700">×</text>' : '') + '</g>';
    });
    if (isFinite(s.maxSeen)) {
      svg += '<line x1="' + x(s.maxSeen) + '" x2="' + x(s.maxSeen) + '" y1="14" y2="132" stroke="#2b7bb9" stroke-dasharray="3 3"/><text x="' + x(s.maxSeen) + '" y="164" font-size="10" text-anchor="middle" fill="#2b7bb9">max=' + s.maxSeen + '\'</text>';
    }
    if (isFinite(s.wm) && s.wm >= 0) {
      svg += '<line x1="' + x(s.wm) + '" x2="' + x(s.wm) + '" y1="8" y2="132" stroke="#e25a1c" stroke-width="2.5"/><text x="' + x(s.wm) + '" y="12" font-size="10" text-anchor="middle" fill="#e25a1c" font-weight="700">watermark ' + s.wm + '\'</text>';
    }
    u.$('.tl', host).innerHTML = svg;
    var wins = '';
    for (var k = 0; k < MAXT / WIN; k++) {
      var closedK = (k + 1) * WIN <= s.wm;
      wins += '<div class="vz-stat" style="flex:1">[' + (k * WIN) + ', ' + ((k + 1) * WIN) + ')<b>' + (s.counts[k] || 0) + ' sự kiện</b>' + (closedK ? '<span style="color:var(--ok);font-weight:600">đã chốt, ghi ra (append)</span>' : '<span>đang mở</span>') + '</div>';
    }
    wins += '<div class="vz-stat" style="flex:1">Bị bỏ vì quá trễ<b style="color:var(--bad)">' + s.dropped + '</b></div>';
    u.$('.wins', host).innerHTML = wins;
    u.$('.dv', host).textContent = delay + ' phút';
    var note;
    if (!n) note = 'Bấm "Sự kiện tiếp" để cho sự kiện đến từng cái một. Chấm xanh: đến đúng thứ tự; <b style="color:#d4a017">vàng</b>: đến muộn nhưng vẫn được tính; <b style="color:#d0453b">đỏ ×</b>: quá trễ, bị bỏ.';
    else {
      var e = s.events[n - 1];
      note = 'Sự kiện xảy ra lúc <b>' + e.t + '\'</b> vừa đến. ' + (e.late
        ? 'Cửa sổ của nó đã kết thúc trước watermark (đã chốt) nên Spark <b>bỏ qua</b> sự kiện này và có thể xoá state của cửa sổ đó.'
        : e.behind ? 'Nó đến trễ (đã thấy sự kiện mới hơn) nhưng cửa sổ của nó chưa chốt, nên vẫn được cộng vào.'
          : 'Watermark tiến lên ' + (s.wm >= 0 ? s.wm + '\'' : '(chưa đủ dữ liệu)') + '.') +
        ' Thử tăng độ trễ cho phép: ít sự kiện bị bỏ hơn, nhưng kết quả ra chậm hơn và phải giữ nhiều state hơn.';
    }
    u.$('.vz-note', host).innerHTML = note;
    u.$('.nx', host).disabled = n >= EVENTS.length;
  }
  function stop() { if (timer) { clearInterval(timer); timer = null; u.$('.auto', host).textContent = '⏵ Tự chạy'; } }
  u.$('.nx', host).addEventListener('click', function () { stop(); if (n < EVENTS.length) { n++; draw(); } });
  u.$('.rs', host).addEventListener('click', function () { stop(); n = 0; draw(); });
  u.$('.d', host).addEventListener('input', function (ev) { delay = +ev.target.value; draw(); });
  u.$('.auto', host).addEventListener('click', function () {
    if (timer) return stop();
    if (n >= EVENTS.length) n = 0;
    u.$('.auto', host).textContent = '⏸ Dừng';
    timer = setInterval(function () { if (!host.isConnected || n >= EVENTS.length) return stop(); n++; draw(); }, 1100);
  });
  draw();
});
