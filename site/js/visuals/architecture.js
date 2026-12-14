/* Module 02: what happens between the driver, the cluster manager and the executors. */
SparkLab.registerVisual('architecture', function (host, u) {
  var steps = [
    { on: ['driver'], text: '<b>1. Khởi động.</b> Bạn chạy chương trình (ví dụ <code>python app.py</code>). Tiến trình <b>Driver</b> chạy hàm main và tạo <code>SparkSession</code>.' },
    { on: ['driver', 'cm', 'a-dc'], text: '<b>2. Xin tài nguyên.</b> Driver liên hệ <b>Cluster Manager</b> (YARN, Kubernetes, Standalone, hoặc chính máy bạn ở chế độ local) để xin CPU và RAM.' },
    { on: ['cm', 'e0', 'e1', 'e2', 'a-c0', 'a-c1', 'a-c2'], text: '<b>3. Khởi động executor.</b> Cluster Manager bật các tiến trình <b>Executor</b> trên các máy worker. Mỗi executor có vài "khe" (core) để chạy task.' },
    { on: ['driver', 'dag'], text: '<b>4. Lập kế hoạch.</b> Khi code gọi một <b>action</b> (ví dụ <code>count()</code>), driver dựng <b>DAG</b>, chia thành các <b>stage</b>; mỗi stage gồm nhiều <b>task</b>, mỗi task xử lý 1 partition.' },
    { on: ['driver', 'a-d0', 'a-d1', 'a-d2', 'slots'], text: '<b>5. Giao task.</b> Driver gửi task tới các executor. 6 partition → 6 task, chạy song song trên 6 khe.' },
    { on: ['e0', 'e1', 'e2', 'slots', 'run'], text: '<b>6. Thực thi.</b> Executor đọc partition của mình, chạy code, có thể lưu dữ liệu vào bộ nhớ (cache) để dùng lại.' },
    { on: ['driver', 'a-r0', 'a-r1', 'a-r2'], text: '<b>7. Trả kết quả.</b> Kết quả từng task gửi về driver; driver tổng hợp và trả cho chương trình của bạn. Lưu ý: <code>collect()</code> kéo <i>toàn bộ</i> dữ liệu về driver, cẩn thận với dữ liệu lớn!' }
  ];
  var cur = 0;
  var timer = null;
  host.classList.add('vz-arch');

  var ex = [30, 120, 210];
  var svg = '<svg viewBox="0 0 640 300" style="width:100%;max-width:680px;display:block;margin:auto">' +
    '<defs><marker id="arrA" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0L10,5L0,10z" fill="#e25a1c"/></marker></defs>' +
    '<g data-k="driver"><rect x="20" y="95" width="170" height="120" rx="10"/><text x="105" y="120" text-anchor="middle" class="tt">Driver</text>' +
    '<text x="105" y="140" text-anchor="middle" class="ts">SparkSession · main()</text></g>' +
    '<g data-k="dag"><rect x="38" y="152" width="134" height="50" rx="6" class="inner"/><text x="105" y="172" text-anchor="middle" class="ts">DAG → Stage → Task</text>' +
    '<text x="105" y="190" text-anchor="middle" class="ts">⬚→⬚→⬚</text></g>' +
    '<g data-k="cm"><rect x="240" y="8" width="160" height="50" rx="10"/><text x="320" y="30" text-anchor="middle" class="tt">Cluster Manager</text>' +
    '<text x="320" y="47" text-anchor="middle" class="ts">YARN · K8s · Standalone</text></g>' +
    '<path data-k="a-dc" d="M150 95 L250 58" class="ar"/>';
  ex.forEach(function (y, i) {
    svg += '<g data-k="e' + i + '"><rect x="450" y="' + (y - 20) + '" width="170" height="74" rx="10"/>' +
      '<text x="535" y="' + (y - 2) + '" text-anchor="middle" class="tt">Executor ' + (i + 1) + '</text>' +
      '<g data-k="slots"><rect x="465" y="' + (y + 10) + '" width="66" height="30" rx="5" class="slot"/><rect x="539" y="' + (y + 10) + '" width="66" height="30" rx="5" class="slot"/>' +
      '<text x="498" y="' + (y + 30) + '" text-anchor="middle" class="ts sl">task ' + (i * 2 + 1) + '</text><text x="572" y="' + (y + 30) + '" text-anchor="middle" class="ts sl">task ' + (i * 2 + 2) + '</text></g></g>' +
      '<path data-k="a-c' + i + '" d="M400 40 L450 ' + (y + 10) + '" class="ar"/>' +
      '<path data-k="a-d' + i + '" d="M190 ' + (140 + i * 12) + ' L450 ' + (y + 17) + '" class="ar"/>' +
      '<path data-k="a-r' + i + '" d="M450 ' + (y + 30) + ' L190 ' + (170 + i * 12) + '" class="ar"/>';
  });
  svg += '<text data-k="run" x="535" y="290" text-anchor="middle" class="ts">⚙ đang chạy song song...</text></svg>';

  host.innerHTML = '<div class="vz-title">Một ứng dụng Spark chạy như thế nào?</div>' +
    '<p class="vz-sub">Bấm "Tiếp" để đi qua từng bước.</p>' + svg +
    '<div class="vz-controls"><button class="btn btn-sm prev" type="button">◀ Trước</button><button class="btn btn-sm btn-primary next" type="button">Tiếp ▶</button>' +
    '<button class="btn btn-sm auto" type="button">⏵ Tự chạy</button><span class="muted cnt" style="font-size:.85rem"></span></div>' +
    '<div class="vz-note"></div>' +
    '<style>' +
    '.vz-arch [data-k] rect{fill:#f4f5f8;stroke:#cfd3da;stroke-width:1.5;transition:all .3s}' +
    '.vz-arch [data-k] rect.inner{fill:#fff}.vz-arch .slot{fill:#fff!important}' +
    '.vz-arch .tt{font:700 14px system-ui;fill:#1f2430}.vz-arch .ts{font:12px system-ui;fill:#4a5160}' +
    '.vz-arch path.ar{stroke:#e25a1c;stroke-width:2;fill:none;marker-end:url(#arrA);opacity:0;transition:opacity .3s;stroke-dasharray:6 4;animation:dash 1s linear infinite}' +
    '.vz-arch [data-k].on>rect{fill:#fdf0e9;stroke:#e25a1c}.vz-arch path.ar.on{opacity:1}' +
    '.vz-arch [data-k="slots"].on .slot{fill:#e25a1c!important;stroke:#b8440f}.vz-arch [data-k="slots"].on .sl{fill:#fff;font-weight:700}' +
    '.vz-arch text[data-k="run"]{opacity:0}.vz-arch text[data-k="run"].on{opacity:1;fill:#e25a1c;font-weight:700}' +
    '</style>';

  function show() {
    var on = steps[cur].on;
    u.$all('[data-k]', host).forEach(function (n) { n.classList.toggle('on', on.indexOf(n.dataset.k) >= 0); });
    u.$('.vz-note', host).innerHTML = steps[cur].text;
    u.$('.cnt', host).textContent = 'Bước ' + (cur + 1) + '/' + steps.length;
    u.$('.prev', host).disabled = cur === 0;
    u.$('.next', host).disabled = cur === steps.length - 1;
  }
  u.$('.prev', host).addEventListener('click', function () { stop(); if (cur > 0) { cur--; show(); } });
  u.$('.next', host).addEventListener('click', function () { stop(); if (cur < steps.length - 1) { cur++; show(); } });
  function stop() { if (timer) { clearInterval(timer); timer = null; u.$('.auto', host).textContent = '⏵ Tự chạy'; } }
  u.$('.auto', host).addEventListener('click', function () {
    if (timer) return stop();
    if (cur === steps.length - 1) cur = -1;
    u.$('.auto', host).textContent = '⏸ Dừng';
    var tick = function () { if (!host.isConnected || cur >= steps.length - 1) return stop(); cur++; show(); };
    tick();
    timer = setInterval(tick, 2600);
  });
  show();
});
