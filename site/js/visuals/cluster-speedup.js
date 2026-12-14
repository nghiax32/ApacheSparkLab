/* Module 01: one machine vs a cluster processing the same data chunks in parallel. */
SparkLab.registerVisual('cluster-speedup', function (host, u) {
  var CHUNKS = 24;
  var MIN_PER_CHUNK = 2;
  var machines = 1;
  var running = false;

  host.innerHTML =
    '<div class="vz-title">Một máy hay nhiều máy?</div>' +
    '<p class="vz-sub">Dữ liệu được chia thành ' + CHUNKS + ' phần (partition). Mỗi máy xử lý 1 phần mất ' + MIN_PER_CHUNK + ' phút. Kéo thanh trượt để thêm máy rồi bấm Chạy.</p>' +
    '<div class="vz-controls"><label>Số máy: <input type="range" min="1" max="8" value="1" class="m"> <b class="mv">1</b></label>' +
    '<button class="btn btn-sm btn-primary run" type="button">▶ Chạy</button></div>' +
    '<div class="lanes"></div>' +
    '<div class="vz-stats"><div class="vz-stat">Thời gian<b class="t">–</b></div><div class="vz-stat">Nhanh hơn 1 máy<b class="sp">–</b></div><div class="vz-stat">Phần đã xử lý<b class="dn">0/' + CHUNKS + '</b></div></div>' +
    '<div class="vz-note">Spark làm đúng việc này: chia dữ liệu thành nhiều partition và giao cho nhiều executor xử lý cùng lúc.</div>';

  var lanes = u.$('.lanes', host);
  var slider = u.$('.m', host);

  function assignment() {
    var out = [];
    for (var k = 0; k < machines; k++) out.push([]);
    for (var c = 0; c < CHUNKS; c++) out[c % machines].push(c);
    return out;
  }

  function draw() {
    var a = assignment();
    lanes.innerHTML = a.map(function (list, k) {
      return '<div style="display:flex;align-items:center;gap:8px;margin:4px 0">' +
        '<span style="width:56px;font-size:.8rem;color:var(--muted);font-weight:600">Máy ' + (k + 1) + '</span>' +
        '<div class="chips">' + list.map(function (c) { return '<span class="chip" data-c="' + c + '">' + (c + 1) + '</span>'; }).join('') + '</div></div>';
    }).join('');
    u.$('.t', host).textContent = '–';
    u.$('.sp', host).textContent = '–';
    u.$('.dn', host).textContent = '0/' + CHUNKS;
  }

  slider.addEventListener('input', function () {
    if (running) { slider.value = machines; return; }
    machines = +slider.value;
    u.$('.mv', host).textContent = machines;
    draw();
  });

  u.$('.run', host).addEventListener('click', async function () {
    if (running) return;
    running = true;
    draw();
    var a = assignment();
    var rounds = Math.ceil(CHUNKS / machines);
    var done = 0;
    for (var r = 0; r < rounds; r++) {
      a.forEach(function (list, k) {
        var c = list[r];
        if (c === undefined) return;
        var chip = u.$('[data-c="' + c + '"]', lanes);
        chip.style.background = u.colors[k % u.colors.length];
        chip.style.color = '#fff';
        chip.classList.add('c-new');
        done += 1;
      });
      u.$('.t', host).textContent = ((r + 1) * MIN_PER_CHUNK) + ' phút';
      u.$('.dn', host).textContent = done + '/' + CHUNKS;
      await u.sleep(Math.max(120, 900 / rounds * 2));
    }
    var total = rounds * MIN_PER_CHUNK;
    u.$('.sp', host).textContent = '×' + (CHUNKS * MIN_PER_CHUNK / total).toFixed(1);
    u.$('.vz-note', host).innerHTML = machines === 1
      ? 'Một máy phải làm tuần tự cả ' + CHUNKS + ' phần: <b>' + total + ' phút</b>. Thử tăng số máy xem.'
      : machines + ' máy chạy song song, mỗi máy làm ~' + rounds + ' phần: chỉ còn <b>' + total + ' phút</b>. ' +
        'Ngoài đời không tăng tốc tuyệt đối như vậy vì còn chi phí điều phối và truyền dữ liệu qua mạng, nhưng ý tưởng là thế.';
    running = false;
  });

  draw();
});
