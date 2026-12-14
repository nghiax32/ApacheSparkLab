/*
 * Apache Spark Lab - core
 * Registry for modules, projects, glossary and visuals; hash router; progress storage;
 * page rendering; quiz engine; lightweight syntax highlighting.
 */
(function () {
  'use strict';

  var modules = [];
  var projects = [];
  var glossary = [];
  var visuals = {};
  var STORAGE_KEY = 'sparklab.progress.v1';

  /* ------------------------------------------------------------------ utils */

  function esc(s) {
    return String(s == null ? '' : s)
      .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  }

  function shuffle(arr) {
    for (var i = arr.length - 1; i > 0; i--) {
      var j = Math.floor(Math.random() * (i + 1));
      var t = arr[i]; arr[i] = arr[j]; arr[j] = t;
    }
    return arr;
  }

  function $(sel, root) { return (root || document).querySelector(sel); }
  function $all(sel, root) { return Array.prototype.slice.call((root || document).querySelectorAll(sel)); }

  function el(tag, attrs, html) {
    var node = document.createElement(tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        if (k === 'class') node.className = attrs[k];
        else if (k.indexOf('on') === 0) node.addEventListener(k.slice(2), attrs[k]);
        else node.setAttribute(k, attrs[k]);
      });
    }
    if (html != null) node.innerHTML = html;
    return node;
  }

  /* ------------------------------------------------------------ progress */

  function loadProgress() {
    try {
      var data = JSON.parse(localStorage.getItem(STORAGE_KEY));
      if (data && typeof data === 'object') return data;
    } catch (e) { /* ignore */ }
    return {};
  }

  var progress = loadProgress();

  function saveProgress() {
    try { localStorage.setItem(STORAGE_KEY, JSON.stringify(progress)); } catch (e) { /* ignore */ }
    renderSidebar();
    renderTopProgress();
  }

  function modProgress(id) {
    progress.modules = progress.modules || {};
    progress.modules[id] = progress.modules[id] || { read: false, quiz: null, ex: {} };
    return progress.modules[id];
  }

  function projProgress(id) {
    progress.projects = progress.projects || {};
    progress.projects[id] = progress.projects[id] || { steps: {} };
    return progress.projects[id];
  }

  /* A module counts as complete when the lesson is read, the quiz passed (>= 70%)
     and every exercise is ticked. */
  function moduleStatus(m) {
    var p = (progress.modules || {})[m.id];
    if (!p) return { pct: 0, done: false, started: false };
    var parts = 2 + m.exercises.length;
    var got = 0;
    if (p.read) got += 1;
    if (p.quiz && p.quiz.best / p.quiz.total >= 0.7) got += 1;
    m.exercises.forEach(function (ex) { if (p.ex && p.ex[ex.id]) got += 1; });
    return { pct: Math.round(got / parts * 100), done: got === parts, started: got > 0 };
  }

  function projectStatus(pr) {
    var p = (progress.projects || {})[pr.id];
    if (!p) return { pct: 0, done: false, started: false };
    var got = pr.steps.filter(function (s) { return p.steps[s.id]; }).length;
    return { pct: Math.round(got / pr.steps.length * 100), done: got === pr.steps.length, started: got > 0 };
  }

  /* ---------------------------------------------------------- highlighting */

  var PY_KW = 'and as assert break class continue def del elif else except False finally for from global if import in is lambda None nonlocal not or pass raise return True try while with yield'.split(' ');
  var SQL_KW = 'select from where group by order having join left right full outer inner on as and or not in is null count sum avg min max distinct limit with over partition rows between unbounded preceding following current row case when then else end desc asc create replace temp view insert into table union all'.split(' ');

  function highlight(code, lang) {
    var rules;
    if (lang === 'bash') {
      rules = [
        ['com', /#[^\n]*/y],
        ['str', /"(?:\\.|[^"\\])*"|'[^']*'/y],
        ['kw', /\b(?:pip|python3?|pytest|cd|source|export|java|brew|sudo|apt|xdg-open|open|mkdir|git)\b/y],
        ['num', /\B-{1,2}[a-zA-Z][\w-]*/y]
      ];
    } else if (lang === 'sql') {
      rules = [
        ['com', /--[^\n]*/y],
        ['str', /'(?:[^']|'')*'/y],
        ['num', /\b\d+(?:\.\d+)?\b/y],
        ['kw', new RegExp('\\b(?:' + SQL_KW.join('|') + ')\\b', 'iy')],
        ['fn', /\b[a-zA-Z_]\w*(?=\()/y]
      ];
    } else if (lang === 'text' || lang === 'output') {
      return esc(code);
    } else {
      rules = [
        ['com', /#[^\n]*/y],
        ['str', /[rfbu]{0,2}("""[\s\S]*?"""|'''[\s\S]*?'''|"(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*')/y],
        ['num', /\b\d+(?:\.\d+)?\b/y],
        ['kw', new RegExp('\\b(?:' + PY_KW.join('|') + ')\\b', 'y')],
        ['dec', /@\w+/y],
        ['fn', /\b[a-zA-Z_]\w*(?=\()/y]
      ];
    }
    var out = '';
    var i = 0;
    var plain = '';
    while (i < code.length) {
      var matched = false;
      for (var r = 0; r < rules.length; r++) {
        var re = rules[r][1];
        re.lastIndex = i;
        var m = re.exec(code);
        if (m && m[0].length) {
          // keyword/number rules must start at a word boundary relative to the previous char
          out += esc(plain); plain = '';
          out += '<span class="tok-' + rules[r][0] + '">' + esc(m[0]) + '</span>';
          i += m[0].length;
          matched = true;
          break;
        }
      }
      if (!matched) {
        // consume a whole identifier at once so rules never match mid-word
        var w = /[A-Za-z_\u00C0-\u1EF9][\w\u00C0-\u1EF9]*/y;
        w.lastIndex = i;
        var wm = w.exec(code);
        if (wm) { plain += wm[0]; i += wm[0].length; }
        else { plain += code[i]; i += 1; }
      }
    }
    return out + esc(plain);
  }

  function enhanceCode(root) {
    $all('pre[data-lang]', root).forEach(function (pre) {
      if (pre.dataset.done) return;
      pre.dataset.done = '1';
      var lang = pre.dataset.lang;
      var raw = pre.textContent.replace(/^\n+|\s+$/g, '');
      // strip common indentation so content files can indent freely
      var lines = raw.split('\n');
      var indent = Math.min.apply(null, lines.filter(function (l) { return l.trim(); })
        .map(function (l) { return l.match(/^ */)[0].length; }));
      if (indent > 0 && isFinite(indent)) raw = lines.map(function (l) { return l.slice(indent); }).join('\n');
      pre.innerHTML = '<code>' + highlight(raw, lang) + '</code>';
      pre.classList.add('code', 'lang-' + lang);
      var label = { python: 'Python', bash: 'Terminal', sql: 'SQL', output: 'Kết quả', text: 'Văn bản' }[lang] || lang;
      var wrap = el('div', { class: 'code-wrap' + (lang === 'output' ? ' is-output' : '') });
      pre.parentNode.insertBefore(wrap, pre);
      var head = el('div', { class: 'code-head' }, '<span>' + esc(label) + '</span>');
      if (lang !== 'output') {
        var btn = el('button', { class: 'copy-btn', type: 'button' }, 'Sao chép');
        btn.addEventListener('click', function () {
          var done = function () { btn.textContent = 'Đã chép ✓'; setTimeout(function () { btn.textContent = 'Sao chép'; }, 1500); };
          if (navigator.clipboard && window.isSecureContext) navigator.clipboard.writeText(raw).then(done, fallback);
          else fallback();
          function fallback() {
            var ta = el('textarea'); ta.value = raw; document.body.appendChild(ta); ta.select();
            try { document.execCommand('copy'); done(); } catch (e) { /* ignore */ }
            ta.remove();
          }
        });
        head.appendChild(btn);
      }
      wrap.appendChild(head);
      wrap.appendChild(pre);
    });
  }

  function mountVisuals(root) {
    $all('[data-visual]', root).forEach(function (host) {
      var name = host.dataset.visual;
      host.classList.add('visual');
      if (!visuals[name]) {
        host.innerHTML = '<p class="muted">Không tìm thấy minh hoạ "' + esc(name) + '".</p>';
        return;
      }
      try { visuals[name](host, SparkLab.util); }
      catch (e) { host.innerHTML = '<p class="muted">Lỗi khi tải minh hoạ: ' + esc(e.message) + '</p>'; }
    });
  }

  function enhance(root) {
    mountVisuals(root);
    enhanceCode(root);
  }

  /* -------------------------------------------------------------- layout */

  function statusIcon(st) {
    if (st.done) return '<span class="st st-done" title="Hoàn thành">✓</span>';
    if (st.started) return '<span class="st st-part" title="' + st.pct + '%">' + '<i style="--p:' + st.pct + '"></i></span>';
    return '<span class="st st-none"></span>';
  }

  function renderSidebar() {
    var nav = $('#sidebar');
    if (!nav) return;
    var route = parseRoute();
    var html = '<div class="nav-group">';
    html += navLink('#/', '🏠 Trang chủ', route.page === 'home');
    html += navLink('#/setup', '🛠️ Cài đặt môi trường', route.page === 'setup');
    html += '</div><div class="nav-title">Bài học</div><div class="nav-group">';
    modules.forEach(function (m) {
      var active = route.page === 'module' && route.id === m.id;
      html += '<a class="nav-link' + (active ? ' active' : '') + '" href="#/module/' + m.id + '">' +
        statusIcon(moduleStatus(m)) + '<span class="nav-num">' + pad(m.order) + '</span><span>' + esc(m.title) + '</span></a>';
    });
    html += '</div><div class="nav-title">Bài tập lớn</div><div class="nav-group">';
    projects.forEach(function (p) {
      var active = route.page === 'project' && route.id === p.id;
      html += '<a class="nav-link' + (active ? ' active' : '') + '" href="#/project/' + p.id + '">' +
        statusIcon(projectStatus(p)) + '<span class="nav-num">' + esc(p.short) + '</span><span>' + esc(p.title) + '</span></a>';
    });
    html += '</div><div class="nav-group nav-bottom">';
    html += navLink('#/glossary', '📖 Thuật ngữ', route.page === 'glossary');
    html += '</div>';
    nav.innerHTML = html;
  }

  function navLink(href, label, active) {
    return '<a class="nav-link' + (active ? ' active' : '') + '" href="' + href + '">' + label + '</a>';
  }

  function pad(n) { return (n < 10 ? '0' : '') + n; }

  function overallPct() {
    var items = modules.map(moduleStatus).concat(projects.map(projectStatus));
    if (!items.length) return 0;
    return Math.round(items.reduce(function (a, s) { return a + s.pct; }, 0) / items.length);
  }

  function renderTopProgress() {
    var box = $('#topProgress');
    if (!box) return;
    var pct = overallPct();
    box.innerHTML = '<span class="tp-label">Tiến độ</span><span class="tp-bar"><i style="width:' + pct + '%"></i></span><span class="tp-val">' + pct + '%</span>';
  }

  /* -------------------------------------------------------------- router */

  function parseRoute() {
    var h = (location.hash || '#/').replace(/^#\/?/, '');
    var parts = h.split('/').filter(Boolean);
    if (!parts.length) return { page: 'home' };
    if (parts[0] === 'module') return { page: 'module', id: parts[1], tab: parts[2] || 'lesson' };
    if (parts[0] === 'project') return { page: 'project', id: parts[1] };
    if (parts[0] === 'setup') return { page: 'setup' };
    if (parts[0] === 'glossary') return { page: 'glossary' };
    return { page: 'notfound' };
  }

  function render() {
    var route = parseRoute();
    var app = $('#app');
    var prevKey = app.dataset.key;
    var key = route.page + ':' + (route.id || '');
    var page;
    if (route.page === 'home') page = renderHome();
    else if (route.page === 'setup') page = renderSetup();
    else if (route.page === 'glossary') page = renderGlossary();
    else if (route.page === 'module') page = renderModule(route);
    else if (route.page === 'project') page = renderProject(route);
    else page = el('div', { class: 'page' }, '<h1>Không tìm thấy trang</h1><p><a href="#/">Về trang chủ</a></p>');
    app.innerHTML = '';
    app.appendChild(page);
    app.dataset.key = key;
    if (prevKey !== key) window.scrollTo(0, 0);
    document.body.classList.remove('nav-open');
    renderSidebar();
    renderTopProgress();
  }

  /* ---------------------------------------------------------------- home */

  function renderHome() {
    var page = el('div', { class: 'page home' });
    var next = modules.filter(function (m) { return !moduleStatus(m).done; })[0];
    var html = '' +
      '<section class="hero">' +
      '  <div class="hero-text">' +
      '    <p class="eyebrow">Khoá học tự học · PySpark · miễn phí · chạy offline</p>' +
      '    <h1>Học Apache Spark từ con số 0, bằng hình ảnh và thực hành</h1>' +
      '    <p class="lead">10 module đi từ khái niệm đến streaming. Mỗi module có minh hoạ tương tác để <em>thấy</em> Spark chạy thế nào, ' +
      '    bài kiểm tra nhanh, và bài tập code được chấm tự động bằng <code>pytest</code>. Cuối khoá là 3 bài tập lớn trên dữ liệu thực tế.</p>' +
      '    <div class="hero-actions">' +
      (next ? '<a class="btn btn-primary" href="#/module/' + next.id + '">' + (moduleStatus(next).started ? 'Học tiếp: ' : 'Bắt đầu: ') + esc(next.title) + ' →</a>'
        : '<a class="btn btn-primary" href="#/project/' + (projects[0] ? projects[0].id : '') + '">Làm bài tập lớn →</a>') +
      '      <a class="btn" href="#/setup">Cài đặt môi trường</a>' +
      '    </div>' +
      '  </div>' +
      '  <div class="hero-art" aria-hidden="true">' + heroArt() + '</div>' +
      '</section>' +
      '<section class="how">' +
      '  <h2>Cách học hiệu quả với lab này</h2>' +
      '  <ol class="steps-row">' +
      '    <li><b>1. Đọc &amp; nghịch</b><span>Đọc bài học, bấm vào các minh hoạ để xem dữ liệu di chuyển ra sao.</span></li>' +
      '    <li><b>2. Kiểm tra nhanh</b><span>Làm quiz cuối bài; đạt từ 70% là qua.</span></li>' +
      '    <li><b>3. Viết code</b><span>Làm bài tập trong <code>labs/exercises/</code>, chạy <code>pytest</code> đến khi xanh.</span></li>' +
      '    <li><b>4. Tổng hợp</b><span>Sau module 10, làm 3 bài tập lớn để ghép mọi thứ lại.</span></li>' +
      '  </ol>' +
      '</section>' +
      '<section><h2>Lộ trình bài học</h2><div class="cards">';
    modules.forEach(function (m) {
      var st = moduleStatus(m);
      html += '<a class="card" href="#/module/' + m.id + '">' +
        '<div class="card-top"><span class="card-num">Module ' + pad(m.order) + '</span><span class="card-meta">' + esc(m.duration) + '</span></div>' +
        '<h3>' + esc(m.title) + '</h3><p>' + esc(m.subtitle) + '</p>' +
        '<div class="card-bar"><i style="width:' + st.pct + '%"></i></div>' +
        '<div class="card-foot">' + (st.done ? '✓ Hoàn thành' : st.started ? 'Đang học · ' + st.pct + '%' : 'Chưa bắt đầu') + '</div></a>';
    });
    html += '</div></section><section><h2>Bài tập lớn</h2><div class="cards cards-3">';
    projects.forEach(function (p) {
      var st = projectStatus(p);
      html += '<a class="card card-project" href="#/project/' + p.id + '">' +
        '<div class="card-top"><span class="card-num">' + esc(p.short) + '</span><span class="card-meta">' + esc(p.duration) + '</span></div>' +
        '<h3>' + esc(p.title) + '</h3><p>' + esc(p.subtitle) + '</p>' +
        '<div class="tags">' + p.skills.map(function (s) { return '<span class="tag">' + esc(s) + '</span>'; }).join('') + '</div>' +
        '<div class="card-bar"><i style="width:' + st.pct + '%"></i></div></a>';
    });
    html += '</div></section>' +
      '<section class="reset-box"><p class="muted">Tiến độ được lưu trong trình duyệt này (localStorage). ' +
      '<button class="link-btn" id="resetProgress" type="button">Xoá toàn bộ tiến độ</button></p></section>';
    page.innerHTML = html;
    $('#resetProgress', page).addEventListener('click', function () {
      if (confirm('Xoá toàn bộ tiến độ học? Thao tác này không hoàn tác được.')) {
        progress = {};
        saveProgress();
        render();
      }
    });
    return page;
  }

  function heroArt() {
    // decorative: driver distributing partitions to executors
    var s = '<svg viewBox="0 0 320 220" class="hero-svg">';
    s += '<rect x="120" y="10" width="80" height="40" rx="8" class="ha-driver"/><text x="160" y="35" text-anchor="middle" class="ha-t">Driver</text>';
    var xs = [20, 120, 220];
    xs.forEach(function (x, i) {
      s += '<path d="M160 50 C160 80 ' + (x + 40) + ' 80 ' + (x + 40) + ' 110" class="ha-line" style="animation-delay:' + (i * 0.4) + 's"/>';
      s += '<rect x="' + x + '" y="110" width="80" height="96" rx="8" class="ha-exec"/>';
      s += '<text x="' + (x + 40) + '" y="128" text-anchor="middle" class="ha-t small">Executor ' + (i + 1) + '</text>';
      for (var k = 0; k < 3; k++) {
        s += '<rect x="' + (x + 12) + '" y="' + (138 + k * 20) + '" width="56" height="14" rx="3" class="ha-part" style="animation-delay:' + ((i * 3 + k) * 0.25) + 's"/>';
      }
    });
    return s + '</svg>';
  }

  /* --------------------------------------------------------------- setup */

  function renderSetup() {
    var page = el('div', { class: 'page prose' });
    page.innerHTML = SparkLab.setupHtml;
    enhance(page);
    return page;
  }

  /* ------------------------------------------------------------ glossary */

  function renderGlossary() {
    var page = el('div', { class: 'page prose' });
    page.innerHTML = '<h1>Thuật ngữ</h1><p class="lead">Các khái niệm hay gặp khi học Spark, giải thích ngắn gọn.</p>' +
      '<input class="search" id="gsearch" type="search" placeholder="Tìm thuật ngữ... (ví dụ: shuffle)">' +
      '<dl class="glossary" id="glist"></dl>';
    var list = $('#glist', page);
    function draw(q) {
      q = (q || '').toLowerCase();
      var items = glossary.slice().sort(function (a, b) { return a.term.localeCompare(b.term); })
        .filter(function (g) { return !q || (g.term + ' ' + g.def).toLowerCase().indexOf(q) >= 0; });
      list.innerHTML = items.map(function (g) {
        return '<dt id="g-' + esc(slug(g.term)) + '">' + esc(g.term) + (g.module ? ' <a class="tag" href="#/module/' + g.module + '">' + esc(g.module.toUpperCase()) + '</a>' : '') + '</dt><dd>' + g.def + '</dd>';
      }).join('') || '<p class="muted">Không có kết quả.</p>';
    }
    draw('');
    $('#gsearch', page).addEventListener('input', function (e) { draw(e.target.value); });
    return page;
  }

  function slug(s) { return String(s).toLowerCase().replace(/[^a-z0-9]+/g, '-'); }

  /* -------------------------------------------------------------- module */

  function renderModule(route) {
    var m = modules.filter(function (x) { return x.id === route.id; })[0];
    if (!m) return el('div', { class: 'page' }, '<h1>Không tìm thấy module</h1>');
    var idx = modules.indexOf(m);
    var page = el('div', { class: 'page module' });
    var tabs = [['lesson', 'Bài học'], ['quiz', 'Kiểm tra nhanh'], ['exercises', 'Bài tập thực hành']];
    var p = modProgress(m.id);
    var tabState = {
      lesson: p.read,
      quiz: p.quiz && p.quiz.best / p.quiz.total >= 0.7,
      exercises: m.exercises.every(function (ex) { return p.ex[ex.id]; })
    };
    var head = '<div class="module-head">' +
      '<p class="eyebrow">Module ' + pad(m.order) + ' · ' + esc(m.duration) + ' · ' + esc(m.level) + '</p>' +
      '<h1>' + esc(m.title) + '</h1><p class="lead">' + esc(m.subtitle) + '</p>' +
      '<div class="tabs" role="tablist">' + tabs.map(function (t) {
        return '<a role="tab" class="tab' + (route.tab === t[0] ? ' active' : '') + '" href="#/module/' + m.id + '/' + t[0] + '">' +
          t[1] + (tabState[t[0]] ? ' <span class="tab-ok">✓</span>' : '') + '</a>';
      }).join('') + '</div></div>';
    page.innerHTML = head;
    var body = el('div', { class: 'tab-body' });
    page.appendChild(body);
    if (route.tab === 'quiz') renderQuiz(m, body);
    else if (route.tab === 'exercises') renderExercises(m, body);
    else renderLesson(m, body);

    var nav = el('div', { class: 'pager' });
    var prev = modules[idx - 1];
    var nxt = modules[idx + 1];
    nav.innerHTML = (prev ? '<a class="btn" href="#/module/' + prev.id + '">← ' + esc(prev.title) + '</a>' : '<span></span>') +
      (nxt ? '<a class="btn" href="#/module/' + nxt.id + '">' + esc(nxt.title) + ' →</a>'
        : '<a class="btn" href="#/project/' + (projects[0] ? projects[0].id : '') + '">Bài tập lớn →</a>');
    page.appendChild(nav);
    return page;
  }

  function renderLesson(m, body) {
    var html = '<div class="lesson-grid"><div class="prose">';
    html += '<div class="objectives"><h2>Sau bài này bạn sẽ</h2><ul>' +
      m.objectives.map(function (o) { return '<li>' + o + '</li>'; }).join('') + '</ul></div>';
    m.sections.forEach(function (s, i) {
      html += '<section id="sec-' + i + '"><h2>' + esc(s.title) + '</h2>' + s.html + '</section>';
    });
    if (m.summary && m.summary.length) {
      html += '<section class="summary"><h2>Ghi nhớ</h2><ul>' + m.summary.map(function (x) { return '<li>' + x + '</li>'; }).join('') + '</ul></section>';
    }
    var p = modProgress(m.id);
    html += '<div class="done-box">' + (p.read
      ? '<p>✓ Bạn đã đánh dấu đọc xong bài này.</p><a class="btn btn-primary" href="#/module/' + m.id + '/quiz">Làm bài kiểm tra →</a>'
      : '<button class="btn btn-primary" id="markRead" type="button">Tôi đã đọc xong bài học</button>') + '</div>';
    html += '</div><aside class="toc"><div class="toc-inner"><b>Nội dung</b>' +
      m.sections.map(function (s, i) { return '<a href="javascript:void 0" data-sec="' + i + '">' + esc(s.title) + '</a>'; }).join('') +
      '</div></aside></div>';
    body.innerHTML = html;
    var btn = $('#markRead', body);
    if (btn) btn.addEventListener('click', function () { p.read = true; saveProgress(); render(); });
    $all('[data-sec]', body).forEach(function (a) {
      a.addEventListener('click', function () {
        var target = document.getElementById('sec-' + a.dataset.sec);
        if (target) target.scrollIntoView({ behavior: 'smooth', block: 'start' });
      });
    });
    enhance(body);
  }

  function renderQuiz(m, body) {
    var p = modProgress(m.id);
    var answers = {};
    var html = '<div class="prose quiz">';
    html += '<p class="muted">' + m.quiz.length + ' câu hỏi. Chọn đáp án rồi bấm <b>Nộp bài</b>. Đạt từ 70% để hoàn thành phần này.' +
      (p.quiz ? ' Điểm cao nhất của bạn: <b>' + p.quiz.best + '/' + p.quiz.total + '</b>.' : '') + '</p>';
    m.quiz.forEach(function (q, qi) {
      html += '<div class="q" data-q="' + qi + '"><div class="q-title"><span class="q-num">' + (qi + 1) + '</span><div>' + q.q + '</div></div>';
      if (q.code) html += '<pre data-lang="' + (q.lang || 'python') + '">' + esc(q.code) + '</pre>';
      // show options in a random order so the answer position carries no hint
      html += '<div class="opts">' + shuffle(q.options.map(function (_, oi) { return oi; })).map(function (oi) {
        return '<label class="opt"><input type="radio" name="q' + qi + '" value="' + oi + '"><span>' + q.options[oi] + '</span></label>';
      }).join('') + '</div><div class="q-explain" hidden></div></div>';
    });
    html += '<div class="quiz-actions"><button class="btn btn-primary" id="submitQuiz" type="button">Nộp bài</button>' +
      '<button class="btn" id="retryQuiz" type="button" hidden>Làm lại</button><span id="quizScore" class="quiz-score"></span></div></div>';
    body.innerHTML = html;
    enhanceCode(body);
    $all('input[type=radio]', body).forEach(function (inp) {
      inp.addEventListener('change', function () { answers[inp.name.slice(1)] = +inp.value; });
    });
    $('#submitQuiz', body).addEventListener('click', function () {
      var unanswered = m.quiz.filter(function (_, i) { return answers[i] === undefined; }).length;
      if (unanswered && !confirm('Còn ' + unanswered + ' câu chưa trả lời. Vẫn nộp bài?')) return;
      var score = 0;
      m.quiz.forEach(function (q, qi) {
        var box = $('.q[data-q="' + qi + '"]', body);
        var ok = answers[qi] === q.answer;
        if (ok) score += 1;
        box.classList.add(ok ? 'is-right' : 'is-wrong');
        $all('.opt', box).forEach(function (lab) {
          var oi = +$('input', lab).value;
          if (oi === q.answer) lab.classList.add('opt-right');
          else if (oi === answers[qi]) lab.classList.add('opt-wrong');
          $('input', lab).disabled = true;
        });
        var ex = $('.q-explain', box);
        ex.hidden = false;
        ex.innerHTML = '<b>' + (ok ? '✓ Chính xác.' : '✗ Chưa đúng.') + '</b> ' + (q.explain || '');
      });
      var total = m.quiz.length;
      var best = Math.max(score, p.quiz ? p.quiz.best : 0);
      p.quiz = { best: best, total: total, last: score };
      saveProgress();
      var pass = score / total >= 0.7;
      $('#quizScore', body).innerHTML = 'Điểm: <b>' + score + '/' + total + '</b> ' +
        (pass ? '🎉 Đạt! <a href="#/module/' + m.id + '/exercises">Sang bài tập thực hành →</a>' : '· Cần đạt ' + Math.ceil(total * 0.7) + ' câu. Đọc lại phần giải thích rồi thử lại nhé.');
      $('#submitQuiz', body).hidden = true;
      $('#retryQuiz', body).hidden = false;
      // refresh the tab check marks without re-rendering the quiz
      var tab = $all('.tab', document)[1];
      if (pass && tab && !$('.tab-ok', tab)) tab.insertAdjacentHTML('beforeend', ' <span class="tab-ok">✓</span>');
    });
    $('#retryQuiz', body).addEventListener('click', function () { renderQuiz(m, body); });
  }

  function renderExercises(m, body) {
    var p = modProgress(m.id);
    var file = m.lab;
    var html = '<div class="prose">' +
      '<div class="lab-box"><h2>Chuẩn bị</h2>' +
      '<p>Bài tập của module này nằm trong <code>labs/exercises/' + file + '.py</code>. Mỗi bài là một hàm có đánh dấu <code>TODO</code>: ' +
      'hãy thay dòng <code>raise NotImplementedError</code> bằng code của bạn. Test tương ứng ở <code>labs/tests/test_' + file + '.py</code>.</p>' +
      '<pre data-lang="bash">cd labs\nsource .venv/bin/activate\npytest tests/test_' + file + '.py -v</pre>' +
      '<p class="muted">Chưa cài môi trường? Xem <a href="#/setup">hướng dẫn cài đặt</a>. ' +
      'Bí quá thì xem lời giải mẫu ở <code>labs/solutions/' + file + '.py</code>, nhưng hãy thử tự làm trước ít nhất 15 phút.</p></div>';
    m.exercises.forEach(function (ex) {
      var done = !!p.ex[ex.id];
      var testK = ex.test || ex.func;
      html += '<div class="exercise' + (done ? ' is-done' : '') + '">' +
        '<div class="ex-head"><span class="ex-id">Bài ' + esc(ex.id) + '</span><h3>' + esc(ex.title) + '</h3>' +
        '<span class="level level-' + esc(ex.level) + '">' + esc({ easy: 'Dễ', medium: 'Vừa', hard: 'Khó' }[ex.level] || ex.level) + '</span></div>' +
        '<p class="ex-func">Hàm: <code>' + esc(ex.func) + '</code></p>' + ex.html +
        (ex.hints && ex.hints.length ? '<details><summary>💡 Gợi ý</summary><ol>' + ex.hints.map(function (h) { return '<li>' + h + '</li>'; }).join('') + '</ol></details>' : '') +
        '<pre data-lang="bash">pytest tests/test_' + file + '.py -k ' + esc(testK) + '</pre>' +
        '<label class="ex-check"><input type="checkbox" data-ex="' + esc(ex.id) + '"' + (done ? ' checked' : '') + '> Test đã pass, tôi hoàn thành bài này</label>' +
        '</div>';
    });
    html += '</div>';
    body.innerHTML = html;
    enhance(body);
    $all('input[data-ex]', body).forEach(function (cb) {
      cb.addEventListener('change', function () {
        p.ex[cb.dataset.ex] = cb.checked;
        cb.closest('.exercise').classList.toggle('is-done', cb.checked);
        saveProgress();
      });
    });
  }

  /* ------------------------------------------------------------- project */

  function renderProject(route) {
    var pr = projects.filter(function (x) { return x.id === route.id; })[0];
    if (!pr) return el('div', { class: 'page' }, '<h1>Không tìm thấy bài tập lớn</h1>');
    var p = projProgress(pr.id);
    var page = el('div', { class: 'page prose project' });
    var html = '<p class="eyebrow">' + esc(pr.short) + ' · ' + esc(pr.duration) + ' · Dùng kiến thức module ' + esc(pr.modules) + '</p>' +
      '<h1>' + esc(pr.title) + '</h1><p class="lead">' + esc(pr.subtitle) + '</p>' +
      '<div class="tags">' + pr.skills.map(function (s) { return '<span class="tag">' + esc(s) + '</span>'; }).join('') + '</div>' +
      pr.intro;
    html += '<h2>Các bước thực hiện</h2><p class="muted">Đánh dấu từng bước khi test tương ứng đã pass.</p><div class="steps">';
    pr.steps.forEach(function (s, i) {
      var done = !!p.steps[s.id];
      html += '<div class="step' + (done ? ' is-done' : '') + '"><div class="step-num">' + (i + 1) + '</div><div class="step-body">' +
        '<h3>' + esc(s.title) + ' <code class="fn">' + esc(s.func) + '</code></h3>' + s.html +
        (s.hints ? '<details><summary>💡 Gợi ý</summary><ol>' + s.hints.map(function (h) { return '<li>' + h + '</li>'; }).join('') + '</ol></details>' : '') +
        '<label class="ex-check"><input type="checkbox" data-step="' + esc(s.id) + '"' + (done ? ' checked' : '') + '> Hoàn thành</label>' +
        '</div></div>';
    });
    html += '</div>' + (pr.outro || '');
    page.innerHTML = html;
    enhance(page);
    $all('input[data-step]', page).forEach(function (cb) {
      cb.addEventListener('change', function () {
        p.steps[cb.dataset.step] = cb.checked;
        cb.closest('.step').classList.toggle('is-done', cb.checked);
        saveProgress();
      });
    });
    return page;
  }

  /* --------------------------------------------------------------- public */

  window.SparkLab = {
    registerModule: function (m) {
      m.exercises = m.exercises || [];
      m.quiz = m.quiz || [];
      modules.push(m);
      modules.sort(function (a, b) { return a.order - b.order; });
    },
    registerProject: function (p) { projects.push(p); projects.sort(function (a, b) { return a.order - b.order; }); },
    registerGlossary: function (items) { glossary = glossary.concat(items); },
    registerVisual: function (name, mount) { visuals[name] = mount; },
    setupHtml: '',
    util: {
      esc: esc,
      el: el,
      $: $,
      $all: $all,
      highlight: highlight,
      enhanceCode: enhanceCode,
      // fixed palette used by visuals for keys/partitions
      colors: ['#e25a1c', '#2b7bb9', '#2e9e6a', '#8e5cc4', '#d4a017', '#c2407a', '#4a9aa8', '#7a7a7a'],
      sleep: function (ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
    },
    start: function () {
      window.addEventListener('hashchange', render);
      $('#menuBtn').addEventListener('click', function () { document.body.classList.toggle('nav-open'); });
      render();
    }
  };
})();
