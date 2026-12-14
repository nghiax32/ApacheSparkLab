SparkLab.setupHtml = `
<h1>Cài đặt môi trường</h1>
<p class="lead">Website này chạy ngay trong trình duyệt. Để làm bài tập, bạn cần Python, Java và PySpark trên máy. Mất khoảng 10-15 phút.</p>

<h2>1. Cài Java 17</h2>
<p>Spark chạy trên JVM. Java 17 dùng được cho cả Spark 3.5 và Spark 4.x.</p>
<pre data-lang="bash">
# Ubuntu / Debian
sudo apt install openjdk-17-jdk

# macOS (Homebrew)
brew install openjdk@17

# Kiểm tra
java -version
</pre>
<p>Windows: tải bản cài <b>Temurin 17</b> từ adoptium.net, nhớ chọn tuỳ chọn đặt biến <code>JAVA_HOME</code>. Trên Windows nên dùng WSL2 (Ubuntu) để tránh các lỗi đường dẫn và <code>winutils</code>.</p>

<h2>2. Cài Python 3.9+ và PySpark</h2>
<pre data-lang="bash">
cd labs
python3 -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .venv\\Scripts\\Activate.ps1
pip install -r requirements.txt  # pyspark + pytest
</pre>

<h2>3. Kiểm tra</h2>
<pre data-lang="bash">
python -c "import pyspark; print(pyspark.__version__)"
pytest --solutions -q            # chạy test với lời giải mẫu: mọi test phải pass
</pre>
<pre data-lang="output">
..............................................                           [100%]
46 passed in 35.2s
</pre>
<p>Nếu thấy <code>46 passed</code>, môi trường đã sẵn sàng.</p>

<h2>4. Cấu trúc thư mục bài tập</h2>
<pre data-lang="text">
labs/
├── exercises/      ← BẠN LÀM BÀI Ở ĐÂY (m01_intro.py ... m10_streaming.py)
├── solutions/      ← lời giải mẫu (xem khi bí)
├── tests/          ← test tự động cho từng module
├── projects/       ← 3 bài tập lớn (pipeline.py = bài làm, solution.py = lời giải)
├── data/           ← dữ liệu mẫu + script sinh dữ liệu
└── conftest.py     ← SparkSession dùng chung cho test
</pre>

<h2>5. Quy trình làm bài</h2>
<ol>
  <li>Đọc bài học và làm quiz trên website.</li>
  <li>Mở file bài tập, ví dụ <code>labs/exercises/m03_rdd.py</code>. Mỗi hàm có docstring mô tả yêu cầu và dòng <code>raise NotImplementedError</code> để bạn thay bằng code.</li>
  <li>Chạy test của module:
<pre data-lang="bash">
pytest tests/test_m03_rdd.py -v                     # cả module
pytest tests/test_m03_rdd.py -k word_count_rdd -v   # một bài
</pre></li>
  <li>Test đỏ → đọc thông báo lỗi, sửa, chạy lại. Test xanh → tích "hoàn thành" trên website.</li>
</ol>

<h2>6. Thử nghiệm tự do</h2>
<pre data-lang="bash">
pyspark          # shell tương tác, đã có sẵn biến spark và sc
</pre>
<p>Khi shell đang chạy, mở <code>http://localhost:4040</code> để xem Spark UI. Bạn cũng có thể dùng Jupyter: <code>pip install jupyter</code> rồi tạo SparkSession trong notebook.</p>

<h2>Lỗi thường gặp</h2>
<table class="tbl">
  <tr><th>Lỗi</th><th>Cách xử lý</th></tr>
  <tr><td><code>JAVA_HOME is not set</code> / <code>Java gateway process exited</code></td><td>Chưa cài Java hoặc chưa đặt <code>JAVA_HOME</code>. Ví dụ: <code>export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64</code>.</td></tr>
  <tr><td><code>UnsupportedClassVersionError</code></td><td>Phiên bản Java không hợp với Spark. Dùng Java 17.</td></tr>
  <tr><td>Test chạy rất chậm lần đầu</td><td>Bình thường: khởi động JVM và SparkSession mất 5-15 giây, chỉ một lần cho cả phiên test.</td></tr>
  <tr><td><code>Python worker failed to connect back</code></td><td>Đặt <code>export PYSPARK_PYTHON=python3</code> (hoặc đường dẫn python trong venv).</td></tr>
  <tr><td>Cảnh báo <code>WARN NativeCodeLoader</code>, <code>WARN Utils: hostname resolves to a loopback</code></td><td>Có thể bỏ qua.</td></tr>
</table>
`;
