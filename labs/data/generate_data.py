"""Sinh bộ dữ liệu mẫu cho Apache Spark Lab.

Dữ liệu được sinh ngẫu nhiên với seed cố định, nên chạy lại luôn cho cùng kết quả.

    python data/generate_data.py
"""
import csv
import json
import os
import random
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
rng = random.Random(42)

CITIES = ["Hà Nội", "TP.HCM", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Huế"]
FIRST = ["An", "Bình", "Chi", "Dũng", "Giang", "Hà", "Hùng", "Khánh", "Lan", "Linh",
         "Long", "Mai", "Minh", "Nam", "Ngọc", "Phong", "Quân", "Sơn", "Thảo", "Trang",
         "Tuấn", "Vân", "Việt", "Yến"]
LAST = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng", "Bùi", "Đỗ"]

PRODUCTS = [
    ("Điện tử", ["Tai nghe", "Bàn phím", "Chuột", "Màn hình", "Loa", "Sạc dự phòng"]),
    ("Sách", ["Sách Spark", "Sách Python", "Sách SQL", "Tiểu thuyết", "Truyện tranh"]),
    ("Thời trang", ["Áo thun", "Quần jean", "Giày", "Mũ", "Balo"]),
    ("Gia dụng", ["Nồi cơm", "Ấm đun", "Quạt", "Đèn bàn", "Bình nước"]),
]


def path(*parts):
    p = os.path.join(HERE, *parts)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    return p


def write_csv(file, header, rows):
    with open(path(file), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


def gen_people():
    rows = []
    for i in range(1, 51):
        name = f"{rng.choice(LAST)} {rng.choice(FIRST)}"
        rows.append((i, name, rng.randint(15, 65), rng.choice(CITIES)))
    write_csv("people.csv", ["id", "name", "age", "city"], rows)


def gen_employees():
    depts = ["Engineering", "Sales", "Marketing", "HR", "Finance"]
    rows = []
    for i in range(1, 41):
        dept = rng.choice(depts)
        base = {"Engineering": 2800, "Sales": 1800, "Marketing": 1700, "HR": 1400, "Finance": 2200}[dept]
        salary = base + rng.randint(-600, 1800)
        bonus = rng.choice([None, None, rng.randint(100, 900)])
        rows.append((i, f"{rng.choice(LAST)} {rng.choice(FIRST)}", dept, salary,
                     "" if bonus is None else bonus, rng.randint(22, 60)))
    write_csv("employees.csv", ["id", "name", "dept", "salary", "bonus", "age"], rows)


def gen_sales():
    customers = []
    for cid in range(1, 201):
        customers.append((cid, f"{rng.choice(LAST)} {rng.choice(FIRST)}", rng.choice(CITIES),
                          (datetime(2023, 1, 1) + timedelta(days=rng.randint(0, 700))).date().isoformat()))
    write_csv("sales/customers.csv", ["customer_id", "name", "city", "signup_date"], customers)

    products = []
    pid = 1
    for category, names in PRODUCTS:
        for n in names:
            products.append((pid, n, category, round(rng.uniform(5, 300), 2)))
            pid += 1
    write_csv("sales/products.csv", ["product_id", "product_name", "category", "unit_price"], products)

    orders = []
    start = datetime(2025, 1, 1)
    for oid in range(1, 5001):
        ts = start + timedelta(minutes=rng.randint(0, 365 * 24 * 60))
        cid = rng.randint(1, 200)
        # Dữ liệu "bẩn" có chủ đích để luyện làm sạch
        if rng.random() < 0.01:
            cid = ""
        qty = rng.choice([1, 1, 1, 2, 2, 3, 4, 5])
        if rng.random() < 0.01:
            qty = rng.choice([0, -1])
        discount = rng.choice([0.0, 0.0, 0.0, 0.05, 0.1, 0.2])
        orders.append((oid, cid, rng.randint(1, len(products)), qty, discount, ts.strftime("%Y-%m-%d %H:%M:%S")))
    # Một vài đơn bị trùng lặp
    orders += [orders[i] for i in rng.sample(range(len(orders)), 25)]
    write_csv("sales/orders.csv", ["order_id", "customer_id", "product_id", "quantity", "discount", "order_ts"], orders)


def gen_logs():
    endpoints = ["/", "/home", "/products", "/products/42", "/products/7", "/cart", "/checkout",
                 "/login", "/logout", "/api/search", "/api/recommend", "/about", "/static/app.js"]
    weights = [10, 8, 14, 5, 5, 6, 3, 4, 2, 9, 4, 2, 12]
    ips = [f"10.0.{rng.randint(0, 9)}.{rng.randint(1, 254)}" for _ in range(120)]
    lines = []
    t = datetime(2026, 12, 1, 0, 0, 0)
    for _ in range(6000):
        t += timedelta(seconds=rng.randint(1, 40))
        ip = rng.choice(ips)
        method = "POST" if rng.random() < 0.12 else "GET"
        ep = rng.choices(endpoints, weights)[0]
        r = rng.random()
        status = 200 if r < 0.86 else (304 if r < 0.9 else (404 if r < 0.95 else (500 if r < 0.98 else 503)))
        size = "-" if status in (304,) else str(rng.randint(200, 50000))
        stamp = t.strftime("%d/%b/%Y:%H:%M:%S +0000")
        lines.append(f'{ip} - - [{stamp}] "{method} {ep} HTTP/1.1" {status} {size}')
        if rng.random() < 0.003:
            lines.append("#### dòng log hỏng ####")
    with open(path("logs/access.log"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def gen_events():
    sensors = [f"sensor-{i}" for i in range(1, 6)]
    t0 = datetime(2026, 12, 10, 8, 0, 0)
    for batch in range(6):
        records = []
        for _ in range(40):
            offset = batch * 5 * 60 + rng.randint(0, 299)
            # ~10% sự kiện đến trễ (thời gian sự kiện lùi về quá khứ)
            if rng.random() < 0.1:
                offset -= rng.randint(300, 900)
            ts = t0 + timedelta(seconds=max(offset, 0))
            temp = round(rng.gauss(26, 4), 1)
            if rng.random() < 0.03:
                temp = rng.choice([-999.0, 999.0])  # cảm biến lỗi
            records.append({"sensor_id": rng.choice(sensors), "temperature": temp,
                            "event_time": ts.strftime("%Y-%m-%dT%H:%M:%S")})
        with open(path(f"events/batch_{batch:03d}.json"), "w", encoding="utf-8") as f:
            for r in records:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")


def gen_text():
    text = """Apache Spark là một engine xử lý dữ liệu phân tán.
Spark chia dữ liệu thành nhiều partition và xử lý song song trên nhiều executor.
Driver lập kế hoạch, executor thực thi task.
Transformation thì lười, action mới kích hoạt tính toán.
Shuffle là khi dữ liệu phải di chuyển giữa các partition qua mạng.
Shuffle tốn kém, vì vậy hãy giảm shuffle khi có thể.
DataFrame giúp Spark hiểu cấu trúc dữ liệu và tối ưu truy vấn.
Spark SQL và DataFrame dùng chung bộ tối ưu Catalyst.
Học Spark từng bước, thực hành mỗi ngày, Spark sẽ không còn khó.
"""
    with open(path("text/spark_intro.txt"), "w", encoding="utf-8") as f:
        f.write(text)


if __name__ == "__main__":
    gen_people()
    gen_employees()
    gen_sales()
    gen_logs()
    gen_events()
    gen_text()
    print("Đã sinh dữ liệu trong", HERE)
