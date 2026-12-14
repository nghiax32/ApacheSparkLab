"""Mô phỏng nguồn dữ liệu streaming: chép lần lượt từng file trong data/events
vào thư mục đầu vào, mỗi file cách nhau vài giây.

    python -m projects.p3_streaming.simulate --delay 8
"""
import argparse
import os
import shutil
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LABS = os.path.dirname(os.path.dirname(HERE))


def main():
    parser = argparse.ArgumentParser(description="Thả dần file sự kiện vào thư mục đầu vào")
    parser.add_argument("--source", default=os.path.join(LABS, "data", "events"))
    parser.add_argument("--target", default=os.path.join(LABS, "output", "p3_input"))
    parser.add_argument("--delay", type=float, default=8.0, help="số giây giữa hai file")
    args = parser.parse_args()

    os.makedirs(args.target, exist_ok=True)
    for name in sorted(os.listdir(args.source)):
        tmp = os.path.join(args.target, f".{name}.tmp")
        shutil.copy(os.path.join(args.source, name), tmp)
        # Đổi tên sau khi chép xong để Spark không đọc phải file đang ghi dở
        os.replace(tmp, os.path.join(args.target, name))
        print(f"Đã thả {name}")
        time.sleep(args.delay)
    print("Hết dữ liệu mô phỏng.")


if __name__ == "__main__":
    main()
