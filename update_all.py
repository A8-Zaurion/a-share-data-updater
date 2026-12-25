# -*- coding: utf-8 -*-
"""
A股日线增量补齐器（配合 download_a_share_history.py 使用）

与官方脚本的区别：
  - hfq / raw：只取“本地最后交易日”之后的区间，追加到文件尾，历史段一字节不动
  - qfq     ：前复权以最新价为基准，历史会整体重算，必须整段重下；
              新文件通过校验（行数不少、末日不倒退）后才原子替换旧文件

用法：
  python update_all.py --limit 5              # 小样本验证
  python update_all.py --shard 0 --shards 6   # 分片全量
  python update_all.py --adjust hfq,raw       # 只跑指定口径
"""

import argparse
import os
import sys
import time
import traceback

import pandas as pd

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(BASE_DIR, "data")
OUT_DIRS = {a: os.path.join(DATA, f"daily_{a}") for a in ("hfq", "qfq", "raw")}
API_ADJUST = {"hfq": "hfq", "qfq": "qfq", "raw": ""}
COLS = ["symbol", "date", "open", "high", "low", "close",
        "volume", "amount", "outstanding_share", "turnover"]
LOG = os.path.join(BASE_DIR, "update.log")
START_ALL = "19900101"


def log(msg):
    line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def last_line(path):
    """高效读取文件最后一行（不读全文）"""
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        if size == 0:
            return None
        back = min(size, 4096)
        f.seek(size - back)
        chunk = f.read().decode("utf-8-sig", errors="ignore")
    lines = [l for l in chunk.strip().split("\n") if l.strip()]
    return lines[-1] if lines else None


def count_rows(path):
    with open(path, "rb") as f:
        return sum(1 for _ in f) - 1


def fetch(ak, symbol, adjust, start_date):
    df = ak.stock_zh_a_daily(symbol=symbol, start_date=start_date,
                             end_date="21000101", adjust=API_ADJUST[adjust])
    if df is None or df.empty:
        return None
    if "date" not in df.columns:
        df = df.reset_index()
    df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    df.insert(0, "symbol", symbol)
    for c in COLS:
        if c not in df.columns:
            df[c] = ""
    return df[COLS]


def append_incremental(ak, symbol, adjust):
    path = os.path.join(OUT_DIRS[adjust], f"{symbol}.csv")
    if not os.path.exists(path) or os.path.getsize(path) < 200:
        return "missing", 0
    tail = last_line(path)
    if not tail:
        return "emptyfile", 0
    last_date = tail.split(",")[1]
    df = fetch(ak, symbol, adjust, last_date)   # 带一天重叠，用于校验衔接
    if df is None:
        return "nodata", 0
    prev = df[df["date"] == last_date]
    new = df[df["date"] > last_date]
    if new.empty:
        return "up2date", 0
    # 衔接校验：重叠日的收盘价必须与本地一致，否则说明复权口径变了
    if not prev.empty:
        old_close = float(tail.split(",")[5])
        new_close = float(prev["close"].iloc[0])
        if abs(old_close - new_close) > max(0.02, abs(old_close) * 0.001):
            return f"mismatch:{old_close}vs{new_close}", 0
    # 内存拼接后一次性追加，不落临时文件（避免删除操作）
    buf = new.to_csv(index=False, header=False, lineterminator="\r\n")
    with open(path, "a", encoding="utf-8", newline="") as f:
        f.write(buf)
    return "appended", len(new)


def rewrite_qfq(ak, symbol):
    path = os.path.join(OUT_DIRS["qfq"], f"{symbol}.csv")
    old_rows = count_rows(path) if os.path.exists(path) else 0
    old_last = ""
    if old_rows:
        t = last_line(path)
        old_last = t.split(",")[1] if t else ""
    df = fetch(ak, symbol, "qfq", START_ALL)
    if df is None:
        return "nodata", 0
    # 校验：不许缩水、不许末日倒退
    if len(df) < old_rows:
        return f"shrink:{old_rows}->{len(df)}", 0
    new_last = df["date"].iloc[-1]
    if old_last and new_last < old_last:
        return f"regress:{old_last}->{new_last}", 0
    tmp = path + ".tmp"
    df.to_csv(tmp, index=False, encoding="utf-8-sig")
    os.replace(tmp, path)
    return "rewritten", len(df) - old_rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--adjust", default="hfq,raw,qfq")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument("--sleep", type=float, default=0.05)
    ap.add_argument("--target", default="",
                    help="目标末日 YYYY-MM-DD，三套口径均已到此日期的股票直接跳过")
    args = ap.parse_args()

    import akshare as ak

    lst = pd.read_csv(os.path.join(BASE_DIR, "stock_list.csv"), encoding="utf-8-sig")
    symbols = lst["symbol"].tolist()
    if args.limit:
        symbols = symbols[:args.limit]
    if args.shards > 1:
        symbols = symbols[args.shard::args.shards]

    adjusts = [a.strip() for a in args.adjust.split(",") if a.strip()]
    started = time.time()
    stats = {}
    log(f"=== shard {args.shard}/{args.shards} | {len(symbols)} 只 | {adjusts} ===")

    for i, s in enumerate(symbols, 1):
        if args.target:
            done = True
            for adj in adjusts:
                fp = os.path.join(OUT_DIRS[adj], f"{s}.csv")
                if not os.path.exists(fp):
                    done = False
                    break
                t = last_line(fp)
                if not t or t.split(",")[1] != args.target:
                    done = False
                    break
            if done:
                stats["already_done"] = stats.get("already_done", 0) + 1
                if i % 200 == 0:
                    log(f"  {i}/{len(symbols)} | {stats} | {time.time()-started:.0f}s")
                continue
        for adj in adjusts:
            for attempt in range(5):
                try:
                    if adj == "qfq":
                        st, n = rewrite_qfq(ak, s)
                    else:
                        st, n = append_incremental(ak, s, adj)
                    break
                except Exception as e:
                    st, n = f"err:{type(e).__name__}", 0
                    time.sleep(2.0 * (attempt + 1))
            key = f"{adj}:{st.split(':')[0]}"
            stats[key] = stats.get(key, 0) + 1
            if n and st in ("appended", "rewritten"):
                stats[f"{adj}:+rows"] = stats.get(f"{adj}:+rows", 0) + n
            if st.startswith(("mismatch", "shrink", "regress", "err")):
                log(f"  !! {s} [{adj}] {st}")
        if i % 200 == 0:
            log(f"  {i}/{len(symbols)} | {stats} | {time.time()-started:.0f}s")
        time.sleep(args.sleep)

    log(f"=== 完成 {len(symbols)} 只 | {stats} | 用时 {time.time()-started:.0f}s ===")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log("FATAL\n" + traceback.format_exc())
        sys.exit(1)
