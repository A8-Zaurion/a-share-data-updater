# -*- coding: utf-8 -*-
"""
A 股全市场历史日线数据下载器（基于 akshare / 新浪源）

产出目录：
    data/daily_hfq/   后复权日线（回测首选，收益计算不受分红送股跳变影响）
    data/daily_qfq/   前复权日线（看形态/技术指标用）
    data/daily_raw/   不复权日线（真实成交价，判断涨跌停、撮合用）
    每只股票一个 CSV：sh600000.csv / sz000001.csv / bj920000.csv

字段：date open high low close volume amount outstanding_share turnover

特性：断点续传（已存在且非空自动跳过）、并发下载、失败重试 3 次、进度日志。
用法：
    python download_a_share_history.py                 # 下载全部 A 股（约 5500 只）
    python download_a_share_history.py --limit 50      # 只下前 50 只（测试）
    python download_a_share_history.py --workers 8     # 调并发
    python download_a_share_history.py --adjust hfq    # 只下后复权
"""

import argparse
import os
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUT_DIRS = {
    "hfq": os.path.join(BASE_DIR, "data", "daily_hfq"),
    "qfq": os.path.join(BASE_DIR, "data", "daily_qfq"),
    "raw": os.path.join(BASE_DIR, "data", "daily_raw"),
}
LOG_FILE = os.path.join(BASE_DIR, "download.log")

# 目录名 -> 新浪接口的 adjust 参数（不复权要传空字符串，传 "raw" 会返回空）
API_ADJUST = {"hfq": "hfq", "qfq": "qfq", "raw": ""}

START_DATE = "19900101"
END_DATE = "21000101"


def log(msg):
    line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def get_stock_list():
    """获取沪深京 A 股代码（带 sh/sz/bj 前缀，新浪接口所需格式）。"""
    import akshare as ak

    df = ak.stock_zh_a_spot()
    df = df[["代码", "名称"]].copy()
    df.columns = ["symbol", "name"]
    # 保留 sh/sz/bj 前缀 + 6 位数字
    df = df[df["symbol"].astype(str).str.match(r"^(sh|sz|bj)\d{6}$")]
    df = df.drop_duplicates(subset="symbol").reset_index(drop=True)
    log(f"股票列表获取成功：{len(df)} 只")
    return df


def fetch_one(ak, symbol, adjust, out_dir, force=False):
    path = os.path.join(out_dir, f"{symbol}.csv")
    if not force and os.path.exists(path) and os.path.getsize(path) > 200:
        return "skip", 0

    last_err = None
    for attempt in range(3):
        try:
            df = ak.stock_zh_a_daily(
                symbol=symbol,
                start_date=START_DATE,
                end_date=END_DATE,
                adjust=API_ADJUST.get(adjust, adjust),
            )
            if df is None or df.empty:
                return "empty", 0
            df.insert(0, "symbol", symbol)
            df.to_csv(path, index=False, encoding="utf-8-sig")
            return "ok", len(df)
        except Exception as e:
            last_err = e
            time.sleep(2.0 * (attempt + 1))
    return f"fail:{type(last_err).__name__}:{str(last_err)[:60]}", 0


def worker(symbol, adjust, force=False):
    import akshare as ak  # 线程内独立 import

    return fetch_one(ak, symbol, adjust, OUT_DIRS[adjust], force)


def run_adjust(adjust, symbols, workers, force=False):
    os.makedirs(OUT_DIRS[adjust], exist_ok=True)
    stats = {"ok": 0, "skip": 0, "empty": 0, "fail": 0}
    rows = 0
    total = len(symbols)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(worker, s, adjust, force): s for s in symbols}
        done = 0
        for fu in as_completed(futures):
            done += 1
            try:
                status, n = fu.result()
            except Exception:
                status, n = "fail:exception", 0

            if status == "ok":
                stats["ok"] += 1
                rows += n
            elif status == "skip":
                stats["skip"] += 1
            elif status == "empty":
                stats["empty"] += 1
            else:
                stats["fail"] += 1
                if stats["fail"] <= 5:
                    log(f"  失败样例 [{futures[fu]}]: {status}")

            if done % 250 == 0 or done == total:
                log(f"[{adjust}] {done}/{total} | 新增{stats['ok']} 跳过{stats['skip']} "
                    f"空{stats['empty']} 失败{stats['fail']} | 累计{rows}行")

    return stats, rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="只下载前 N 只，0=全部")
    ap.add_argument("--workers", type=int, default=1, help="并发线程数")
    ap.add_argument("--adjust", default="hfq,qfq,raw",
                    help="复权类型，逗号分隔：hfq/qfq/raw")
    ap.add_argument("--shard", type=int, default=0, help="当前分片序号(0起)")
    ap.add_argument("--shards", type=int, default=1, help="总分片数")
    ap.add_argument("--force", action="store_true",
                    help="强制重新下载（忽略断点续传），用于更新增量数据")
    args = ap.parse_args()

    adjusts = [a.strip() for a in args.adjust.split(",") if a.strip()]
    for d in OUT_DIRS.values():
        os.makedirs(d, exist_ok=True)

    log("=" * 60)
    lst = get_stock_list()
    if args.limit > 0:
        lst = lst.head(args.limit)
    symbols = lst["symbol"].tolist()
    if args.shards > 1:
        symbols = symbols[args.shard::args.shards]
    lst.to_csv(os.path.join(BASE_DIR, "stock_list.csv"),
               index=False, encoding="utf-8-sig")
    log(f"分片 {args.shard}/{args.shards} | 待下载：{len(symbols)} 只 | "
        f"复权：{adjusts} | 并发：{args.workers}")

    total_rows = 0
    for adj in adjusts:
        log(f"---- 开始 [{adj}] ----")
        stats, rows = run_adjust(adj, symbols, args.workers, args.force)
        total_rows += rows
        log(f"[{adj}] 完成：新增{stats['ok']} 跳过{stats['skip']} "
            f"空{stats['empty']} 失败{stats['fail']} 共{rows}行")

    log(f"全部完成，累计 {total_rows} 行行情数据")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log("致命错误:\n" + traceback.format_exc())
        sys.exit(1)
