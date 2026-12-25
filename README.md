# A-share historical data updater

This repository contains the updater scripts only. Historical CSV data, stock lists, logs, and other local files are not included.

## Setup

Requires Python and the packages in `requirements.txt`:

```bash
python -m pip install -r requirements.txt
```

For a fresh setup, download the initial history once:

```bash
python download_a_share_history.py --adjust hfq,qfq,raw
```

This creates `stock_list.csv` and the local `data/` folders. The download can be large and take a while; it is intentionally not started by the updater launcher.

## Incremental updates

After the initial data exists, double-click `更新数据.bat`, or run:

```bash
python update_all.py --adjust hfq,raw,qfq --sleep 1.7
```

`hfq` and `raw` append data after each local file's last date. `qfq` is recalculated from the full history because its adjusted prices depend on the latest reference price. The launcher uses one process and a delay between stocks to reduce request pressure.

The data source is accessed through AkShare. Check the source site's terms and verify data before relying on results. This is a data utility, not investment advice.
