"""
Export the desk's SQLite data into daily ML-ready CSV files (one folder per trading day).

  data/<day>/trades.csv      every closed round trip: entry/exit time+price, qty, hold, gross, fees, net P&L
  data/<day>/fills.csv       every paper fill: time, stock, side, qty, price, mid, edge, fee, inventory after
  data/<day>/decisions.csv   feature snapshot every 5 s per stock: price, my bid/ask, inventory, toxicity,
                             order-flow imbalance, index velocity z, skew, spread, state, running P&L
  data/<day>/events.csv      risk/control log (cancels, widens, limits, flattens)
  data/<day>/summary.json    end-of-day totals per desk and per stock

Usage: python scripts/export_data.py <sqlite.db> <out_dir> [--days N]
"""
from __future__ import annotations

import csv
import gzip
import json
import sqlite3
import sys
from pathlib import Path


def main():
    db, out = Path(sys.argv[1]), Path(sys.argv[2])
    ndays = int(sys.argv[sys.argv.index("--days") + 1]) if "--days" in sys.argv else 3
    if not db.exists():
        print("no db"); return
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    days = [r[0] for r in con.execute(
        "SELECT DISTINCT day FROM mm_decisions UNION SELECT DISTINCT day FROM mm_fills ORDER BY 1 DESC")]
    days = [d for d in days if d and "-sim" not in d][:ndays * 2]   # NSE + US days
    for day in days:
        d = out / day
        d.mkdir(parents=True, exist_ok=True)
        for table, name in (("mm_fills", "fills"), ("mm_trades", "trades"), ("mm_decisions", "decisions"), ("mm_events", "events")):
            try:
                rows = con.execute(f"SELECT * FROM {table} WHERE day = ? ORDER BY id", (day,)).fetchall()
            except sqlite3.OperationalError:
                rows = []
            with gzip.open(d / f"{name}.csv.gz", "wt", newline="") as f:
                w = csv.writer(f)
                if rows:
                    w.writerow(rows[0].keys())
                    w.writerows([tuple(r) for r in rows])
        s = con.execute("SELECT summary FROM mm_days WHERE day = ?", (day,)).fetchone()
        if s:
            (d / "summary.json").write_text(json.dumps(json.loads(s[0]), indent=1))
        print("exported", day)


if __name__ == "__main__":
    main()
