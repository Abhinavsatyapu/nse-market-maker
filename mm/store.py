"""
Persistence for every fill, quote decision and daily summary — the training
set for the ML models later. Uses DATABASE_URL (Postgres) if set, else SQLite.
Writes are batched off the hot path.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from queue import Empty, Queue

from sqlalchemy import (JSON, Column, Float, Integer, MetaData, String, Table, Text,
                        create_engine, insert, select, desc)

log = logging.getLogger("store")
md = MetaData()

fills = Table("mm_fills", md,
              Column("id", Integer, primary_key=True, autoincrement=True),
              Column("day", String(10), index=True), Column("ts", Float), Column("clock", Integer),
              Column("sym", String(32), index=True), Column("side", Integer), Column("qty", Integer),
              Column("px", Float), Column("mid", Float), Column("edge", Float), Column("fee", Float),
              Column("reason", String(16)), Column("inv_after", Integer))

decisions = Table("mm_decisions", md,  # sampled feature snapshots for ML
                  Column("id", Integer, primary_key=True, autoincrement=True),
                  Column("day", String(10), index=True), Column("ts", Float), Column("clock", Integer),
                  Column("sym", String(32), index=True), Column("last", Float), Column("bid", Float),
                  Column("ask", Float), Column("inv_clips", Float), Column("tox", Float),
                  Column("flow_imb", Float), Column("idx_z", Float), Column("skew", Float),
                  Column("delta", Float), Column("state", String(12)), Column("net", Float))

days = Table("mm_days", md,
             Column("day", String(10), primary_key=True), Column("summary", Text))

events = Table("mm_events", md,
               Column("id", Integer, primary_key=True, autoincrement=True),
               Column("day", String(10), index=True), Column("clock", Integer),
               Column("lvl", String(12)), Column("msg", Text))


class Store:
    def __init__(self):
        url = os.getenv("DATABASE_URL", "sqlite:///mm_paper.db")
        if url.startswith("postgres://"):
            url = url.replace("postgres://", "postgresql+psycopg2://", 1)
        elif url.startswith("postgresql://"):
            url = url.replace("postgresql://", "postgresql+psycopg2://", 1)
        self.kind = "postgres" if "postgresql" in url else "sqlite"
        self.db = create_engine(url, pool_pre_ping=True, future=True)
        md.create_all(self.db)
        self.q: Queue = Queue()
        threading.Thread(target=self._writer, daemon=True).start()
        log.info("store: %s", self.kind)

    def put(self, table: Table, row: dict):
        self.q.put((table, row))

    def _writer(self):
        while True:
            batch = {}
            try:
                t, r = self.q.get(timeout=1.0)
                batch.setdefault(t, []).append(r)
                while len(batch.get(t, [])) < 500:
                    t2, r2 = self.q.get_nowait()
                    batch.setdefault(t2, []).append(r2)
            except Empty:
                pass
            if not batch:
                continue
            try:
                with self.db.begin() as c:
                    for t, rows in batch.items():
                        if t is days:
                            for r in rows:
                                c.execute(days.delete().where(days.c.day == r["day"]))
                        c.execute(insert(t), rows)
            except Exception as e:  # never break trading on a DB error
                log.warning("store write failed: %s", e)

    def history(self, n: int = 30):
        try:
            with self.db.connect() as c:
                rows = c.execute(select(days).order_by(desc(days.c.day)).limit(n)).fetchall()
            return [{"day": r.day, **json.loads(r.summary)} for r in rows]
        except Exception:
            return []
