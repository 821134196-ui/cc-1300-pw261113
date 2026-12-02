"""三种核对场景的驱动。

* :func:`run_shared`     —— 一个调度器、不限内存，同签名查询复用同一套排序分片；
* :func:`run_independent`—— 每个查询一个私有调度器/私有临时分片，跑完即清理；
* :func:`run_recycle`    —— 受限内存 + 先发首页游标，再按收益回收全部共享产物，
                           最后用反序列化的游标 token 继续推进，触发透明重建。

三个场景都消费同一个 ``shards`` 输入，产出 ``qid -> 有序行 id 列表``，
供 demo 与朴素参考实现逐行核对并列行。
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .model import Cursor, Query
from .scheduler import Scheduler
from .source import CountingSource


@dataclass
class ScenarioResult:
    name: str
    outputs: dict[str, list[Any]]
    metrics: dict[str, Any]
    events: list[dict[str, Any]] = field(default_factory=list)
    phases: list[dict[str, Any]] = field(default_factory=list)
    cursor_tokens: dict[str, str] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)


def _event_dict(ev) -> dict[str, Any]:
    return {
        "seq": ev.seq,
        "kind": ev.kind,
        "artifact": ev.artifact_key,
        "benefit_score": ev.benefit_score,
        "freed_bytes": ev.freed_bytes,
        "resident_bytes_after": ev.resident_bytes_after,
        "reason": ev.reason,
        "detail": ev.detail,
    }


def _phase(sched: Scheduler, name: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    snap = sched.metric_snapshot()
    phase = {
        "phase": name,
        "source_rows_read": snap["source_rows_read"],
        "temp_now_bytes": snap["temp_now_bytes"],
        "resident_bytes": snap["resident_bytes"],
        "events": snap["evictions"],
        "rebuilds": snap["rebuilds"],
    }
    if extra:
        phase.update(extra)
    return phase


def run_shared(shards: list[list[dict]], queries: list[Query], tmp_root: str | Path) -> ScenarioResult:
    root = Path(tmp_root) / "shared"
    source = CountingSource(shards, label="shared")
    sched = Scheduler(source, root, memory_limit_bytes=None, label="shared")
    sched.plan(queries)

    outputs: dict[str, list[Any]] = {}
    tokens: dict[str, str] = {}
    for q in queries:
        rows, cursor, _pages = sched.run_to_completion(q)
        outputs[q.qid] = [r.rid for r in rows]
        tokens[q.qid] = cursor.to_token()

    return ScenarioResult(
        name="shared",
        outputs=outputs,
        metrics=sched.metric_snapshot(),
        events=[_event_dict(e) for e in sched.events],
        phases=[_phase(sched, "done")],
        cursor_tokens=tokens,
        notes=["同签名查询共享一套排序分片临时文件；内存不限，无淘汰/重建。"],
    )


def run_independent(
    shards: list[list[dict]], queries: list[Query], tmp_root: str | Path
) -> ScenarioResult:
    """每个查询独立执行：私有排序分片、独立读数、跑完清理私有临时文件。"""
    root = Path(tmp_root) / "independent"
    root.mkdir(parents=True, exist_ok=True)

    outputs: dict[str, list[Any]] = {}
    tokens: dict[str, str] = {}
    per_query: list[dict[str, Any]] = []
    agg: dict[str, Any] = {
        "source_rows_read": 0,
        "rows_scanned": 0,
        "pages_served": 0,
        "rebuilds": 0,
        "temp_written_bytes": 0,
        "temp_peak_bytes": 0,
        "evictions": 0,
        "memory_evictions": 0,
        "recycles": 0,
    }
    peak = 0

    for q in queries:
        qdir = root / q.qid
        source = CountingSource(shards, label=f"independent-{q.qid}")
        sched = Scheduler(source, qdir, memory_limit_bytes=None, label=f"independent-{q.qid}")
        sched.plan([q])
        rows, cursor, _pages = sched.run_to_completion(q)
        outputs[q.qid] = [r.rid for r in rows]
        tokens[q.qid] = cursor.to_token()

        m = sched.metric_snapshot()
        per_query.append(
            {
                "qid": q.qid,
                "signature": q.signature,
                "source_rows_read": m["source_rows_read"],
                "temp_bytes": m["temp_now_bytes"],
                "temp_written_bytes": m["temp_written_bytes"],
                "rows_scanned": m["rows_scanned"],
                "result_rows": len(rows),
            }
        )
        agg["source_rows_read"] += m["source_rows_read"]
        agg["rows_scanned"] += m["rows_scanned"]
        agg["pages_served"] += m["pages_served"]
        agg["temp_written_bytes"] += m["temp_written_bytes"]
        peak = max(peak, m["temp_now_bytes"])
        shutil.rmtree(qdir, ignore_errors=True)  # 独立查询的私有临时分片用完即删

    agg["temp_now_bytes"] = 0
    agg["temp_peak_bytes"] = peak
    agg["resident_bytes"] = 0
    agg["label"] = "independent"

    return ScenarioResult(
        name="independent",
        outputs=outputs,
        metrics=agg,
        phases=[{"phase": "done", **agg, "per_query": per_query}],
        cursor_tokens=tokens,
        notes=[
            "每个查询各自构建私有排序分片（同签名也不共享），跑完删除私有临时目录；",
            "temp_peak_bytes 为任一时刻单个查询私有分片的最大体积。",
        ],
    )


def run_recycle(
    shards: list[list[dict]],
    queries: list[Query],
    tmp_root: str | Path,
    memory_limit_bytes: int,
) -> ScenarioResult:
    """回收场景：首页游标已发出 -> 内存受限/收益淘汰 -> 全部共享产物被回收 ->
    用 token 重建游标并推进到底，验证并列行与另外两场景一致。"""
    root = Path(tmp_root) / "recycle"
    source = CountingSource(shards, label="recycle")
    sched = Scheduler(
        source, root, memory_limit_bytes=memory_limit_bytes, label="recycle"
    )
    sched.plan(queries)

    cursors: dict[str, Cursor] = {
        q.qid: Cursor(qid=q.qid, page_size=q.page_size) for q in queries
    }
    first_page_ids: dict[str, list[Any]] = {}

    # 阶段 1：每个查询只推进第一页（游标已返回给“客户端”）。
    for q in queries:
        page = sched.next_page(cursors[q.qid])
        first_page_ids[q.qid] = [r.rid for r in page.rows]
    phases = [
        _phase(
            sched,
            "after_page1",
            {"first_page_rows": {qid: len(ids) for qid, ids in first_page_ids.items()}},
        )
    ]

    # 把游标序列化为 token（模拟游标离开调度器、稍后再回来推进）。
    tokens = {qid: cur.to_token() for qid, cur in cursors.items()}

    # 阶段 2：内存压力下按收益从低到高回收全部共享结果（连临时文件删除）。
    reclaim_events = sched.reclaim_lowest_benefit(
        count=None,
        delete_files=True,
        reason="回收场景：内存预算受限，撤掉收益最低的共享结果并删除临时分片",
    )
    phases.append(
        _phase(
            sched,
            "after_reclaim_all",
            {"reclaimed": [e.artifact_key for e in reclaim_events]},
        )
    )

    # 阶段 3：客户端用旧 token 恢复游标并逐页推进到底；缺失产物透明重建。
    resumed = {qid: Cursor.from_token(tok) for qid, tok in tokens.items()}
    outputs: dict[str, list[Any]] = {}
    advanced_page_counts: dict[str, int] = {}
    for q in queries:
        cur = resumed[q.qid]
        assert cur.offset == len(first_page_ids[q.qid]), "token 必须保留已交付偏移"
        rest_ids: list[Any] = []
        page_count = 0
        while True:
            page = sched.next_page(cur)
            page_count += 1
            rest_ids.extend(r.rid for r in page.rows)
            if page.done:
                break
        advanced_page_counts[q.qid] = page_count
        outputs[q.qid] = first_page_ids[q.qid] + rest_ids

    phases.append(
        _phase(
            sched,
            "after_advance_all",
            {"advanced_pages": advanced_page_counts},
        )
    )

    return ScenarioResult(
        name="recycle",
        outputs=outputs,
        metrics=sched.metric_snapshot(),
        events=[_event_dict(e) for e in sched.events],
        phases=phases,
        cursor_tokens=tokens,
        notes=[
            f"内存预算 {memory_limit_bytes}B；首页后按收益升序回收全部共享产物；",
            "游标经 base64 token 反序列化恢复，推进时触发源行重读与临时分片重建。",
        ],
    )
