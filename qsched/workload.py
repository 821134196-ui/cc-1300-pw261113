"""确定性输入数据与演示工作负载。

输入是 6 个连续分片（同一输入在“共享 / 独立 / 回收”三种场景下原样复用）。
字段故意把排序键量化到少量取值，制造大量稳定并列组；:func:`design_queries`
再依据朴素有序流把每个查询的 K 选在某个并列组内部/组首，确保演示能够
真正核对到“K 截断与并列展开语义不同”的行。
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from .model import KeySpec, Query, TieMode
from .reference import boundary_tie_group, naive_ordered_accepted
from .source import CountingSource

SEED = 20261203
N_ROWS = 12_000
N_SHARDS = 6

REGIONS = ["E", "W", "N", "S"]
CATEGORIES = ["A", "B", "C", "D"]
NAMES = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"]
# 量化分数 + 权重：并列组又大又稳定。
SCORES = [100, 95, 90, 85, 80, 75, 70, 65, 60, 55]
SCORE_WEIGHTS = [1, 2, 4, 6, 8, 8, 6, 4, 2, 1]
TS_BUCKETS = 360  # created_at 只有 360 个离散时间桶 -> 时间键也有并列


def generate_shards(
    n_rows: int = N_ROWS,
    n_shards: int = N_SHARDS,
    seed: int = SEED,
) -> list[list[dict[str, Any]]]:
    rng = random.Random(seed)
    epoch = datetime(2026, 1, 1, 0, 0, 0)
    rows: list[dict[str, Any]] = []
    for i in range(n_rows):
        ts = epoch + timedelta(minutes=rng.randrange(TS_BUCKETS) * 7)
        rows.append(
            {
                "id": f"R{i:06d}",
                "region": rng.choices(REGIONS, weights=[4, 3, 2, 2], k=1)[0],
                "category": rng.choices(CATEGORIES, weights=[4, 3, 2, 1], k=1)[0],
                "active": rng.random() < 0.72,
                "score": rng.choices(SCORES, weights=SCORE_WEIGHTS, k=1)[0],
                "name": rng.choice(NAMES),
                "created_at": ts.replace(second=0, microsecond=0).isoformat(),
                "seq": i,
            }
        )
    # 连续切分成分片：分片顺序就是原始输入顺序，ord 跨片连续。
    assert n_rows % n_shards == 0
    size = n_rows // n_shards
    return [rows[j * size : (j + 1) * size] for j in range(n_shards)]


@dataclass
class QueryTemplate:
    qid: str
    name: str
    filter_desc: str
    predicate: Any
    keys: tuple[KeySpec, ...]
    tie_mode: TieMode
    page_size: int
    target_rank: int  # 期望把分界 K 落在该 1-based 名次附近的并列组中


TEMPLATES: list[QueryTemplate] = [
    QueryTemplate(
        qid="Q1",
        name="东区高分·精确K",
        filter_desc="region == 'E'",
        predicate=lambda r: r["region"] == "E",
        keys=(KeySpec("score", desc=True),),
        tie_mode=TieMode.EXACT_K,
        page_size=2,
        target_rank=5,
    ),
    QueryTemplate(
        qid="Q2",
        name="东区高分·并入并列",
        filter_desc="region == 'E'",
        predicate=lambda r: r["region"] == "E",
        keys=(KeySpec("score", desc=True),),
        tie_mode=TieMode.INCLUDE_TIES,
        page_size=4,
        target_rank=12,
    ),
    QueryTemplate(
        qid="Q3",
        name="活跃行·分数+姓名·精确K",
        filter_desc="active == True",
        predicate=lambda r: bool(r["active"]),
        keys=(KeySpec("score", desc=True), KeySpec("name", desc=False)),
        tie_mode=TieMode.EXACT_K,
        page_size=3,
        target_rank=10,
    ),
    QueryTemplate(
        qid="Q4",
        name="活跃A/B类·分数+姓名·并入并列",
        filter_desc="active == True and category in ('A','B')",
        predicate=lambda r: bool(r["active"]) and r["category"] in ("A", "B"),
        keys=(KeySpec("score", desc=True), KeySpec("name", desc=False)),
        tie_mode=TieMode.INCLUDE_TIES,
        page_size=4,
        target_rank=20,
    ),
    QueryTemplate(
        qid="Q5",
        name="西区高分·精确K(复用score降序分片)",
        filter_desc="region == 'W'",
        predicate=lambda r: r["region"] == "W",
        keys=(KeySpec("score", desc=True),),
        tie_mode=TieMode.EXACT_K,
        page_size=2,
        target_rank=4,
    ),
    QueryTemplate(
        qid="Q6",
        name="A类·时间升序·并入并列",
        filter_desc="category == 'A'",
        predicate=lambda r: r["category"] == "A",
        keys=(KeySpec("created_at", desc=False),),
        tie_mode=TieMode.INCLUDE_TIES,
        page_size=3,
        target_rank=8,
    ),
]


def _tie_groups(ordered, keys):
    """把有序命中流按声明排序键切成并列组。"""

    def key_of(ref):
        return tuple(ref.row.get(k.field) for k in keys)

    groups: list[tuple[int, int, list, tuple]] = []
    start = 0
    for i in range(1, len(ordered) + 1):
        if i == len(ordered) or key_of(ordered[i]) != key_of(ordered[start]):
            groups.append((start, i - start, ordered[start:i], key_of(ordered[start])))
            start = i
    return groups


def select_focus_group(groups, target_rank: int, min_size: int = 6):
    """挑选用于演示 K/并列语义的焦点并列组。

    优先选包含目标名次、且规模足够大的组；否则在大组中选中心最接近目标的；
    再退到任意组。
    """
    target_idx = target_rank - 1

    def center_dist(g) -> float:
        gs, size, _refs, _key = g
        return abs((gs + size / 2) - target_idx)

    big = [g for g in groups if g[1] >= min_size]
    pool = big or [g for g in groups if g[1] >= 3] or list(groups)
    containing = [g for g in pool if g[0] <= target_idx < g[0] + g[1]]
    if containing:
        # 包含目标名次时，优先更大的组（并列现象更明显），其次离目标更近。
        return min(containing, key=lambda g: (-g[1], center_dist(g)))
    return min(pool, key=center_dist)


def design_queries(source: CountingSource, templates: list[QueryTemplate] = TEMPLATES) -> list[Query]:
    """根据同一输入把每个模板实例化为带确定 K 的 Query，并记录并列焦点。"""
    queries: list[Query] = []
    for tpl in templates:
        probe = Query(
            qid=tpl.qid, name=tpl.name, filter=tpl.predicate,
            keys=tpl.keys, k=tpl.target_rank, tie_mode=tpl.tie_mode,
        )
        ordered = naive_ordered_accepted(probe, source)
        groups = _tie_groups(ordered, tpl.keys)
        gs, size, group_refs, gkey = select_focus_group(
            groups, tpl.target_rank, min_size=max(6, tpl.page_size + 2)
        )

        if tpl.tie_mode is TieMode.EXACT_K:
            # K 切在并列组内部：组内前 cut 行按稳定 ord 入选，其余并列行被 K
            # 截断；同时保证 K > page_size，使“第一页返回后游标仍可推进”。
            low = gs + 1                      # 组首行的 1-based 名次
            high = gs + size - 1              # 组内至少留 1 个并列行在 K 之外
            wanted = max(tpl.target_rank, tpl.page_size + 1)
            if high >= low:
                k = min(max(wanted, low), high)
            else:
                k = gs + size                 # 组太小：整组都在 K 内（退化）
        else:
            # INCLUDE_TIES：K 落在组内任意位置即可，分界后展开整个并列组。
            low = gs + 1
            high = gs + size
            k = min(max(tpl.target_rank, low), high)

        q = Query(
            qid=tpl.qid,
            name=tpl.name,
            filter=tpl.predicate,
            keys=tpl.keys,
            k=k,
            tie_mode=tpl.tie_mode,
            page_size=tpl.page_size,
            filter_desc=tpl.filter_desc,
        )
        # 用最终 K 重新取分界并列组作为核对焦点
        ordered_final = naive_ordered_accepted(q, source)
        focus_group = boundary_tie_group(q, ordered_final)
        boundary = q.key_values(ordered_final[min(k, len(ordered_final)) - 1].row) if ordered_final else None
        q.focus = {
            "chosen_k": k,
            "target_rank": tpl.target_rank,
            "focus_group_start": gs,
            "focus_group_size": size,
            "boundary_key": boundary,
            "tie_group_size": len(focus_group),
            "tie_group_ids": [r.rid for r in focus_group],
            "ordered_total": len(ordered_final),
        }
        queries.append(q)
    return queries
