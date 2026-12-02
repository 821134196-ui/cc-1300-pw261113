"""独立执行参考实现（oracle）。

不经过调度器的共享产物/归并堆，直接对同一输入用 Python 原生稳定排序完成
每个查询的过滤、排序与 K/并列语义，作为三种执行场景的核对基准。
"""

from __future__ import annotations

from .model import Query, RowRef, TieMode
from .ordering import OrderKey
from .source import CountingSource


def naive_ordered_accepted(query: Query, source: CountingSource) -> list[RowRef]:
    """返回过滤后、按查询稳定排序键（含 ord 裁决）排好序的全部行。"""
    refs = source.all_refs()
    refs.sort(key=lambda r: OrderKey(r, query.keys))
    return [r for r in refs if query.filter(r.row)]


def logical_result(query: Query, ordered_accepted: list[RowRef]) -> list[RowRef]:
    """按查询的 K/并列语义从有序过滤流中取出逻辑结果。"""
    if query.tie_mode is TieMode.EXACT_K:
        return ordered_accepted[: query.k]

    # INCLUDE_TIES：以第 K 个通过过滤的行的排序键为界，并入整个并列组。
    if len(ordered_accepted) <= query.k:
        return list(ordered_accepted)
    boundary = query.key_values(ordered_accepted[query.k - 1].row)
    return [r for r in ordered_accepted if query.key_values(r.row) == boundary]


def naive_run_query(query: Query, source: CountingSource) -> list[RowRef]:
    return logical_result(query, naive_ordered_accepted(query, source))


def boundary_tie_group(query: Query, ordered_accepted: list[RowRef]) -> list[RowRef]:
    """返回 K 分界处的完整并列组（无论该查询采用哪种 K 语义）。"""
    if not ordered_accepted:
        return []
    idx = min(query.k, len(ordered_accepted)) - 1
    boundary = query.key_values(ordered_accepted[idx].row)
    return [r for r in ordered_accepted if query.key_values(r.row) == boundary]
