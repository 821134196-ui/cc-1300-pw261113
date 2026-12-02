"""稳定排序键的方向感知比较与 k 路归并键。

所有排序/归并都收敛到同一个全序键 :class:`OrderKey`：

    (按 KeySpec 方向逐字段比较, ...) + (ord 升序)

因此：
* 构建分片时用它做一次稳定全序排序（ord 已保证并列时保持输入次序）；
* 多片归并堆用它比较，跨分片的并列行也按全局 ord 裁决；
* 独立执行 / 共享 / 回收三条路径得到的顺序逐行一致。
"""

from __future__ import annotations

from typing import Any, Iterable, Iterator

import heapq

from .model import KeySpec, RowRef, SortKeys


def compare_field(a: Any, b: Any, desc: bool = False) -> int:
    """按给定方向比较两个字段值，返回 -1 / 0 / 1。

    ``None`` 视为最小值（升序时在最前）；布尔按整数处理；数值按数值比较；
    其它不可直接比较的类型回退到 ``str`` 比较，保证不会因混合类型崩溃。
    """
    if a is None and b is None:
        return 0
    if a is None:
        c = -1
    elif b is None:
        c = 1
    else:
        try:
            if a < b:
                c = -1
            elif a > b:
                c = 1
            else:
                c = 0
        except TypeError:
            sa, sb = str(a), str(b)
            c = -1 if sa < sb else (1 if sa > sb else 0)
    return -c if desc else c


class OrderKey:
    """一行在某排序签名下的全序键（含 ord 最终 tie-break）。"""

    __slots__ = ("_fields", "ord")

    def __init__(self, ref: RowRef, keys: SortKeys) -> None:
        self._fields: tuple[tuple[Any, bool], ...] = tuple(
            (ref.row.get(k.field), k.desc) for k in keys
        )
        self.ord = ref.ord

    def __lt__(self, other: "OrderKey") -> bool:
        for (va, da), (vb, db) in zip(self._fields, other._fields):
            # 两个键的方向定义来自同一签名，da == db；用任一个即可。
            c = compare_field(va, vb, da)
            if c != 0:
                return c < 0
        return self.ord < other.ord

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return f"OrderKey(fields={self._fields}, ord={self.ord})"


def sort_shard_in_place(refs: list[RowRef], keys: SortKeys) -> list[RowRef]:
    """把一个分片的 RowRef 列表按签名做稳定全序排序（原地并返回）。"""
    refs.sort(key=lambda r: OrderKey(r, keys))
    return refs


def merge_sorted_shards(
    shard_iterators: Iterable[Iterator[RowRef]], keys: SortKeys
) -> Iterator[RowRef]:
    """对若干个“已按同一签名排好序”的分片流做 k 路稳定归并。

    堆元素为 ``(OrderKey, shard_index, seq, ref, iterator)``；``seq`` 仅用于
    在极端情况下避免比较迭代器，OrderKey 本身因含全局唯一 ord 已是全序。
    """
    heap: list[tuple[OrderKey, int, int, RowRef, Iterator[RowRef]]] = []
    seq = 0
    for shard_index, it in enumerate(shard_iterators):
        try:
            first = next(it)
        except StopIteration:
            continue
        heapq.heappush(heap, (OrderKey(first, keys), shard_index, seq, first, it))
        seq += 1

    while heap:
        _key, shard_index, _seq, ref, it = heapq.heappop(heap)
        yield ref
        try:
            nxt = next(it)
        except StopIteration:
            continue
        heapq.heappush(heap, (OrderKey(nxt, keys), shard_index, seq, nxt, it))
        seq += 1
