"""输入数据源与行数计量。

演示/测试中的输入是内存中的分片列表（同一输入被三种执行场景复用）。
:class:`CountingSource` 只负责按分片交付带全局 ``ord`` 的 :class:`RowRef`，
并精确统计“从原始输入读过多少行”——每次构建/重建排序分片都会把每个分片
完整读一遍，淘汰后重建会再次计数，这正是报告里 ``source_rows_read`` 的来源。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import RowRef


@dataclass
class CountingSource:
    shards: list[list[dict[str, Any]]]
    label: str = "input"
    rows_read: int = 0
    shard_reads: int = 0
    read_events: list[tuple[int, int]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self._offsets: list[int] = []
        total = 0
        for shard in self.shards:
            self._offsets.append(total)
            total += len(shard)
        self.total_rows = total

    @property
    def n_shards(self) -> int:
        return len(self.shards)

    def read_shard_refs(self, shard_index: int) -> list[RowRef]:
        """读取一个原始分片，返回带全局 ord 的 RowRef 列表，并累计读数。"""
        rows = self.shards[shard_index]
        base = self._offsets[shard_index]
        self.rows_read += len(rows)
        self.shard_reads += 1
        self.read_events.append((shard_index, len(rows)))
        return [
            RowRef(ord=base + pos, shard=shard_index, row=row)
            for pos, row in enumerate(rows)
        ]

    def all_refs(self) -> list[RowRef]:
        """按全局输入顺序展开全部行（参考实现/造数核对用，不计入调度读数）。"""
        out: list[RowRef] = []
        for j in range(self.n_shards):
            out.extend(
                RowRef(ord=self._offsets[j] + p, shard=j, row=r)
                for p, r in enumerate(self.shards[j])
            )
        return out

    def reset_counters(self) -> None:
        self.rows_read = 0
        self.shard_reads = 0
        self.read_events.clear()
