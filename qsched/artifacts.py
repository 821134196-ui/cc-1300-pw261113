"""共享的“已排序分片”产物。

一个 :class:`SharedArtifact` 对应一个排序签名：把输入的每个原始分片按该签名
稳定排序后，以 JSONL 临时文件写到临时目录（每行 ``{"ord", "shard", "row"}``），
多个同签名查询通过 k 路归并复用这套文件。

生命周期（内存预算驱动）::

    BUILD ──> RESIDENT （排序后的分片行同时驻留内存，临时文件为落盘副本）
                  │  内存超预算，按收益淘汰（撤掉内存共享结果）
                  ▼
              SPILLED   （释放驻留行，扫描直接读临时文件；游标不受影响）
                  │  回收策略 / 显式回收（连同临时文件删除）
                  ▼
              RECYCLED  （产物不存在；游标推进时透明重建：重读源 -> 重排 -> 重写）
                  │  ensure_available()
                  └──> RESIDENT（重建）

收益分 :meth:`SharedArtifact.benefit_score` 用“可节省的源行工作量”度量：
计划复用的查询数 × 分片总行数 + 实际共享命中次数 × 总行数。分数越低越先被
淘汰/回收。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

from .model import RowRef, Signature, SortKeys


class ArtifactState(str, Enum):
    RESIDENT = "resident"
    SPILLED = "spilled"
    RECYCLED = "recycled"


def encode_ref(ref: RowRef) -> bytes:
    """临时文件/内存计量共用的紧凑编码（不含换行）。"""
    return json.dumps(
        {"ord": ref.ord, "shard": ref.shard, "row": ref.row},
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def decode_ref(line: bytes | str) -> RowRef:
    obj = json.loads(line)
    return RowRef(ord=int(obj["ord"]), shard=int(obj.get("shard", 0)), row=obj["row"])


def signature_token(sig: Signature) -> str:
    """把签名压成稳定的短目录名片段。"""
    return "_".join(f"{f}{'d' if d else 'a'}" for f, d in sig)


@dataclass
class SharedArtifact:
    signature: Signature
    keys: SortKeys
    dir: Path
    paths: list[Path] = field(default_factory=list)
    #: RESIDENT 时持有排序后的各分片 RowRef；SPILLED/RECYCLED 时为 None。
    shards: list[list[RowRef]] | None = None
    state: ArtifactState = ArtifactState.RECYCLED
    row_count: int = 0
    memory_bytes: int = 0
    file_bytes: int = 0
    planned_users: int = 1
    open_count: int = 0
    hit_count: int = 0
    build_count: int = 0
    recycle_count: int = 0
    last_event: str = ""

    @property
    def key(self) -> str:
        return signature_token(self.signature)

    def benefit_score(self) -> int:
        """共享收益（单位：可避免的源行处理量）。"""
        return (
            self.planned_users * self.row_count
            + self.hit_count * self.row_count
        )

    def resident_bytes(self) -> int:
        return self.memory_bytes if self.state is ArtifactState.RESIDENT else 0

    def existing_file_bytes(self) -> int:
        total = 0
        for p in self.paths:
            try:
                total += p.stat().st_size
            except FileNotFoundError:
                continue
        return total

    def delete_files(self) -> int:
        """删除全部临时分片文件，返回删除的字节数。"""
        freed = 0
        for p in self.paths:
            try:
                size = p.stat().st_size
                p.unlink()
                freed += size
            except FileNotFoundError:
                pass
        self.file_bytes = 0
        return freed

    def drop_resident(self) -> None:
        """释放内存中的排序分片（保留临时文件）。"""
        self.shards = None
        if self.state is ArtifactState.RESIDENT:
            self.state = ArtifactState.SPILLED

    def mark_recycled(self) -> None:
        self.shards = None
        self.state = ArtifactState.RECYCLED
        self.file_bytes = 0
        self.recycle_count += 1


def directory_bytes(root: Path) -> int:
    total = 0
    if not root.exists():
        return 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            try:
                total += (Path(dirpath) / name).stat().st_size
            except FileNotFoundError:
                pass
    return total
