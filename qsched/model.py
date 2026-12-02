"""小查询调度器：多查询复用稳定排序后的分片。

核心概念
--------
* :class:`~qsched.model.Query` 描述一个查询：过滤条件、稳定排序键、``K`` 与
  并列语义（``exact_k`` 精确 K 行 / ``include_ties`` 返回 K 所在的整个并列组）。
* 排序键签名（signature）相同的查询共享一套“已排序分片”临时文件
  （:class:`~qsched.artifacts.SharedArtifact`）。过滤与 K/并列语义在扫描时
  按查询各自施加——共享的只是顺序，不是结果。
* 内存预算下按收益分淘汰低收益共享结果（内存驻留副本 -> 落盘 Spilled；
  或连同临时文件一起回收 Recycled）。已发出的分页游标只携带
  ``(query_id, offset, page_size)``，推进时若共享产物已被回收则透明重建，
  因此游标始终可以继续。
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Optional


class TieMode(str, Enum):
    """K 与并列行的处理语义。"""

    #: 稳定顺序下严格返回前 K 行；第 K 行附近的并列按全局输入次序(ord)裁决。
    EXACT_K = "exact_k"

    #: K 只用于定位分界：返回“第 K 个通过过滤的行”所属的、在全部排序键上
    #: 完全相等的整个并列组（结果行数可能 > K）。
    INCLUDE_TIES = "include_ties"


@dataclass(frozen=True)
class KeySpec:
    """一个稳定排序键。``desc=True`` 表示降序。"""

    field: str
    desc: bool = False

    def canonical(self) -> tuple[str, bool]:
        return (self.field, self.desc)


SortKeys = tuple[KeySpec, ...]
Signature = tuple[tuple[str, bool], ...]


def signature_of(keys: SortKeys) -> Signature:
    return tuple(k.canonical() for k in keys)


@dataclass
class Query:
    """一个调度查询。

    ``filter`` 只读取行字典，不得修改输入。排序的最终 tie-break 是行在原始
    输入中的全局序号 ``ord``（分片顺序 + 分片内位置），因此同一签名的排序
    结果对任何执行路径都逐行一致。
    """

    qid: str
    name: str
    filter: Callable[[dict[str, Any]], bool]
    keys: SortKeys
    k: int
    tie_mode: TieMode = TieMode.EXACT_K
    page_size: int = 10
    filter_desc: str = ""
    focus: Optional[dict[str, Any]] = field(default=None, compare=False)

    def __post_init__(self) -> None:
        if self.k < 1:
            raise ValueError(f"query {self.qid}: k must be >= 1, got {self.k}")
        if self.page_size < 1:
            raise ValueError(f"query {self.qid}: page_size must be >= 1")
        if not self.keys:
            raise ValueError(f"query {self.qid}: at least one sort key is required")

    @property
    def signature(self) -> Signature:
        return signature_of(self.keys)

    def key_values(self, row: dict[str, Any]) -> tuple[Any, ...]:
        """声明的排序键原始值（不含 ord tie-break，用于并列判定）。"""
        return tuple(row.get(k.field) for k in self.keys)

    def mode_label(self) -> str:
        if self.tie_mode is TieMode.EXACT_K:
            return f"exact_k(K={self.k}, 稳定次序截断)"
        return f"include_ties(K={self.k}, 并入整个并列组)"


@dataclass(frozen=True)
class RowRef:
    """带全局输入序号的行引用。

    ``ord`` 在整个输入（所有分片按顺序拼接）中唯一且递增，是稳定排序的
    最终裁决键；``shard`` 是来源分片下标；``row`` 是原始行字典。
    """

    ord: int
    shard: int
    row: dict[str, Any]

    @property
    def rid(self) -> Any:
        return self.row.get("id", self.ord)


@dataclass
class Cursor:
    """分页游标。

    游标本身是可序列化的不透明 token（base64 JSON），只记录查询与已交付
    偏移；调度器持有查询定义与（可能被回收的）共享产物，推进时按确定性
    顺序重算逻辑结果并切片，所以共享结果被撤掉后游标仍可推进。
    """

    qid: str
    offset: int = 0
    page_size: int = 10
    total: Optional[int] = None
    token_version: int = 1

    def to_token(self) -> str:
        payload = {
            "v": self.token_version,
            "qid": self.qid,
            "offset": self.offset,
            "page_size": self.page_size,
            "total": self.total,
        }
        raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii")

    @classmethod
    def from_token(cls, token: str) -> "Cursor":
        raw = base64.urlsafe_b64decode(token.encode("ascii"))
        payload = json.loads(raw.decode("utf-8"))
        if payload.get("v") != 1:
            raise ValueError(f"unsupported cursor token version: {payload.get('v')}")
        return cls(
            qid=payload["qid"],
            offset=int(payload["offset"]),
            page_size=int(payload["page_size"]),
            total=payload.get("total"),
        )


@dataclass
class Page:
    """一次游标推进返回的一页。"""

    rows: list[RowRef]
    offset: int
    total: int
    done: bool
    scanned: int


@dataclass
class EvictionEvent:
    """一次共享结果淘汰/回收事件。"""

    seq: int
    kind: str  # "memory_evict"（内存淘汰，落盘保留） | "recycle"（连临时文件一起回收）
    signature: Signature
    artifact_key: str
    reason: str
    benefit_score: int
    freed_bytes: int
    resident_bytes_after: int
    detail: str = ""
