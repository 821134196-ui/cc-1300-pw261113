"""查询调度器：共享排序分片、内存预算淘汰与可恢复分页游标。"""

from __future__ import annotations

from pathlib import Path
from typing import Iterator, Optional

from .artifacts import (
    ArtifactState,
    SharedArtifact,
    directory_bytes,
    decode_ref,
    encode_ref,
    signature_token,
)
from .model import (
    Cursor,
    EvictionEvent,
    Page,
    Query,
    RowRef,
    Signature,
    TieMode,
)
from .ordering import merge_sorted_shards, sort_shard_in_place
from .reference import logical_result
from .source import CountingSource


class Scheduler:
    """多查询共享排序分片的小调度器。

    Parameters
    ----------
    source:
        原始输入（分片）计数器；每次构建/重建共享产物都会重读源分片。
    tmp_root:
        临时文件根目录，每个排序签名一个子目录。
    memory_limit_bytes:
        驻留共享结果（内存中的排序分片载荷）的字节预算；``None`` 表示不限。
        超预算时按 :meth:`SharedArtifact.benefit_score` 从低到高淘汰。
    label:
        场景标签，仅用于报告。
    """

    def __init__(
        self,
        source: CountingSource,
        tmp_root: str | Path,
        memory_limit_bytes: Optional[int] = None,
        label: str = "scheduler",
    ) -> None:
        self.source = source
        self.tmp_root = Path(tmp_root)
        self.tmp_root.mkdir(parents=True, exist_ok=True)
        self.memory_limit_bytes = memory_limit_bytes
        self.label = label

        self.queries: dict[str, Query] = {}
        self.planned_users: dict[Signature, int] = {}
        self.artifacts: dict[Signature, SharedArtifact] = {}

        self.events: list[EvictionEvent] = []
        self.temp_bytes_written_total = 0
        self.temp_peak_bytes = directory_bytes(self.tmp_root)
        self.rows_scanned_total = 0
        self.pages_served = 0
        self.rebuild_count = 0
        self._event_seq = 0

    # ------------------------------------------------------------------ 注册
    def register(self, query: Query) -> Query:
        self.queries[query.qid] = query
        return query

    def plan(self, queries: list[Query]) -> None:
        """注册查询并按排序签名统计计划复用方数量（收益分的输入）。"""
        self.queries.update({q.qid: q for q in queries})
        users: dict[Signature, int] = {}
        for q in queries:
            users[q.signature] = users.get(q.signature, 0) + 1
        self.planned_users = users

    # ------------------------------------------------------------- 指标快照
    def resident_bytes(self) -> int:
        return sum(a.resident_bytes() for a in self.artifacts.values())

    def temp_bytes_now(self) -> int:
        return directory_bytes(self.tmp_root)

    def metric_snapshot(self) -> dict:
        return {
            "label": self.label,
            "source_rows_read": self.source.rows_read,
            "rows_scanned": self.rows_scanned_total,
            "pages_served": self.pages_served,
            "rebuilds": self.rebuild_count,
            "temp_written_bytes": self.temp_bytes_written_total,
            "temp_now_bytes": self.temp_bytes_now(),
            "temp_peak_bytes": max(self.temp_peak_bytes, self.temp_bytes_now()),
            "resident_bytes": self.resident_bytes(),
            "evictions": len(self.events),
            "memory_evictions": sum(1 for e in self.events if e.kind == "memory_evict"),
            "recycles": sum(1 for e in self.events if e.kind == "recycle"),
        }

    def _record_event(self, kind: str, art: SharedArtifact, reason: str,
                       freed: int, detail: str = "") -> EvictionEvent:
        self._event_seq += 1
        ev = EvictionEvent(
            seq=self._event_seq,
            kind=kind,
            signature=art.signature,
            artifact_key=art.key,
            reason=reason,
            benefit_score=art.benefit_score(),
            freed_bytes=freed,
            resident_bytes_after=self.resident_bytes(),
            detail=detail,
        )
        self.events.append(ev)
        art.last_event = kind
        return ev

    # ------------------------------------------------------------- 产物构建
    def _artifact_dir(self, sig: Signature) -> Path:
        import hashlib

        h = hashlib.sha1(repr(sig).encode("utf-8")).hexdigest()[:8]
        name = f"art_{signature_token(sig)[:48]}_{h}"
        d = self.tmp_root / name
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _materialize(self, art: SharedArtifact) -> None:
        """从源读取全部分片 -> 稳定排序 -> 写 JSONL 临时文件 -> 驻留。"""
        shards: list[list[RowRef]] = []
        paths: list[Path] = []
        written = 0
        memory_bytes = 0
        for j in range(self.source.n_shards):
            refs = self.source.read_shard_refs(j)  # 计入 source_rows_read
            sort_shard_in_place(refs, art.keys)
            path = art.dir / f"shard_{j:04d}.jsonl"
            with open(path, "wb") as fh:
                for ref in refs:
                    payload = encode_ref(ref)
                    fh.write(payload)
                    fh.write(b"\n")
                    written += len(payload) + 1
                    memory_bytes += len(payload)
            shards.append(refs)
            paths.append(path)

        art.paths = paths
        art.shards = shards
        art.state = ArtifactState.RESIDENT
        art.row_count = sum(len(s) for s in shards)
        art.memory_bytes = memory_bytes
        art.file_bytes = sum(p.stat().st_size for p in paths)
        art.build_count += 1
        self.temp_bytes_written_total += written
        peak = self.temp_bytes_now()
        if peak > self.temp_peak_bytes:
            self.temp_peak_bytes = peak

    def _get_or_create(self, query: Query) -> SharedArtifact:
        sig = query.signature
        art = self.artifacts.get(sig)
        if art is None:
            art = SharedArtifact(
                signature=sig,
                keys=query.keys,
                dir=self._artifact_dir(sig),
                planned_users=self.planned_users.get(sig, 1),
            )
            self.artifacts[sig] = art
            self._materialize(art)
            self._admit(art)
        return art

    def ensure_available(self, query: Query) -> SharedArtifact:
        """返回查询所需产物；若已被回收则透明重建（游标推进的关键）。"""
        sig = query.signature
        art = self.artifacts.get(sig)
        if art is None:
            return self._get_or_create(query)

        if art.state is ArtifactState.RECYCLED:
            self.rebuild_count += 1
            self._materialize(art)  # 重读源、重排、重写临时文件
            self._admit(art)
        else:
            art.hit_count += 1
        return art

    # ------------------------------------------------------------- 内存淘汰
    def _admit(self, newcomer: SharedArtifact) -> None:
        """新产物驻留后，若超过内存预算，按收益分淘汰其它驻留产物。"""
        if self.memory_limit_bytes is None:
            return
        while self.resident_bytes() > self.memory_limit_bytes:
            victims = [
                a for a in self.artifacts.values()
                if a.state is ArtifactState.RESIDENT and a is not newcomer
            ]
            if not victims:
                # 单个产物本身就超过预算：作为当前工作集保留（小调度器不做分块）。
                break
            victim = min(victims, key=lambda a: (a.benefit_score(), a.key))
            freed = victim.memory_bytes
            victim.drop_resident()
            self._record_event(
                "memory_evict", victim,
                reason=f"内存预算 {self.memory_limit_bytes}B；驻留 {self.resident_bytes() + freed}B 超限，"
                       f"淘汰收益最低的共享结果（保留临时文件，扫描改走落盘）",
                freed=freed,
                detail=f"benefit={victim.benefit_score()}, users={victim.planned_users}",
            )

    def enforce_memory_limit(self, delete_files: bool = False) -> list[EvictionEvent]:
        """主动把驻留量压到预算以内（演示/测试用）。"""
        events: list[EvictionEvent] = []
        if self.memory_limit_bytes is None:
            return events
        while self.resident_bytes() > self.memory_limit_bytes:
            residents = [
                a for a in self.artifacts.values()
                if a.state is ArtifactState.RESIDENT
            ]
            if not residents:
                break
            victim = min(residents, key=lambda a: (a.benefit_score(), a.key))
            if delete_files:
                events.append(self.recycle(victim, reason="主动内存回收：预算压力下撤掉低收益共享结果"))
            else:
                freed = victim.memory_bytes
                victim.drop_resident()
                events.append(self._record_event(
                    "memory_evict", victim,
                    reason="主动内存淘汰：释放驻留载荷，临时文件保留",
                    freed=freed,
                ))
        return events

    def recycle(self, art: SharedArtifact, reason: str) -> EvictionEvent:
        """彻底撤掉一个共享结果：释放内存并删除临时文件（回收）。"""
        freed_files = art.delete_files()
        freed_mem = art.memory_bytes if art.state is ArtifactState.RESIDENT else 0
        art.mark_recycled()
        ev = self._record_event(
            "recycle", art, reason=reason,
            freed=freed_files + freed_mem,
            detail=f"temp_freed={freed_files}B, mem_freed={freed_mem}B, "
                   f"benefit={art.benefit_score()}, users={art.planned_users}",
        )
        return ev

    def reclaim_lowest_benefit(
        self, count: Optional[int] = None, delete_files: bool = True,
        reason: str = "内存/资源受限：按收益从低到高回收共享结果",
    ) -> list[EvictionEvent]:
        """按收益分升序回收产物；``count=None`` 表示回收全部。"""
        ranked = sorted(
            self.artifacts.values(),
            key=lambda a: (a.benefit_score(), a.key),
        )
        if count is not None:
            ranked = ranked[:count]
        events: list[EvictionEvent] = []
        for art in ranked:
            if delete_files:
                events.append(self.recycle(art, reason=reason))
            else:
                if art.state is ArtifactState.RESIDENT:
                    freed = art.memory_bytes
                    art.drop_resident()
                    events.append(self._record_event(
                        "memory_evict", art, reason=reason, freed=freed,
                    ))
        self.temp_peak_bytes = max(self.temp_peak_bytes, self.temp_bytes_now())
        return events

    # ------------------------------------------------------------- 扫描/执行
    def _stream_refs(self, art: SharedArtifact) -> list[Iterator[RowRef]]:
        """返回各分片的有序迭代器列表；驻留走内存，否则读临时文件。"""
        if art.state is ArtifactState.RESIDENT and art.shards is not None:
            return [iter(shard) for shard in art.shards]

        def file_iter(path: Path):
            with open(path, "rb") as fh:
                for line in fh:
                    line = line.strip()
                    if line:
                        yield decode_ref(line)

        return [file_iter(p) for p in art.paths]

    def compute_logical(
        self, query: Query, art: SharedArtifact
    ) -> tuple[list[RowRef], int]:
        """扫描共享排序分片，施加查询自己的过滤与 K/并列语义。

        返回 ``(逻辑结果行, 扫描过的分片行数)``。
        """
        art.open_count += 1
        shard_iters = self._stream_refs(art)
        stream = merge_sorted_shards(shard_iters, query.keys)

        accepted: list[RowRef] = []
        scanned = 0
        if query.tie_mode is TieMode.EXACT_K:
            for ref in stream:
                scanned += 1
                if query.filter(ref.row):
                    accepted.append(ref)
                    if len(accepted) >= query.k:
                        break
            return logical_result(query, accepted), scanned

        # INCLUDE_TIES：找到第 K 个命中行的并列键，继续扫过整个并列组。
        boundary = None
        for ref in stream:
            scanned += 1
            if not query.filter(ref.row):
                continue
            accepted.append(ref)
            if len(accepted) == query.k:
                boundary = query.key_values(ref.row)
            if boundary is not None and query.key_values(ref.row) != boundary:
                break
        return logical_result(query, accepted), scanned

    def next_page(self, cursor: Cursor) -> Page:
        """推进一个已发出的分页游标一页（游标被回收后也能透明重建）。"""
        query = self.queries[cursor.qid]
        art = self.ensure_available(query)
        result, scanned = self.compute_logical(query, art)

        start = cursor.offset
        page_rows = result[start : start + cursor.page_size]
        cursor.offset += len(page_rows)
        cursor.total = len(result)
        self.rows_scanned_total += scanned
        self.pages_served += 1
        return Page(
            rows=page_rows,
            offset=start,
            total=len(result),
            done=cursor.offset >= len(result),
            scanned=scanned,
        )

    # ------------------------------------------------------------- 便捷驱动
    def run_to_completion(
        self, query: Query, cursor: Optional[Cursor] = None
    ) -> tuple[list[RowRef], Cursor, list[Page]]:
        """从偏移 0（或给定游标）把查询跑完，返回全部逻辑结果行。"""
        cur = cursor or Cursor(qid=query.qid, page_size=query.page_size)
        pages: list[Page] = []
        out: list[RowRef] = []
        while True:
            page = self.next_page(cur)
            pages.append(page)
            out.extend(page.rows)
            if page.done:
                break
        return out, cur, pages
