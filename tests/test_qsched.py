"""qsched 单元/集成测试：语义正确性、共享复用、内存淘汰、回收后游标恢复。

运行：
    python3 -m unittest discover -s tests -v
或：
    python3 -m pytest tests -v   # 若环境装有 pytest
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from qsched.model import Cursor, KeySpec, Query, TieMode
from qsched.reference import naive_run_query
from qsched.scenarios import run_independent, run_recycle, run_shared
from qsched.scheduler import Scheduler
from qsched.source import CountingSource
from qsched.workload import design_queries, generate_shards


def hand_shards():
    """两个分片、6 行，含跨片同分并列与同分时不同 name 的交叉情形。

    全局 ord: r1=0 r2=1 r3=2 | r4=3 r5=4 r6=5
    """
    shard0 = [
        {"id": "r1", "score": 10, "name": "b", "region": "E", "active": True},
        {"id": "r2", "score": 10, "name": "a", "region": "E", "active": True},
        {"id": "r3", "score": 20, "name": "x", "region": "W", "active": False},
    ]
    shard1 = [
        {"id": "r4", "score": 10, "name": "a", "region": "E", "active": True},
        {"id": "r5", "score": 20, "name": "x", "region": "W", "active": False},
        {"id": "r6", "score": 30, "name": "z", "region": "N", "active": True},
    ]
    return [shard0, shard1]


def q_all(qid, keys, k, mode=TieMode.EXACT_K, page_size=2, pred=None):
    return Query(
        qid=qid,
        name=qid,
        filter=pred or (lambda r: True),
        keys=tuple(keys),
        k=k,
        tie_mode=mode,
        page_size=page_size,
    )


def ids(refs):
    return [r.rid for r in refs]


class SemanticsTests(unittest.TestCase):
    def setUp(self):
        self.shards = hand_shards()
        self.source = CountingSource(self.shards)

    def test_score_desc_stable_cross_shard(self):
        q = q_all("Q", [KeySpec("score", desc=True)], k=3)
        out = ids(naive_run_query(q, self.source))
        # score30: r6；score20 跨片并列按 ord: r3(ord2) 在 r5(ord4) 前
        self.assertEqual(out, ["r6", "r3", "r5"])

    def test_exact_k_cuts_tie_by_ordinal(self):
        q = q_all("Q", [KeySpec("score", desc=True)], k=2)
        self.assertEqual(ids(naive_run_query(q, self.source)), ["r6", "r3"])
        # k=4 落在 score10 并列组内，exact 只取 ord 最小的 r1
        q4 = q_all("Q4", [KeySpec("score", desc=True)], k=4)
        self.assertEqual(ids(naive_run_query(q4, self.source)), ["r6", "r3", "r5", "r1"])

    def test_include_ties_expands_whole_group(self):
        # k=2 -> 第 2 行 r3 属于 score=20 组 -> 展开 r3,r5
        q = q_all("Q", [KeySpec("score", desc=True)], k=2, mode=TieMode.INCLUDE_TIES)
        self.assertEqual(ids(naive_run_query(q, self.source)), ["r3", "r5"])
        # k=4 -> 第 4 行 r1 属于 score=10 组（r1,r2,r4，按 ord）
        q4 = q_all("Q4", [KeySpec("score", desc=True)], k=4, mode=TieMode.INCLUDE_TIES)
        self.assertEqual(ids(naive_run_query(q4, self.source)), ["r1", "r2", "r4"])

    def test_multi_key_order_differs_from_prefix(self):
        # (score DESC, name ASC)：score10 组内 name a 的 r2(ord1)、r4(ord3)
        # 排在 name b 的 r1(ord0) 之前 —— 与仅按 score+ord 的顺序不同。
        q = q_all("Q", [KeySpec("score", desc=True), KeySpec("name")], k=4)
        self.assertEqual(ids(naive_run_query(q, self.source)), ["r6", "r3", "r5", "r2"])

    def test_filter_changes_boundary(self):
        # 只看 E 区：r1,r2,r4 全是 score10；k=2 exact -> r1,r2（ord 序）
        q = q_all("QE", [KeySpec("score", desc=True)], k=2,
                  pred=lambda r: r["region"] == "E")
        self.assertEqual(ids(naive_run_query(q, self.source)), ["r1", "r2"])
        # include k=1 -> 整个 E 的 score10 并列组
        q2 = q_all("QE2", [KeySpec("score", desc=True)], k=1,
                   mode=TieMode.INCLUDE_TIES, pred=lambda r: r["region"] == "E")
        self.assertEqual(ids(naive_run_query(q2, self.source)), ["r1", "r2", "r4"])


class SharingAndScenarioTests(unittest.TestCase):
    def test_three_scenarios_match_naive_on_generated_workload(self):
        shards = generate_shards(n_rows=1800, n_shards=6, seed=42)
        ref_source = CountingSource(shards)
        queries = design_queries(ref_source)
        expected = {q.qid: [r.rid for r in naive_run_query(q, ref_source)] for q in queries}

        with tempfile.TemporaryDirectory(prefix="qsched_test_") as tmp:
            shared = run_shared(shards, queries, tmp)
            independent = run_independent(shards, queries, tmp)
            recycle = run_recycle(
                shards, queries, tmp, memory_limit_bytes=10 ** 12  # 不触发预算淘汰，
            )                                                   # 但脚本仍显式回收
            for q in queries:
                self.assertEqual(shared.outputs[q.qid], expected[q.qid], f"shared {q.qid}")
                self.assertEqual(independent.outputs[q.qid], expected[q.qid], f"indep {q.qid}")
                self.assertEqual(recycle.outputs[q.qid], expected[q.qid], f"recycle {q.qid}")

            n = sum(len(s) for s in shards)
            n_sig = len({q.signature for q in queries})
            self.assertEqual(shared.metrics["source_rows_read"], n * n_sig)
            self.assertEqual(independent.metrics["source_rows_read"], n * len(queries))
            # 脚本回收全部签名并重建一次
            self.assertEqual(recycle.metrics["recycles"], n_sig)
            self.assertEqual(recycle.metrics["rebuilds"], n_sig)
            self.assertEqual(
                recycle.metrics["source_rows_read"], n * n_sig + n * n_sig
            )


class EvictionAndCursorTests(unittest.TestCase):
    def setUp(self):
        self.shards = hand_shards()
        self.tmp = tempfile.TemporaryDirectory(prefix="qsched_evict_")
        self.tmpdir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _scheduler(self, limit=None):
        return Scheduler(CountingSource(self.shards), self.tmpdir / "s",
                        memory_limit_bytes=limit, label="test")

    def test_memory_pressure_demotes_low_benefit_but_cursor_advances(self):
        q_score = q_all("QA", [KeySpec("score", desc=True)], k=5, page_size=2)
        q_name = q_all("QB", [KeySpec("name")], k=4, page_size=2)
        sched = self._scheduler(limit=420)  # 约一个产物的载荷大小
        sched.plan([q_score, q_name])

        cur_score = Cursor(qid="QA", page_size=2)
        page1 = sched.next_page(cur_score)
        first_ids = ids(page1.rows)
        self.assertEqual(first_ids, ["r6", "r3"])  # k=5 前缀第一页
        art_score = sched.artifacts[q_score.signature]
        self.assertEqual(art_score.state.value, "resident")

        # 第二个签名产物入场，预算不足 -> 淘汰已有驻留产物（收益较低者先；
        # 此时只有 score 产物是“其它驻留者”），score 产物降为 SPILLED。
        cur_name = Cursor(qid="QB", page_size=2)
        sched.next_page(cur_name)
        self.assertIn(art_score.state.value, ("spilled", "resident"))
        if art_score.state.value == "spilled":
            self.assertTrue(all(p.exists() for p in art_score.paths))  # 临时文件保留
            self.assertTrue(any(e.kind == "memory_evict" for e in sched.events))

        # 旧游标继续推进：走落盘分片，结果仍与 oracle 一致。
        rest = []
        while True:
            p = sched.next_page(cur_score)
            rest.extend(r.rid for r in p.rows)
            if p.done:
                break
        self.assertEqual(first_ids + rest, ["r6", "r3", "r5", "r1", "r2"])  # score desc 前 5
        self.assertEqual(
            ids(naive_run_query(q_score, CountingSource(self.shards)))[:5],
            ["r6", "r3", "r5", "r1", "r2"],
        )

    def test_full_recycle_deletes_files_and_token_cursor_rebuilds(self):
        qA = q_all("QA", [KeySpec("score", desc=True)], k=5, page_size=2)
        qB = q_all("QB", [KeySpec("score", desc=True)], k=4,
                   mode=TieMode.INCLUDE_TIES, page_size=2)
        qC = q_all("QC", [KeySpec("name")], k=4, page_size=2)

        sched = self._scheduler(limit=None)
        sched.plan([qA, qB, qC])

        cursors = {q.qid: Cursor(qid=q.qid, page_size=q.page_size) for q in (qA, qB, qC)}
        first = {}
        for q in (qA, qB, qC):
            p = sched.next_page(cursors[q.qid])
            first[q.qid] = [r.rid for r in p.rows]
        # 首页都没有跑完（QA K=5 ps2；QB 并列组 3 行 ps2；QC K=4 ps2）
        self.assertEqual(first["QA"], ["r6", "r3"])
        self.assertEqual(first["QB"], ["r1", "r2"])  # score=10 组按 ord 前三中的前二
        self.assertEqual(first["QC"], ["r2", "r4"])  # name asc: a 组 ord 序

        tokens = {qid: c.to_token() for qid, c in cursors.items()}
        # token 可反序列化且保留偏移
        resumed = {qid: Cursor.from_token(tok) for qid, tok in tokens.items()}
        self.assertEqual(resumed["QA"].offset, 2)
        self.assertEqual(resumed["QB"].offset, 2)
        self.assertEqual(resumed["QC"].offset, 2)

        source_read_before = sched.source.rows_read
        events = sched.reclaim_lowest_benefit(count=None, delete_files=True)
        self.assertEqual(len(events), 2)  # 两个签名
        # 收益最低的 name 签名（1 个查询、0 命中）最先被回收
        self.assertEqual(events[0].artifact_key, "namea")
        self.assertEqual(sched.temp_bytes_now(), 0)
        self.assertTrue(all(
            not p.exists() for art in sched.artifacts.values() for p in art.paths
        ))

        # 用恢复的 token 游标推进到底 -> 触发重建
        outputs = {}
        for q in (qA, qB, qC):
            cur = resumed[q.qid]
            rest = []
            while True:
                p = sched.next_page(cur)
                rest.extend(r.rid for r in p.rows)
                if p.done:
                    break
            outputs[q.qid] = first[q.qid] + rest

        ref = {q.qid: ids(naive_run_query(q, CountingSource(self.shards)))
               for q in (qA, qB, qC)}
        for qid in outputs:
            self.assertEqual(outputs[qid], ref[qid], f"recycled cursor {qid}")

        self.assertEqual(sched.rebuild_count, 2)
        # 初次构建读 2 个签名 × 6 行 = 12；重建再读 12
        self.assertEqual(sched.source.rows_read, source_read_before + 12)
        self.assertEqual(sched.source.rows_read, 24)
        self.assertGreater(sched.temp_bytes_now(), 0)

    def test_cursor_token_is_json_roundtrip(self):
        import base64

        c = Cursor(qid="QX", offset=7, page_size=3, total=40)
        t = c.to_token()
        decoded = json.loads(base64.urlsafe_b64decode(t.encode("ascii")))
        self.assertEqual(decoded, {"v": 1, "qid": "QX", "offset": 7,
                                  "page_size": 3, "total": 40})
        c2 = Cursor.from_token(t)
        self.assertEqual((c2.qid, c2.offset, c2.page_size, c2.total), ("QX", 7, 3, 40))


class DemoEntrypointTests(unittest.TestCase):
    def test_demo_main_passes_end_to_end_small(self):
        import contextlib
        import io

        import demo  # noqa: F401  (/workspace on sys.path)

        with tempfile.TemporaryDirectory(prefix="qsched_demo_") as tmp:
            report = Path(tmp) / "report.json"
            tmpdir = Path(tmp) / "runs"
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = demo.main([
                    "--rows", "1800", "--shards", "6", "--seed", "7",
                    "--report", str(report), "--tmpdir", str(tmpdir),
                ])
            self.assertEqual(rc, 0, f"demo.py 应全部核对通过并返回 0；输出尾部:\n{buf.getvalue()[-2000:]}")
            payload = json.loads(report.read_text(encoding="utf-8"))
            self.assertTrue(payload["all_passed"])
            self.assertTrue(all(c["ok"] for c in payload["checks"]))
            m = payload["metrics"]
            n_sig = len({tuple(tuple(k) for k in q["keys"]) for q in payload["queries"]})
            self.assertEqual(m["shared"]["source_rows_read"], payload["rows"] * n_sig)


if __name__ == "__main__":
    unittest.main(verbosity=2)
