#!/usr/bin/env python3
"""小查询调度器 —— 三场景同输入核对演示。

运行::

    python3 demo.py                 # 默认 12000 行 / 6 分片 / 固定种子
    python3 demo.py --rows 6000    # 小规模快速跑
    python3 -m unittest discover -s tests -v

做的事：
1. 生成一份确定性输入（6 个分片，排序键量化制造大量并列）；
2. 设计 6 个查询：3 个共享 ``score DESC`` 签名、2 个共享
   ``(score DESC, name ASC)``、1 个 ``created_at ASC``；K 与并列语义
   分 ``exact_k``（稳定次序截断）与 ``include_ties``（并入整个并列组）；
3. 同一输入分别跑 **共享 / 独立执行 / 回收** 三种场景；
4. 与朴素参考实现逐行核对有序结果（重点是 K 分界处的并列行）；
5. 输出每个场景的“读过的源行数”和“临时文件大小”，以及淘汰/重建事件；
6. 全部核对通过时退出码 0，否则退出码 1。
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path
from typing import Any

from qsched.artifacts import encode_ref
from qsched.model import TieMode
from qsched.report import human_bytes, metrics_machine_lines, render_metrics_table, short_ids, write_json_report
from qsched.reference import naive_run_query
from qsched.scenarios import run_independent, run_recycle, run_shared
from qsched.source import CountingSource
from qsched.workload import N_SHARDS, SEED, generate_shards, design_queries


def build_checks(
    queries,
    reference_outputs: dict[str, list[Any]],
    results: dict[str, Any],
) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    by_name = {r.name: r for r in results.values()}

    # 1) 四个执行路径的有序行序列必须完全一致（含并列行的次序）。
    for q in queries:
        ref_ids = reference_outputs[q.qid]
        shared_ids = by_name["shared"].outputs[q.qid]
        indep_ids = by_name["independent"].outputs[q.qid]
        recyc_ids = by_name["recycle"].outputs[q.qid]
        ok = ref_ids == shared_ids == indep_ids == recyc_ids
        add(
            f"tie-row-equivalence[{q.qid}]",
            ok,
            f"{q.name}: 结果 {len(ref_ids)} 行；"
            f"reference/shared/independent/recycle 有序 id 序列"
            f"{'完全一致' if ok else '不一致!'}",
        )

        # 2) K / 并列语义不变量。
        focus = q.focus or {}
        group_ids = list(focus.get("tie_group_ids", []))
        out_ids = ref_ids
        if q.tie_mode is TieMode.EXACT_K:
            ok_k = len(out_ids) == q.k
            admitted_tie = [i for i in out_ids if i in set(group_ids)]
            add(
                f"semantics-exact_k[{q.qid}]",
                ok_k,
                f"K={q.k} 严格返回 {len(out_ids)} 行；分界并列组共 {len(group_ids)} 行，"
                f"其中按稳定 ord 进入结果的并列行 {len(admitted_tie)} 行"
                f"（{short_ids(admitted_tie, 8)}）；组内其余并列行被 K 截断",
            )
        else:
            ok_tie = out_ids == group_ids
            add(
                f"semantics-include_ties[{q.qid}]",
                ok_tie,
                f"K={q.k} 定位分界，返回整个并列组 {len(out_ids)} 行 "
                f"（组大小 {len(group_ids)}）；输出==并列组: {ok_tie}",
            )

        # 3) 回收场景的游标 token 确实保留了首页偏移且跨回收推进成功。
        rec = by_name["recycle"]
        phase1 = next(p for p in rec.phases if p["phase"] == "after_page1")
        first_n = phase1["first_page_rows"][q.qid]
        ok_cursor = len(rec.outputs[q.qid]) >= first_n and len(rec.outputs[q.qid]) == len(ref_ids)
        add(
            f"cursor-survives-recycle[{q.qid}]",
            ok_cursor,
            f"首页交付 {first_n} 行后回收全部共享产物；token 恢复游标并推进，"
            f"最终共 {len(rec.outputs[q.qid])} 行",
        )

    return checks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="qsched 三场景共享/独立/回收核对演示")
    parser.add_argument("--rows", type=int, default=12_000, help="输入总行数（会对齐到分片数整数倍）")
    parser.add_argument("--shards", type=int, default=N_SHARDS, help="分片数")
    parser.add_argument("--seed", type=int, default=SEED, help="随机种子")
    parser.add_argument("--report", type=str, default="qsched_report.json", help="JSON 报告输出路径")
    parser.add_argument("--tmpdir", type=str, default=None, help="临时文件根目录（默认系统临时目录）")
    args = parser.parse_args(argv)

    n_shards = args.shards
    n_rows = max(n_shards * 2, ((args.rows + n_shards - 1) // n_shards) * n_shards)

    print("=" * 100)
    print("小查询调度器：多查询复用排序分片 —— 共享 / 独立执行 / 回收 三场景并列行核对")
    print("=" * 100)

    # ---- 同一输入 ---------------------------------------------------------
    shards = generate_shards(n_rows=n_rows, n_shards=n_shards, seed=args.seed)
    total_rows = sum(len(s) for s in shards)
    ref_source = CountingSource(shards, label="reference")
    queries = design_queries(ref_source)

    run_dir = Path(args.tmpdir) if args.tmpdir else Path(
        tempfile.mkdtemp(prefix="qsched_run_", dir="/tmp")
    )
    run_dir.mkdir(parents=True, exist_ok=True)

    # 单个排序分片集的临时体积（每条记录的紧凑编码 + 换行；与签名无关）。
    unit_payload = sum(len(encode_ref(r)) for r in ref_source.all_refs())
    unit_file_bytes = unit_payload + total_rows  # 每行一个 '\n'
    # 内存预算：约 2.5 个共享产物的驻留载荷，保证第三个产物入场时触发收益淘汰。
    memory_limit = int(unit_payload * 2.5)

    distinct_sigs = len({q.signature for q in queries})

    print(f"输入: {total_rows:,} 行 / {n_shards} 分片 / seed={args.seed}")
    print(f"排序签名: {distinct_sigs} 种 -> "
          + ", ".join(sorted({"".join(f"{f}{'↓' if d else '↑'}" for f, d in q.signature)
                              for q in queries})))
    print(f"单个共享分片集临时体积 ≈ {human_bytes(unit_file_bytes)}；"
          f"回收场景内存预算 = {human_bytes(memory_limit)}")
    print(f"临时根目录: {run_dir}")
    print()

    # ---- 工作负载与并列焦点 ----------------------------------------------
    print("查询工作负载（K 按确定性数据中的并列组选定，用于压测并列语义）:")
    print(f"{'qid':<4} {'查询':<34} {'过滤':<32} {'排序键':<22} {'语义':<26} {'K':>4} {'页':>3} {'命中':>6} {'分界并列组':>8}")
    print("-" * 150)
    for q in queries:
        keys = ", ".join(f"{k.field}{' DESC' if k.desc else ' ASC'}" for k in q.keys)
        f = q.focus or {}
        print(
            f"{q.qid:<4} {q.name:<34} {q.filter_desc:<32} {keys:<22} "
            f"{q.mode_label():<26} {q.k:>4} {q.page_size:>3} "
            f"{f.get('ordered_total', 0):>6,} {f.get('tie_group_size', 0):>8}"
        )
    print()

    # ---- 参考结果（朴素独立实现，oracle） --------------------------------
    reference_outputs = {q.qid: [r.rid for r in naive_run_query(q, ref_source)] for q in queries}

    # ---- 三个场景 ---------------------------------------------------------
    print(">>> 场景 1/3：共享（同一调度器，同签名复用排序分片，内存不限）")
    res_shared = run_shared(shards, queries, run_dir)
    print(f"    完成：{len(queries)} 个查询，源行读取 {res_shared.metrics['source_rows_read']:,}，"
          f"临时文件当前 {human_bytes(res_shared.metrics['temp_now_bytes'])}")

    print(">>> 场景 2/3：独立执行（每查询私有排序分片，互不共享，跑完清理）")
    res_indep = run_independent(shards, queries, run_dir)
    print(f"    完成：源行读取 {res_indep.metrics['source_rows_read']:,}，"
          f"临时累计写入 {human_bytes(res_indep.metrics['temp_written_bytes'])}，"
          f"峰值 {human_bytes(res_indep.metrics['temp_peak_bytes'])}")

    print(f">>> 场景 3/3：回收（内存预算 {human_bytes(memory_limit)}；先发首页游标，"
          f"再按收益回收全部共享产物，token 恢复游标推进）")
    res_recycle = run_recycle(shards, queries, run_dir, memory_limit_bytes=memory_limit)
    print(f"    完成：源行读取 {res_recycle.metrics['source_rows_read']:,}，"
          f"淘汰事件 {res_recycle.metrics['memory_evictions']} 次内存淘汰 + "
          f"{res_recycle.metrics['recycles']} 次文件回收，重建 {res_recycle.metrics['rebuilds']} 次")
    print()

    results = {"shared": res_shared, "independent": res_indep, "recycle": res_recycle}

    # ---- 指标表（题目要求的核心输出） ------------------------------------
    print("=" * 100)
    print("读过的行数 与 临时文件大小（同一输入）")
    print("=" * 100)
    print(render_metrics_table([res_shared, res_indep, res_recycle]))
    print()
    for line in metrics_machine_lines([res_shared, res_indep, res_recycle]):
        print(line)
    print()

    print("独立执行各查询私有临时分片:")
    for item in res_indep.phases[0]["per_query"]:
        sig = ",".join(f"{f}{'d' if d else 'a'}" for f, d in item["signature"])
        print(f"  {item['qid']} sig=[{sig:<22}] 源行读 {item['source_rows_read']:>7,} | "
              f"私有临时文件 {human_bytes(item['temp_bytes']):>10} | 扫描行 {item['rows_scanned']:>7,} | "
              f"结果 {item['result_rows']:>4} 行")
    print()

    # ---- 回收事件日志 -----------------------------------------------------
    print("回收场景事件流（低收益优先；benefit 单位=可节省的源行量）:")
    for ev in res_recycle.events:
        print(f"  #{ev['seq']:<2} {ev['kind']:<14} [{ev['artifact']:<28}] "
              f"benefit={ev['benefit_score']:>8,} freed={human_bytes(ev['freed_bytes']):>10}  "
              f"{ev['detail'] or ev['reason']}")
    print("  阶段快照:")
    for ph in res_recycle.phases:
        print(f"    - {ph['phase']:<20} 源行读={ph['source_rows_read']:>7,} "
              f"临时当前={human_bytes(ph['temp_now_bytes']):>10} "
              f"驻留={human_bytes(ph['resident_bytes']):>10} "
              f"事件={ph['events']} 重建={ph['rebuilds']}")
    sample_token = next(iter(res_recycle.cursor_tokens.values()))
    print(f"  游标 token 示例（base64 JSON，回收后凭此恢复推进）: {sample_token[:72]}...")
    print()

    # ---- 并列行核对明细 ---------------------------------------------------
    print("=" * 100)
    print("并列行核对明细（K 分界处的排序键并列组；三种场景逐 id 比对）")
    print("=" * 100)
    all_ok = True
    for q in queries:
        focus = q.focus or {}
        group_ids = list(focus.get("tie_group_ids", []))
        boundary = focus.get("boundary_key")
        key_desc = ", ".join(
            f"{k.field}({'DESC' if k.desc else 'ASC'})" for k in q.keys
        )
        print(f"\n● {q.qid} {q.name}  [{q.mode_label()}]")
        print(f"  排序键: {key_desc} | K={q.k} | 过滤: {q.filter_desc}")
        print(f"  K 分界并列键 = {boundary!r}；并列组 {len(group_ids)} 行:")
        print(f"    {short_ids(group_ids, 16)}")
        out_shared = res_shared.outputs[q.qid]
        admitted = [i for i in out_shared if i in set(group_ids)]
        print(f"  本查询结果中实际落入该并列组的行 ({len(admitted)}): {short_ids(admitted, 16)}")
        same = (
            reference_outputs[q.qid] == res_shared.outputs[q.qid]
            == res_indep.outputs[q.qid] == res_recycle.outputs[q.qid]
        )
        all_ok &= same
        print(f"  核对 reference==shared==independent==recycle: {'✓ 一致' if same else '✗ 不一致'}")

    # ---- 程序化核对 -------------------------------------------------------
    checks = build_checks(queries, reference_outputs, results)

    # 计量不变量
    expected_shared_read = total_rows * distinct_sigs
    expected_indep_read = total_rows * len(queries)
    metric_checks = [
        ("metrics-shared-read-once-per-signature",
         res_shared.metrics["source_rows_read"] == expected_shared_read,
         f"shared 源行读取 {res_shared.metrics['source_rows_read']:,} == "
         f"{total_rows:,}×{distinct_sigs} 签名 = {expected_shared_read:,}"),
        ("metrics-independent-read-per-query",
         res_indep.metrics["source_rows_read"] == expected_indep_read,
         f"independent 源行读取 {res_indep.metrics['source_rows_read']:,} == "
         f"{total_rows:,}×{len(queries)} 查询 = {expected_indep_read:,}"),
        ("metrics-recycle-rebuilds-all",
         res_recycle.metrics["rebuilds"] == distinct_sigs and res_recycle.metrics["recycles"] == distinct_sigs,
         f"recycle 回收 {res_recycle.metrics['recycles']} 个产物、重建 {res_recycle.metrics['rebuilds']} 次"
         f"（期望各 {distinct_sigs}）"),
        ("metrics-recycle-read-includes-rebuild",
         res_recycle.metrics["source_rows_read"] == expected_shared_read + distinct_sigs * total_rows,
         f"recycle 源行读取 {res_recycle.metrics['source_rows_read']:,} == 初次 {expected_shared_read:,}"
         f" + 重建 {distinct_sigs * total_rows:,}"),
        ("temp-shared-one-set-per-signature",
         abs(res_shared.metrics["temp_written_bytes"] - distinct_sigs * unit_file_bytes) <= distinct_sigs * total_rows,
         f"shared 临时累计写入 {human_bytes(res_shared.metrics['temp_written_bytes'])} "
         f"≈ {distinct_sigs} 套 × {human_bytes(unit_file_bytes)}"),
        ("temp-independent-one-set-per-query",
         abs(res_indep.metrics["temp_written_bytes"] - len(queries) * unit_file_bytes) <= len(queries) * total_rows,
         f"independent 临时累计写入 {human_bytes(res_indep.metrics['temp_written_bytes'])} "
         f"≈ {len(queries)} 套 × {human_bytes(unit_file_bytes)}"),
    ]
    checks.extend({"name": n, "ok": ok, "detail": d} for n, ok, d in metric_checks)

    print("\n" + "=" * 100)
    print("核对结论")
    print("=" * 100)
    n_pass = sum(1 for c in checks if c["ok"])
    for c in checks:
        print(f"  [{'PASS' if c['ok'] else 'FAIL'}] {c['name']}: {c['detail']}")
    print(f"\n共 {len(checks)} 项核对，通过 {n_pass} 项。")

    report_payload = {
        "seed": args.seed,
        "rows": total_rows,
        "shards": n_shards,
        "memory_limit_bytes": memory_limit,
        "unit_artifact_file_bytes": unit_file_bytes,
        "temp_root": str(run_dir),
        "queries": [
            {
                "qid": q.qid, "name": q.name, "filter": q.filter_desc,
                "keys": [list(k.canonical()) for k in q.keys],
                "tie_mode": q.tie_mode.value, "k": q.k, "page_size": q.page_size,
                "focus": q.focus,
            }
            for q in queries
        ],
        "reference_outputs": reference_outputs,
        "outputs": {name: r.outputs for name, r in results.items()},
        "metrics": {name: r.metrics for name, r in results.items()},
        "events_recycle": res_recycle.events,
        "phases_recycle": res_recycle.phases,
        "checks": checks,
        "all_passed": all(c["ok"] for c in checks),
    }
    report_path = Path(args.report)
    if not report_path.is_absolute():
        report_path = Path.cwd() / report_path
    write_json_report(str(report_path), report_payload)
    print(f"JSON 报告已写入: {report_path}")
    print(f"临时文件保留在: {run_dir}（可直接 du -sh 查看；独立场景私有目录已清理）")

    if all(c["ok"] for c in checks):
        print("\n[RESULT] ALL CHECKS PASSED —— 共享/独立/回收三场景并列行完全一致，"
              "游标在共享结果回收后仍可推进。")
        return 0
    print("\n[RESULT] CHECKS FAILED")
    return 1


if __name__ == "__main__":
    sys.exit(main())
