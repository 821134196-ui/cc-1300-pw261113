"""报告格式化工具：字节单位、指标表、并列行核对表。"""

from __future__ import annotations

import json
from typing import Any, Iterable


def human_bytes(n: int | float | None) -> str:
    if n is None:
        return "-"
    n = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if abs(n) < 1024 or unit == "GiB":
            if unit == "B":
                return f"{int(n)} B"
            return f"{n:.2f} {unit}"
        n /= 1024
    return f"{n:.2f} TiB"


def short_ids(ids: Iterable[Any], limit: int = 12) -> str:
    ids = list(ids)
    if len(ids) <= limit:
        return ", ".join(str(i) for i in ids)
    head = ", ".join(str(i) for i in ids[:limit])
    return f"{head} …(+{len(ids) - limit} more)"


def render_metrics_table(results: list[Any]) -> str:
    header = (
        f"{'场景':<12} {'源行读取':>10} {'扫描行':>10} {'临时当前':>12} "
        f"{'临时累计写':>12} {'临时峰值':>12} {'淘汰':>4} {'回收':>4} {'重建':>4}"
    )
    lines = [header, "-" * len(header)]
    for r in results:
        m = r.metrics
        lines.append(
            f"{r.name:<12} {m['source_rows_read']:>10,} {m.get('rows_scanned', 0):>10,} "
            f"{human_bytes(m.get('temp_now_bytes')):>12} "
            f"{human_bytes(m.get('temp_written_bytes')):>12} "
            f"{human_bytes(m.get('temp_peak_bytes')):>12} "
            f"{m.get('memory_evictions', m.get('evictions', 0)):>4} "
            f"{m.get('recycles', 0):>4} {m.get('rebuilds', 0):>4}"
        )
    return "\n".join(lines)


def metrics_machine_lines(results: list[Any]) -> list[str]:
    lines = []
    for r in results:
        m = r.metrics
        lines.append(
            "[METRICS] "
            f"scenario={r.name} "
            f"source_rows_read={m['source_rows_read']} "
            f"rows_scanned={m.get('rows_scanned', 0)} "
            f"temp_bytes_now={m.get('temp_now_bytes', 0)} "
            f"temp_bytes_written={m.get('temp_written_bytes', 0)} "
            f"temp_bytes_peak={m.get('temp_peak_bytes', 0)} "
            f"evictions={m.get('evictions', 0)} "
            f"memory_evictions={m.get('memory_evictions', 0)} "
            f"recycles={m.get('recycles', 0)} "
            f"rebuilds={m.get('rebuilds', 0)}"
        )
    return lines


def write_json_report(path: str, payload: dict[str, Any]) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2, default=str)
