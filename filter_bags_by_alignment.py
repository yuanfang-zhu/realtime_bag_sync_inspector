#!/usr/bin/env python3
"""按 analyzer.py 的时间对齐规则筛选 bag。

默认规则：
  - 主时间轴：/cam_h/color/image_raw/compressed
  - 跳过主时间轴开头 2 秒，删除末尾 10 帧，再每 3 帧取 1 点
  - 对齐用消息 header.stamp；/tf 使用完整左右臂 TF 链的中位数 stamp
  - 忽略的 Topic 与 bag_time_alignment_inspector/check_bash.py 一致
  - 阈值 40ms；所有参与判定 Topic 均存在、可用且 max_delay <= 40ms 才保留
"""

from __future__ import annotations

import argparse
import csv
import json
import shutil
import sys
from pathlib import Path

from analyzer import (
    DEFAULT_THRESHOLD_MS,
    EXCLUDED_TOPICS,
    REFERENCE_TOPIC,
    analyze_bag,
    default_check_topics_from_bag,
)


FAILED_TOPIC_STATUSES = {
    "超过阈值",
    "无消息",
    "缺少Topic",
    "Header不完整",
    "TF链异常",
}
JUDGED_STATUSES = FAILED_TOPIC_STATUSES | {"合格"}


def discover_bags(root: Path) -> list[Path]:
    return sorted(p for p in root.rglob("*.bag") if p.is_file())


def total_bag_bad(result) -> int | None:
    """参与判定 Topic 的坏点总和。分析失败时返回 None。"""
    if result.error or result.status in ("缺少主时间轴 Topic", "主时间轴无可用采样点", "分析失败"):
        return None
    judged = [t for t in result.topics if t.status in JUDGED_STATUSES]
    if not judged:
        return None
    return sum(t.bad_samples for t in judged)


def is_keepable(result, _max_bad: int = 0) -> bool:
    return bool(result.qualified)


def relative_dest(bag: Path, input_root: Path) -> Path:
    try:
        return bag.relative_to(input_root)
    except ValueError:
        return Path(bag.name)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="按 bag_time_alignment_inspector 的 40ms 严格规则筛选 bag",
    )
    parser.add_argument(
        "--input", "-i",
        type=Path,
        required=True,
        help="输入目录（递归扫描 *.bag）",
    )
    parser.add_argument(
        "--output", "-o",
        type=Path,
        default=None,
        help="输出目录；保留的 bag 按相对路径复制到此处。省略则只报告不复制",
    )
    parser.add_argument(
        "--threshold-ms",
        type=float,
        default=DEFAULT_THRESHOLD_MS,
        help=f"时间差阈值（毫秒），默认 {DEFAULT_THRESHOLD_MS:g}",
    )
    parser.add_argument(
        "--max-bad",
        type=int,
        default=0,
        help="兼容旧参数；当前严格筛选不允许坏点，保留条件以 qualified 为准",
    )
    parser.add_argument(
        "--topics",
        nargs="*",
        default=None,
        help="仅检查这些 Topic；默认使用第一个 bag 的 Topic 列表并应用固定排除项",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="可选：写出 JSON 报告路径",
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=None,
        help="可选：写出 CSV 汇总路径",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只分析不复制",
    )
    parser.add_argument(
        "--symlink",
        action="store_true",
        help="复制改为创建相对符号链接（省空间）",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.threshold_ms <= 0:
        print("阈值必须大于 0", file=sys.stderr)
        return 2
    if args.max_bad < 0:
        print("max-bad 不能为负", file=sys.stderr)
        return 2
    if args.max_bad != 0:
        print(
            "提示：为与 bag_time_alignment_inspector 一致，--max-bad 不再放宽筛选；"
            "只有 qualified=True 的 bag 才会保留。",
            file=sys.stderr,
        )

    input_root = args.input.expanduser().resolve()
    if not input_root.is_dir():
        print(f"输入目录不存在：{input_root}", file=sys.stderr)
        return 2

    bags = discover_bags(input_root)
    if not bags:
        print(f"未找到 bag：{input_root}")
        return 1

    selected_topics = (
        default_check_topics_from_bag(bags[0]) if args.topics is None
        else sorted({t.strip() for t in args.topics if t.strip()})
    )
    if selected_topics == []:
        print("排除指定 Topic 后，没有可检查的目标 Topic。", file=sys.stderr)
        return 2

    print(
        f"输入={input_root}\n"
        f"bag数={len(bags)}  阈值={args.threshold_ms:g}ms  "
        f"严格筛选=所有检查 Topic 均合格  主轴={REFERENCE_TOPIC}\n"
        f"忽略={sorted(EXCLUDED_TOPICS)}  "
        f"检查Topic={selected_topics}"
    )

    rows: list[dict] = []
    kept: list[Path] = []
    for index, bag in enumerate(bags, start=1):
        result = analyze_bag(
            bag,
            args.threshold_ms,
            selected_topics=selected_topics,
        )
        bad = total_bag_bad(result)
        keep = is_keepable(result, args.max_bad)
        contrib = []
        if bad is not None and bad > 0:
            contrib = [
                f"{t.topic}({t.bad_samples})"
                for t in result.topics
                if t.status in FAILED_TOPIC_STATUSES and t.bad_samples > 0
            ]
        mark = "KEEP" if keep else "DROP"
        print(
            f"[{index}/{len(bags)}] {mark}  {bag.relative_to(input_root)}  "
            f"status={result.status}  total_bad={bad if bad is not None else '-'}  "
            f"samples={result.reference_samples}"
            + (f"  bad_topics={','.join(contrib)}" if contrib else "")
            + (f"  err={result.error}" if result.error else "")
        )
        rows.append({
            "bag": str(bag),
            "relative": str(bag.relative_to(input_root)),
            "keep": keep,
            "status": result.status,
            "total_bad": bad,
            "reference_messages": result.reference_messages,
            "reference_samples": result.reference_samples,
            "threshold_ms": result.threshold_ms,
            "error": result.error,
            "topics": [t.__dict__ for t in result.topics],
        })
        if keep:
            kept.append(bag)

    print(f"\n结果：保留 {len(kept)} / {len(bags)}")

    if args.output and not args.dry_run:
        output_root = args.output.expanduser().resolve()
        output_root.mkdir(parents=True, exist_ok=True)
        for bag in kept:
            dest = output_root / relative_dest(bag, input_root)
            dest.parent.mkdir(parents=True, exist_ok=True)
            if dest.exists():
                print(f"已存在，跳过：{dest}")
                continue
            if args.symlink:
                dest.symlink_to(bag)
                print(f"链接：{dest} -> {bag}")
            else:
                shutil.copy2(bag, dest)
                print(f"复制：{dest}")
        print(f"已写入输出目录：{output_root}")
    elif args.output and args.dry_run:
        print(f"dry-run：将复制到 {args.output.expanduser().resolve()}")

    if args.report:
        report_path = args.report.expanduser().resolve()
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(
                {
                    "input": str(input_root),
                    "threshold_ms": args.threshold_ms,
                    "strict_keep": True,
                    "max_bad": 0,
                    "selected_topics": selected_topics,
                    "total": len(bags),
                    "kept": len(kept),
                    "results": rows,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        print(f"JSON 报告：{report_path}")

    if args.csv:
        csv_path = args.csv.expanduser().resolve()
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        with csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "relative", "keep", "status", "total_bad",
                    "reference_messages", "reference_samples", "threshold_ms", "error",
                ],
            )
            writer.writeheader()
            for row in rows:
                writer.writerow({k: row[k] for k in writer.fieldnames})
        print(f"CSV 汇总：{csv_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
