from __future__ import annotations

import json
import hashlib
import multiprocessing
import os
import queue
import shutil
import tempfile
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from analyzer import (
    DEFAULT_THRESHOLD_MS,
    EPISODE_BAD_SAMPLE_LIMIT,
    EXCLUDED_TOPICS,
    REFERENCE_TOPIC,
    REQUIRED_TOPICS,
    TOLERATED_BAD_SAMPLE_STATUS,
    analyze_bag,
    default_check_topics_from_bag,
    merge_required_topics,
)

HOST = "0.0.0.0"
PORT = 8766
BASE_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_DIR = Path("/mnt/data/kuavo/kuavo_5w_sync_bags")
PASSED_OUTPUT_ROOT = Path("/mnt/data/kuavo/kuavo_5w_sync_bags_passed")
DEFAULT_QUALIFIED_DIR = PASSED_OUTPUT_ROOT
REPORT_DIRECTORY = BASE_DIR / "alignment_reports"
ANALYSIS_CACHE_DIR = Path("/mnt/data/kuavo/.realtime_bag_analysis_cache")
ANALYSIS_CACHE_VERSION = "2026-08-07-v1"
ANALYSIS_WORKERS = 2

BAD_TOPIC_STATUSES = {"超过阈值", "无消息", "缺少Topic", "Header不完整", "TF链异常"}
CHECKED_TOPIC_STATUSES = BAD_TOPIC_STATUSES | {"合格", TOLERATED_BAD_SAMPLE_STATUS}


@dataclass(frozen=True)
class LocalBag:
    relative_path: str
    path: Path
    size: int
    mtime: float

    @property
    def signature(self) -> tuple[int, float]:
        return self.size, self.mtime


@dataclass
class Config:
    local_dir: str = str(DEFAULT_INPUT_DIR)
    qualified_dir: str = str(DEFAULT_QUALIFIED_DIR)
    threshold_ms: float = DEFAULT_THRESHOLD_MS
    poll_seconds: float = 3.0
    stable_seconds: float = 10.0
    process_existing: bool = False
    selected_topics: list[str] | None = None
    auto_save_qualified: bool = True


def _analysis_cache_key(
    bag_path: str,
    size: int,
    mtime: float,
    threshold_ms: float,
    selected_topics: list[str],
) -> str:
    fingerprint = hashlib.sha256()
    with Path(bag_path).open("rb") as handle:
        fingerprint.update(handle.read(64 * 1024))
        if size > 64 * 1024:
            handle.seek(max(0, size - 64 * 1024))
            fingerprint.update(handle.read(64 * 1024))
    payload = {
        "version": ANALYSIS_CACHE_VERSION,
        "name": Path(bag_path).name,
        "size": size,
        "mtime_ns": int(mtime * 1_000_000_000),
        "content_sample_sha256": fingerprint.hexdigest(),
        "threshold_ms": threshold_ms,
        "selected_topics": sorted(selected_topics),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _analyze_bag_cached_job(
    bag_path: str,
    size: int,
    mtime: float,
    threshold_ms: float,
    selected_topics: list[str] | None,
) -> dict:
    topics = selected_topics or default_check_topics_from_bag(bag_path)
    if not topics:
        raise RuntimeError("排除指定 Topic 后，没有可检查的目标 Topic。")

    key = _analysis_cache_key(bag_path, size, mtime, threshold_ms, topics)
    cache_file = ANALYSIS_CACHE_DIR / f"{key}.json"
    try:
        cached = json.loads(cache_file.read_text(encoding="utf-8"))
        if cached.get("version") == ANALYSIS_CACHE_VERSION:
            return {
                "analysis": cached["analysis"],
                "selected_topics": topics,
                "cache_hit": True,
            }
    except (FileNotFoundError, OSError, ValueError, KeyError, TypeError):
        pass

    analysis = analyze_bag(
        bag_path,
        threshold_ms,
        selected_topics=topics,
    ).to_dict()
    if analysis.get("status") != "分析失败":
        ANALYSIS_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(
            prefix=f"{key}.", suffix=".tmp", dir=ANALYSIS_CACHE_DIR, text=True
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(
                    {
                        "version": ANALYSIS_CACHE_VERSION,
                        "analysis": analysis,
                    },
                    handle,
                    ensure_ascii=False,
                )
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, cache_file)
        finally:
            if os.path.exists(temp_name):
                os.unlink(temp_name)
    return {
        "analysis": analysis,
        "selected_topics": topics,
        "cache_hit": False,
    }


def _copy_bag_job(source: str, output: str) -> str:
    source_path = Path(source)
    output_path = Path(output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if not output_path.exists():
        shutil.copy2(source_path, output_path)
    return str(output_path)


def validate_local_dir(value: str, label: str) -> Path:
    path = Path(value.strip()).expanduser()
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"{label}必须是不含 .. 的绝对路径")
    return path.resolve(strict=False)


def list_local_bags(
    input_dir: Path,
    *,
    changed_since: float | None = None,
) -> dict[str, LocalBag]:
    root = input_dir.expanduser().resolve()
    if not root.is_dir():
        raise ValueError(f"目录2不存在：{root}")

    bags: dict[str, LocalBag] = {}
    directories = [root]
    while directories:
        directory = directories.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        if directory == root and changed_since is not None:
                            directory_stat = entry.stat(follow_symlinks=False)
                            if directory_stat.st_ctime < changed_since:
                                continue
                        directories.append(Path(entry.path))
                        continue
                    if not entry.name.endswith(".bag") or not entry.is_file(
                        follow_symlinks=False
                    ):
                        continue

                    # DirEntry reuses metadata returned by the directory scan.
                    # This avoids resolve/is_file/stat round trips for every bag,
                    # which are especially expensive on the NFS-backed input.
                    stat = entry.stat(follow_symlinks=False)
                    if changed_since is not None and stat.st_ctime < changed_since:
                        continue
                    path = Path(entry.path)
                    relative = str(path.relative_to(root))
                    bags[relative] = LocalBag(
                        relative_path=relative,
                        path=path,
                        size=stat.st_size,
                        mtime=stat.st_mtime,
                    )
        except FileNotFoundError:
            # A directory can disappear between scans while rsync is updating it.
            continue
    return bags


def read_source_episode_count(input_dir: Path) -> int | None:
    count_file = input_dir.expanduser().resolve() / ".episode_count"
    try:
        value = int(count_file.read_text(encoding="utf-8").strip())
        return value if value >= 0 else None
    except (FileNotFoundError, OSError, ValueError):
        return None


def list_local_subdirs(raw_path: str) -> list[str]:
    path = validate_local_dir(raw_path, "本地目录")
    choices = [str(path)]
    if path.parent != path:
        choices.append(str(path.parent))
    if path.is_dir():
        try:
            choices.extend(str(child) for child in sorted(path.iterdir()) if child.is_dir())
        except PermissionError:
            pass
    return choices


def create_session_output_dir() -> Path:
    root = PASSED_OUTPUT_ROOT.expanduser().resolve(strict=False)
    root.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    candidate = root / stamp
    suffix = 1
    while candidate.exists():
        candidate = root / f"{stamp}_{suffix:02d}"
        suffix += 1
    candidate.mkdir()
    return candidate


def normalize_selected_topics(selected_raw: object) -> list[str] | None:
    if selected_raw is None:
        return None
    if not isinstance(selected_raw, list):
        raise ValueError("selected_topics 必须是列表或 null")
    return merge_required_topics(
        sorted({str(topic).strip() for topic in selected_raw if str(topic).strip()})
    )


def classify_topic_issue(topic: dict) -> str | None:
    status = topic.get("status")
    if status == "缺少Topic":
        return "missing_topic"
    if status == "无消息":
        return "empty_topic"
    if status in {"Header不完整", "TF链异常"}:
        return "unusable_topic"
    if status == "超过阈值":
        return "delay_exceeded"
    return None


def build_topic_result(topic: dict) -> dict:
    issue_type = classify_topic_issue(topic)
    max_delay = topic.get("max_delay_ms")
    return {
        "topic": topic.get("topic", ""),
        "status": "failed" if issue_type else "passed",
        "source_status": topic.get("status"),
        "issue_type": issue_type,
        "max_delay_ms": max_delay,
        "bad_samples": int(topic.get("bad_samples") or 0),
        "missing": topic.get("status") == "缺少Topic",
        "empty": topic.get("status") == "无消息",
        "message": None,
    }


def build_bag_result(record: dict, threshold_ms: float) -> dict:
    checked_topics = [
        topic
        for topic in record.get("topics", [])
        if topic.get("status") in CHECKED_TOPIC_STATUSES
    ]
    topic_results = [build_topic_result(topic) for topic in checked_topics]
    issues: list[dict] = []

    if record.get("error") or record.get("status") in {
        "缺少主时间轴 Topic",
        "主时间轴无有效 header.stamp",
        "主时间轴无可用采样点",
        "分析失败",
    }:
        issues.append(
            {
                "type": "missing_reference"
                if record.get("status") != "分析失败"
                else "analysis_error",
                "topic": REFERENCE_TOPIC,
                "max_delay_ms": None,
                "message": record.get("error") or record.get("status"),
            }
        )

    for topic_result in topic_results:
        if topic_result["status"] == "failed":
            issues.append(
                {
                    "type": topic_result["issue_type"],
                    "topic": topic_result["topic"],
                    "max_delay_ms": topic_result["max_delay_ms"],
                    "message": topic_result["source_status"],
                }
            )

    max_delays = [
        float(topic["max_delay_ms"])
        for topic in topic_results
        if topic["max_delay_ms"] is not None
    ]
    return {
        "bag_name": record.get("bag_name") or Path(record.get("bag_path", "")).name,
        "bag_path": record.get("bag_path", ""),
        "relative_path": record.get("relative_path", ""),
        "status": "passed" if record.get("qualified") else "failed",
        "threshold_ms": threshold_ms,
        "worst_max_delay_ms": round(max(max_delays), 3) if max_delays else None,
        "checked_topic_count": len(topic_results),
        "failed_topic_count": sum(
            1 for topic_result in topic_results if topic_result["status"] == "failed"
        ),
        "bad_samples_total": int(record.get("bad_samples_total") or 0),
        "bad_sample_limit_exclusive": EPISODE_BAD_SAMPLE_LIMIT,
        "missing_reference": bool(
            record.get("status")
            in {
                "缺少主时间轴 Topic",
                "主时间轴无有效 header.stamp",
                "主时间轴无可用采样点",
            }
        ),
        "issues": issues,
        "topic_results": topic_results,
        "saved_to": record.get("saved_to", ""),
        "processed_at": record.get("transferred_at", ""),
    }


def build_report(
    *,
    records: list[dict],
    config: Config,
    started_at: str,
    stopped_at: str,
    target_topics: list[str],
) -> dict:
    bag_results = [
        build_bag_result(record, config.threshold_ms)
        for record in records
    ]
    bag_results.sort(
        key=lambda result: (
            0 if result["status"] == "failed" else 1,
            result["relative_path"] or result["bag_name"],
        )
    )

    total_bags = len(bag_results)
    passed_bags = sum(result["status"] == "passed" for result in bag_results)
    failed_bags = total_bags - passed_bags
    pass_rate = passed_bags / total_bags if total_bags else 0.0

    issue_type_counter: Counter[str] = Counter()
    topic_issue_counts: dict[str, Counter[str]] = defaultdict(Counter)
    topic_failed_bags: dict[str, set[str]] = defaultdict(set)
    total_checked_topics = 0
    failed_topic_occurrences = 0

    for bag_result in bag_results:
        total_checked_topics += bag_result["checked_topic_count"]
        failed_topic_occurrences += bag_result["failed_topic_count"]
        for issue in bag_result["issues"]:
            issue_type = issue["type"]
            topic = issue["topic"]
            issue_type_counter[issue_type] += 1
            topic_issue_counts[topic][issue_type] += 1
            topic_failed_bags[topic].add(bag_result["bag_name"])

    failed_topic_statistics = {
        topic: {
            "bag_count": len(topic_failed_bags[topic]),
            "issue_count": sum(type_counts.values()),
            "issue_types": dict(sorted(type_counts.items())),
        }
        for topic, type_counts in sorted(topic_issue_counts.items())
    }

    return {
        "metadata": {
            "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "started_at": started_at,
            "stopped_at": stopped_at,
            "input_root": config.local_dir,
            "output_base_root": str(PASSED_OUTPUT_ROOT),
            "output_root": config.qualified_dir,
            "reference_topic": REFERENCE_TOPIC,
            "threshold_ms": config.threshold_ms,
            "bad_sample_limit_exclusive": EPISODE_BAD_SAMPLE_LIMIT,
            "target_topics": target_topics,
            "required_topics": list(REQUIRED_TOPICS),
            "excluded_topics": sorted(EXCLUDED_TOPICS),
            "auto_save_qualified": config.auto_save_qualified,
            "process_existing": config.process_existing,
            "poll_seconds": config.poll_seconds,
            "stable_seconds": config.stable_seconds,
            "report_version": "realtime-1.1",
        },
        "summary": {
            "total_bags": total_bags,
            "passed_bags": passed_bags,
            "failed_bags": failed_bags,
            "saved_bags": sum(1 for record in records if record.get("saved_to")),
            "pass_rate": round(pass_rate, 6),
            "pass_rate_percent": round(pass_rate * 100, 2),
            "total_checked_topics": total_checked_topics,
            "failed_topic_occurrences": failed_topic_occurrences,
            "total_time_bad_samples": sum(
                result["bad_samples_total"] for result in bag_results
            ),
        },
        "issue_type_statistics": {
            "missing_reference": issue_type_counter["missing_reference"],
            "analysis_error": issue_type_counter["analysis_error"],
            "missing_topic": issue_type_counter["missing_topic"],
            "empty_topic": issue_type_counter["empty_topic"],
            "unusable_topic": issue_type_counter["unusable_topic"],
            "delay_exceeded": issue_type_counter["delay_exceeded"],
        },
        "failed_topic_statistics": failed_topic_statistics,
        "bags": bag_results,
    }


class MonitorState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.running = False
        self.reanalyzing = False
        self.saving_all = False
        self.message = "准备就绪"
        self.error = ""
        self.logs: list[str] = []
        self.results: list[dict] = []
        self.next_id = 1
        self.config = Config()
        self.waiting_count = 0
        self.seen_count = 0
        self.source_count: int | None = None
        self.cache_hits = 0
        self.cache_misses = 0
        self.started_at = ""
        self.last_report_path = ""

    def log(self, message: str) -> None:
        stamp = time.strftime("%H:%M:%S")
        with self.lock:
            self.logs.append(f"[{stamp}] {message}")
            self.logs = self.logs[-300:]

    def _summary_locked(self) -> dict:
        total = len(self.results)
        passed = sum(1 for result in self.results if result.get("qualified"))
        saved = sum(1 for result in self.results if result.get("saved_to"))
        failed = total - passed
        return {
            "seen": self.seen_count,
            "source_count": self.source_count,
            "sync_pending": (
                max(0, self.source_count - self.seen_count)
                if self.source_count is not None
                else None
            ),
            "waiting": self.waiting_count,
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "analysis_workers": ANALYSIS_WORKERS,
            "processed": total,
            "passed": passed,
            "failed": failed,
            "saved": saved,
            "pass_rate_percent": round(passed / total * 100, 2) if total else 0.0,
            "started_at": self.started_at,
            "last_report_path": self.last_report_path,
            "qualified_dir": self.config.qualified_dir if self.started_at else "",
        }

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "running": self.running,
                "reanalyzing": self.reanalyzing,
                "saving_all": self.saving_all,
                "message": self.message,
                "error": self.error,
                "logs": list(self.logs),
                "results": list(reversed(self.results[-50:])),
                "config": self.config.__dict__.copy(),
                "reference_topic": REFERENCE_TOPIC,
                "required_topics": list(REQUIRED_TOPICS),
                "available_topics": sorted({
                    topic["topic"]
                    for result in self.results
                    for topic in result.get("topics", [])
                    if (
                        topic["topic"] != REFERENCE_TOPIC
                        and topic["topic"] not in EXCLUDED_TOPICS
                    )
                } | {
                    topic
                    for topic in REQUIRED_TOPICS
                    if topic != REFERENCE_TOPIC and topic not in EXCLUDED_TOPICS
                }),
                "summary": self._summary_locked(),
            }

    def start(self, config: Config) -> None:
        with self.lock:
            if self.running:
                raise RuntimeError("监控已经在运行")
            session_output_dir = create_session_output_dir()
            config.qualified_dir = str(session_output_dir)
            self.config = config
            self.stop_event.clear()
            self.running = True
            self.error = ""
            self.message = "正在启动监控"
            self.logs.clear()
            self.results.clear()
            self.next_id = 1
            self.waiting_count = 0
            self.seen_count = 0
            self.source_count = None
            self.cache_hits = 0
            self.cache_misses = 0
            self.started_at = datetime.now().astimezone().isoformat(timespec="seconds")
            self.last_report_path = ""
            self.logs.append(f"[{time.strftime('%H:%M:%S')}] 本次合格 bag 输出目录：{session_output_dir}")
            self.thread = threading.Thread(target=self._worker, daemon=True)
            self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        with self.lock:
            self.message = "正在停止监控，等待当前 bag 处理完成"

    def set_auto_save(self, enabled: bool) -> None:
        with self.lock:
            self.config.auto_save_qualified = enabled
        self.log("合格后自动保存已开启" if enabled else "合格后自动保存已关闭")

    def _worker(self) -> None:
        config = self.config
        candidates: dict[str, tuple[tuple[int, float], float]] = {}
        processed: dict[str, tuple[int, float]] = {}
        queued: dict[str, tuple[int, float]] = {}
        processing_lock = threading.Lock()
        analysis_queue: queue.Queue[LocalBag | None] = queue.Queue()
        retry_queue: queue.SimpleQueue[LocalBag] = queue.SimpleQueue()
        changed_since: float | None = None
        topic_lock = threading.Lock()
        process_context = multiprocessing.get_context("spawn")
        analysis_executor = ProcessPoolExecutor(
            max_workers=ANALYSIS_WORKERS,
            mp_context=process_context,
        )
        sync_executor = ProcessPoolExecutor(
            max_workers=1,
            mp_context=process_context,
        )

        def process_bags() -> None:
            while True:
                bag = analysis_queue.get()
                try:
                    if bag is None or self.stop_event.is_set():
                        return
                    try:
                        self._process_one(
                            config,
                            bag,
                            analysis_executor,
                            sync_executor,
                            topic_lock,
                        )
                        with processing_lock:
                            processed[bag.relative_path] = bag.signature
                    except Exception as exc:  # noqa: BLE001
                        self.log(f"处理失败 {bag.relative_path}: {exc}")
                        retry_queue.put(bag)
                finally:
                    if bag is not None:
                        with processing_lock:
                            if queued.get(bag.relative_path) == bag.signature:
                                queued.pop(bag.relative_path, None)
                    analysis_queue.task_done()

        analysis_threads: list[threading.Thread] = []
        try:
            local_dir = validate_local_dir(config.local_dir, "目录2")
            qualified_dir = validate_local_dir(config.qualified_dir, "目录3")
            local_dir.mkdir(parents=True, exist_ok=True)
            qualified_dir.mkdir(parents=True, exist_ok=True)
            self.log(f"目录3已固定为本次输出目录：{qualified_dir}")

            if not config.process_existing:
                changed_since = time.time()
                initial: dict[str, LocalBag] = {}
                self.log("快速基线已建立：不扫描已有 bag，只处理之后新增或变化的文件")
            else:
                initial = list_local_bags(local_dir)
                self.log(f"发现已有 {len(initial)} 个 bag，将等待稳定后逐个处理")

            with self.lock:
                self.seen_count = len(initial)
                self.source_count = read_source_episode_count(local_dir)
                self.waiting_count = 0
                self.message = "实时监控中"

            for index in range(ANALYSIS_WORKERS):
                analysis_thread = threading.Thread(
                    target=process_bags,
                    name=f"bag-analysis-scheduler-{index + 1}",
                    daemon=True,
                )
                analysis_thread.start()
                analysis_threads.append(analysis_thread)

            while not self.stop_event.is_set():
                now = time.time()
                bags = list_local_bags(local_dir, changed_since=changed_since)
                source_count = read_source_episode_count(local_dir)

                while True:
                    try:
                        retry = retry_queue.get_nowait()
                    except queue.Empty:
                        break
                    candidates[retry.relative_path] = (retry.signature, now)

                with self.lock:
                    self.seen_count = len(bags)
                    if source_count is not None:
                        self.source_count = source_count
                    self.waiting_count = len(candidates)

                for relative, bag in sorted(bags.items()):
                    if self.stop_event.is_set():
                        break
                    with processing_lock:
                        already_processed = processed.get(relative) == bag.signature
                        already_queued = queued.get(relative) == bag.signature
                    if already_processed or already_queued:
                        continue
                    candidate = candidates.get(relative)
                    if not candidate or candidate[0] != bag.signature:
                        candidates[relative] = (bag.signature, now)
                        with self.lock:
                            self.waiting_count = len(candidates)
                        self.log(f"发现新 bag，等待写入稳定：{relative} ({bag.size} bytes)")
                        continue

                    observed_at = candidate[1]
                    if now - observed_at < config.stable_seconds:
                        continue
                    if now - bag.mtime < config.stable_seconds:
                        continue

                    with processing_lock:
                        queued[relative] = bag.signature
                    candidates.pop(relative, None)
                    analysis_queue.put(bag)
                    with self.lock:
                        self.waiting_count = len(candidates)

                self.stop_event.wait(config.poll_seconds)
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.error = str(exc)
            self.log(f"监控异常停止：{exc}")
        finally:
            self.stop_event.set()
            for _ in analysis_threads:
                analysis_queue.put(None)
            for analysis_thread in analysis_threads:
                analysis_thread.join()
            analysis_executor.shutdown(wait=True, cancel_futures=True)
            sync_executor.shutdown(wait=True, cancel_futures=False)
            report_path = self._write_session_report()
            with self.lock:
                self.running = False
                if report_path:
                    self.last_report_path = str(report_path)
                self.message = (
                    f"监控已停止，报告：{report_path}"
                    if report_path and not self.error
                    else "监控异常停止"
                    if self.error
                    else "监控已停止"
                )

    def _process_one(
        self,
        config: Config,
        bag: LocalBag,
        analysis_executor: ProcessPoolExecutor,
        sync_executor: ProcessPoolExecutor,
        topic_lock: threading.Lock,
    ) -> None:
        with self.lock:
            self.message = f"多进程分析中：{bag.relative_path}"
        self.log(f"提交多进程分析：{bag.relative_path}")

        job_result: dict | None = None
        with self.lock:
            selected_topics = config.selected_topics
        if selected_topics is None:
            # Only the first worker discovers and locks the default topic set.
            # Other workers wait here, then reuse exactly the same selection.
            with topic_lock:
                with self.lock:
                    selected_topics = config.selected_topics
                if selected_topics is None:
                    job_result = analysis_executor.submit(
                        _analyze_bag_cached_job,
                        str(bag.path),
                        bag.size,
                        bag.mtime,
                        config.threshold_ms,
                        None,
                    ).result()
                    selected_topics = job_result["selected_topics"]
                    with self.lock:
                        config.selected_topics = selected_topics
                    self.log(
                        f"默认检查 Topic 已锁定为首个 bag 的 "
                        f"{len(selected_topics)} 个 Topic"
                    )

        if job_result is None:
            job_result = analysis_executor.submit(
                _analyze_bag_cached_job,
                str(bag.path),
                bag.size,
                bag.mtime,
                config.threshold_ms,
                selected_topics,
            ).result()

        record = job_result["analysis"]
        cache_hit = bool(job_result["cache_hit"])
        with self.lock:
            record.update({
                "id": self.next_id,
                "relative_path": bag.relative_path,
                "transferred_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "saved_to": "",
            })
            self.next_id += 1
            self.results.append(record)
            if cache_hit:
                self.cache_hits += 1
            else:
                self.cache_misses += 1
            self.message = f"分析完成：{bag.relative_path} -> {record['status']}"
            result_id = record["id"]
        self.log(
            f"分析完成：{bag.relative_path} -> {record['status']}，"
            f"Topic={len(record['topics'])}，采样点={record['reference_samples']}，"
            f"缓存={'命中' if cache_hit else '写入'}"
        )
        self._auto_save_if_qualified(result_id, sync_executor=sync_executor)

    def _qualified_copy_args(self, result_id: int) -> tuple[str, str]:
        with self.lock:
            result = next((item for item in self.results if item["id"] == result_id), None)
            if not result:
                raise ValueError("未找到该分析结果")
            source = Path(result["bag_path"]).resolve()
            relative = Path(result["relative_path"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("非法相对路径")
            output = validate_local_dir(self.config.qualified_dir, "目录3") / relative
        return str(source), str(output)

    def save_qualified(self, result_id: int) -> str:
        source, output = self._qualified_copy_args(result_id)
        saved_to = _copy_bag_job(source, output)
        with self.lock:
            result = next((item for item in self.results if item["id"] == result_id), None)
            if result:
                result["saved_to"] = saved_to
        self.log(f"bag 已保存到本次合格目录：{saved_to}")
        return saved_to

    def _auto_save_if_qualified(
        self,
        result_id: int,
        *,
        sync_executor: ProcessPoolExecutor | None = None,
    ) -> None:
        with self.lock:
            result = next(
                (item for item in self.results if item["id"] == result_id),
                None,
            )
            should_save = bool(
                self.config.auto_save_qualified
                and result
                and result.get("qualified")
                and not result.get("saved_to")
            )
        if not should_save:
            return
        try:
            if sync_executor is None:
                self.log(f"合格 bag 自动保存：id={result_id}")
                self.save_qualified(result_id)
                return

            source, output = self._qualified_copy_args(result_id)
            self.log(f"合格 bag 已提交同步进程：id={result_id}")
            future = sync_executor.submit(_copy_bag_job, source, output)

            def finish_save(completed) -> None:
                try:
                    saved_to = completed.result()
                    with self.lock:
                        current = next(
                            (item for item in self.results if item["id"] == result_id),
                            None,
                        )
                        if current:
                            current["saved_to"] = saved_to
                    self.log(f"bag 已由同步进程保存：{saved_to}")
                except Exception as exc:  # noqa: BLE001
                    self.log(f"自动保存失败 id={result_id}: {exc}")

            future.add_done_callback(finish_save)
        except Exception as exc:  # noqa: BLE001
            self.log(f"自动保存失败 id={result_id}: {exc}")

    def start_save_all_qualified(self) -> int:
        with self.lock:
            if self.saving_all:
                raise RuntimeError("批量保存任务已经在进行")
            result_ids = [
                item["id"]
                for item in self.results
                if item.get("qualified") and not item.get("saved_to")
            ]
            if not result_ids:
                raise ValueError("没有尚未保存的合格 bag")
            self.saving_all = True
            self.error = ""
            self.message = f"准备保存 {len(result_ids)} 个合格 bag"
        threading.Thread(
            target=self._save_all_worker,
            args=(result_ids,),
            daemon=True,
        ).start()
        return len(result_ids)

    def _save_all_worker(self, result_ids: list[int]) -> None:
        saved = 0
        failed = 0
        try:
            total = len(result_ids)
            for index, result_id in enumerate(result_ids, start=1):
                with self.lock:
                    self.message = f"保存合格 bag {index}/{total}"
                try:
                    self.save_qualified(result_id)
                    saved += 1
                except Exception as exc:  # noqa: BLE001
                    failed += 1
                    self.log(f"批量保存失败 id={result_id}: {exc}")
            self.log(f"批量保存完成：成功 {saved}，失败 {failed}")
        finally:
            with self.lock:
                self.saving_all = False
                self.message = (
                    "实时监控中"
                    if self.running
                    else f"批量保存完成：成功 {saved}，失败 {failed}"
                )

    def start_reanalyze(
        self,
        threshold_ms: float,
        selected_topics: list[str] | None,
    ) -> int:
        if threshold_ms <= 0:
            raise ValueError("阈值必须大于0")
        with self.lock:
            if self.reanalyzing:
                raise RuntimeError("已有重新分析任务在进行")
            targets = [(item["id"], item["bag_path"]) for item in self.results]
            if not targets:
                raise ValueError("还没有可重新分析的 bag")
            if selected_topics is None:
                selected_topics = self.config.selected_topics
                if not selected_topics:
                    raise ValueError("请先完成至少一个 bag 的分析以确定 Topic")
            self.config.threshold_ms = threshold_ms
            self.config.selected_topics = selected_topics
            self.reanalyzing = True
            self.error = ""
            self.message = f"准备按 {threshold_ms:g}ms 重新分析 {len(targets)} 个 bag"
        threading.Thread(
            target=self._reanalyze_worker,
            args=(targets, threshold_ms, selected_topics),
            daemon=True,
        ).start()
        return len(targets)

    def _reanalyze_worker(
        self,
        targets: list[tuple[int, str]],
        threshold_ms: float,
        selected_topics: list[str],
    ) -> None:
        process_context = multiprocessing.get_context("spawn")
        analysis_executor = ProcessPoolExecutor(
            max_workers=ANALYSIS_WORKERS,
            mp_context=process_context,
        )
        sync_executor = ProcessPoolExecutor(
            max_workers=1,
            mp_context=process_context,
        )
        try:
            total = len(targets)
            jobs = []
            for result_id, bag_path in targets:
                stat = Path(bag_path).stat()
                jobs.append((
                    result_id,
                    bag_path,
                    analysis_executor.submit(
                        _analyze_bag_cached_job,
                        bag_path,
                        stat.st_size,
                        stat.st_mtime,
                        threshold_ms,
                        selected_topics,
                    ),
                ))

            for index, (result_id, bag_path, future) in enumerate(jobs, start=1):
                with self.lock:
                    self.message = f"多进程重新分析 {index}/{total}: {Path(bag_path).name}"
                self.log(
                    f"按新阈值 {threshold_ms:g}ms 重新分析 "
                    f"[{index}/{total}] {bag_path}"
                )
                job_result = future.result()
                updated = job_result["analysis"]
                with self.lock:
                    old = next(
                        (item for item in self.results if item["id"] == result_id),
                        None,
                    )
                    if old is None:
                        continue
                    preserved = {
                        "id": old["id"],
                        "relative_path": old["relative_path"],
                        "transferred_at": old["transferred_at"],
                        "saved_to": old.get("saved_to", ""),
                    }
                    old.clear()
                    old.update(updated)
                    old.update(preserved)
                    if job_result["cache_hit"]:
                        self.cache_hits += 1
                    else:
                        self.cache_misses += 1
                self._auto_save_if_qualified(
                    result_id,
                    sync_executor=sync_executor,
                )
            self.log(f"重新分析完成：{len(targets)} 个 bag，阈值={threshold_ms:g}ms")
        except Exception as exc:  # noqa: BLE001
            self.log(f"重新分析失败：{exc}")
            with self.lock:
                self.error = str(exc)
        finally:
            analysis_executor.shutdown(wait=True, cancel_futures=True)
            sync_executor.shutdown(wait=True, cancel_futures=False)
            with self.lock:
                self.reanalyzing = False
                self.message = "实时监控中" if self.running else "重新分析完成"

    def _write_session_report(self) -> Path | None:
        with self.lock:
            records = list(self.results)
            config = Config(**self.config.__dict__)
            started_at = self.started_at
            target_topics = merge_required_topics(self.config.selected_topics or [])

        stopped_at = datetime.now().astimezone().isoformat(timespec="seconds")
        REPORT_DIRECTORY.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        report_path = REPORT_DIRECTORY / f"alignment_report_{stamp}.json"
        report = build_report(
            records=records,
            config=config,
            started_at=started_at,
            stopped_at=stopped_at,
            target_topics=target_topics,
        )
        report_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        self.log(f"本次采集报告已生成：{report_path}")
        return report_path


STATE = MonitorState()


class Handler(BaseHTTPRequestHandler):
    server_version = "RealtimeBagInspector/1.0"

    def log_message(self, fmt: str, *args) -> None:
        if not self.path.startswith("/api/status"):
            super().log_message(fmt, *args)

    def send_body(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status: int, payload: dict) -> None:
        self.send_body(status, json.dumps(payload, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(length).decode() if length else "{}")

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            self.send_body(200, (BASE_DIR / "index.html").read_bytes(), "text/html; charset=utf-8")
        elif path in ("/simple", "/simple.html"):
            self.send_body(200, (BASE_DIR / "simple.html").read_bytes(), "text/html; charset=utf-8")
        elif path == "/api/status":
            self.send_json(200, STATE.snapshot())
        elif path == "/api/directories":
            try:
                query = parse_qs(parsed.query)
                raw = (query.get("path") or [""])[0]
                choices = list_local_subdirs(raw)
                self.send_json(200, {"choices": choices, "current": choices[0]})
            except Exception as exc:  # noqa: BLE001
                self.send_json(400, {"error": str(exc)})
        else:
            self.send_json(404, {"error": "not found"})

    def do_HEAD(self) -> None:
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            html_path = BASE_DIR / "index.html"
        elif path in ("/simple", "/simple.html"):
            html_path = BASE_DIR / "simple.html"
        else:
            self.send_response(404)
            self.end_headers()
            return
        size = html_path.stat().st_size
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(size))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            payload = self.read_json()
            if path == "/api/start":
                threshold = float(payload.get("threshold_ms", DEFAULT_THRESHOLD_MS))
                poll = float(payload.get("poll_seconds", 3))
                stable = float(payload.get("stable_seconds", 10))
                if threshold <= 0 or poll < 1 or stable < 1:
                    raise ValueError("阈值必须大于0；扫描和稳定时间必须至少1秒")
                selected_raw = payload.get("selected_topics")
                selected_topics = normalize_selected_topics(selected_raw)
                config = Config(
                    local_dir=str(validate_local_dir(str(payload.get("local_dir", "")), "目录2")),
                    qualified_dir=str(PASSED_OUTPUT_ROOT),
                    threshold_ms=threshold,
                    poll_seconds=poll,
                    stable_seconds=stable,
                    process_existing=bool(payload.get("process_existing", False)),
                    selected_topics=selected_topics,
                    auto_save_qualified=bool(
                        payload.get("auto_save_qualified", True)
                    ),
                )
                STATE.start(config)
                self.send_json(200, {"ok": True})
            elif path == "/api/stop":
                STATE.stop()
                self.send_json(200, {"ok": True})
            elif path == "/api/save":
                output = STATE.save_qualified(int(payload.get("id", 0)))
                self.send_json(200, {"ok": True, "output": output})
            elif path == "/api/save-all":
                total = STATE.start_save_all_qualified()
                self.send_json(200, {"ok": True, "total": total})
            elif path == "/api/auto-save":
                STATE.set_auto_save(bool(payload.get("enabled", False)))
                self.send_json(200, {"ok": True})
            elif path == "/api/reanalyze":
                selected_raw = payload.get("selected_topics")
                selected_topics = normalize_selected_topics(selected_raw)
                total = STATE.start_reanalyze(
                    float(payload.get("threshold_ms", 0)),
                    selected_topics,
                )
                self.send_json(200, {"ok": True, "total": total})
            else:
                self.send_json(404, {"error": "not found"})
        except Exception as exc:  # noqa: BLE001
            self.send_json(400, {"error": str(exc)})


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"实时 Bag 时间对齐检查器：http://127.0.0.1:{PORT}")
    print(f"局域网访问：http://<服务器IP>:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        STATE.stop()
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
