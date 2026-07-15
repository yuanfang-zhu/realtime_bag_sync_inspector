from __future__ import annotations

from bisect import bisect_left
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import mean

REFERENCE_TOPIC = "/cam_h/color/image_raw/compressed"
EXCLUDED_TOPICS = {"/tf_static"}
TRIM_FRAMES = 10
SAMPLE_STRIDE = 3


@dataclass
class TopicResult:
    topic: str
    msg_type: str
    message_count: int
    max_delay_ms: float | None
    mean_delay_ms: float | None
    bad_samples: int
    status: str


@dataclass
class BagResult:
    bag_name: str
    bag_path: str
    reference_topic: str
    reference_messages: int
    reference_samples: int
    threshold_ms: float
    qualified: bool
    status: str
    topics: list[TopicResult]
    error: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def select_reference_samples(times_ns: list[int]) -> list[int]:
    ordered = sorted(times_ns)
    if len(ordered) <= TRIM_FRAMES * 2:
        return []
    return ordered[TRIM_FRAMES:-TRIM_FRAMES:SAMPLE_STRIDE]


def nearest_delay_ms(sorted_times_ns: list[int], target_ns: int) -> float:
    idx = bisect_left(sorted_times_ns, target_ns)
    candidates: list[int] = []
    if idx < len(sorted_times_ns):
        candidates.append(sorted_times_ns[idx])
    if idx > 0:
        candidates.append(sorted_times_ns[idx - 1])
    if not candidates:
        return float("inf")
    return min(abs(value - target_ns) for value in candidates) / 1e6


def analyze_bag(
    bag_path: str | Path,
    threshold_ms: float,
    reference_topic: str = REFERENCE_TOPIC,
    selected_topics: list[str] | set[str] | None = None,
) -> BagResult:
    from rosbags.highlevel import AnyReader

    path = Path(bag_path).expanduser().resolve()
    topic_times: dict[str, list[int]] = {}
    topic_types: dict[str, str] = {}
    try:
        with AnyReader([path]) as reader:
            for connection in reader.connections:
                topic_times.setdefault(connection.topic, [])
                topic_types.setdefault(connection.topic, connection.msgtype)
            for connection, timestamp, _ in reader.messages():
                topic_times[connection.topic].append(int(timestamp))

        raw_reference = topic_times.get(reference_topic, [])
        samples = select_reference_samples(raw_reference)
        if not raw_reference:
            return BagResult(
                path.name, str(path), reference_topic, 0, 0, threshold_ms,
                False, "缺少主时间轴 Topic", [], f"Missing: {reference_topic}",
            )
        if not samples:
            return BagResult(
                path.name, str(path), reference_topic, len(raw_reference), 0,
                threshold_ms, False, "主时间轴无可用采样点", [],
                f"首尾各删除 {TRIM_FRAMES} 帧后没有数据",
            )

        selected = None if selected_topics is None else set(selected_topics)
        results: list[TopicResult] = []
        all_ok = True
        for topic in sorted(topic_times):
            times = sorted(topic_times[topic])
            if topic in EXCLUDED_TOPICS:
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), len(times), None, None,
                    0, "已忽略",
                ))
                continue
            if topic == reference_topic:
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), len(times), 0.0, 0.0,
                    0, "主时间轴",
                ))
                continue
            if selected is not None and topic not in selected:
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), len(times), None, None,
                    0, "未选择",
                ))
                continue
            if not times:
                all_ok = False
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), 0, None, None,
                    len(samples), "无消息",
                ))
                continue
            delays = [nearest_delay_ms(times, sample) for sample in samples]
            max_delay = max(delays)
            bad = sum(delay > threshold_ms for delay in delays)
            ok = bad == 0
            all_ok = all_ok and ok
            results.append(TopicResult(
                topic=topic,
                msg_type=topic_types.get(topic, ""),
                message_count=len(times),
                max_delay_ms=round(max_delay, 3),
                mean_delay_ms=round(mean(delays), 3),
                bad_samples=bad,
                status="合格" if ok else "超过阈值",
            ))

        if selected is not None:
            missing_topics = sorted(
                selected - set(topic_times) - EXCLUDED_TOPICS - {reference_topic}
            )
            for topic in missing_topics:
                all_ok = False
                results.append(TopicResult(
                    topic, "", 0, None, None, len(samples), "缺少Topic",
                ))

        status_order = {
            "超过阈值": 0,
            "无消息": 0,
            "缺少Topic": 0,
            "合格": 1,
            "主时间轴": 2,
            "未选择": 3,
            "已忽略": 4,
        }
        results.sort(key=lambda item: (status_order.get(item.status, 9), item.topic))

        return BagResult(
            bag_name=path.name,
            bag_path=str(path),
            reference_topic=reference_topic,
            reference_messages=len(raw_reference),
            reference_samples=len(samples),
            threshold_ms=threshold_ms,
            qualified=all_ok,
            status="合格" if all_ok else "不合格",
            topics=results,
        )
    except Exception as exc:  # noqa: BLE001
        return BagResult(
            path.name, str(path), reference_topic, 0, 0, threshold_ms,
            False, "分析失败", [], str(exc),
        )
