from __future__ import annotations

from bisect import bisect_left
from dataclasses import asdict, dataclass, field
from pathlib import Path
from statistics import mean, median

REFERENCE_TOPIC = "/cam_h/color/image_raw/compressed"
DEFAULT_THRESHOLD_MS = 40.0
EPISODE_BAD_SAMPLE_LIMIT = 5
TOLERATED_BAD_SAMPLE_STATUS = "少量坏点（容忍）"
EXCLUDED_TOPICS = {
    "/joint_cmd",
    "/tf_static",
    "/humanoid_wheel/eePoses",
    "/manus/left/finger_curl",
    "/manus/right/finger_curl",
    "/cam_h/depth/camera_info",
    "/cam_h/depth/image_raw/compressedDepth",
    "/cam_h/depth/metadata",
    "/sensors_data_raw",
}
REQUIRED_TOPICS = (
    "/cam_h/color/camera_info",
    "/cam_h/color/metadata",
    "/cam_l/color/camera_info",
    "/cam_l/color/image_raw/compressed",
    "/cam_r/color/camera_info",
    "/cam_r/color/image_raw/compressed",
    "/dexhand/command",
    "/dexhand/state",
    "/dexhand/touch_state",
    "/kuavo_arm_traj",
    "/tf",
)
REFERENCE_HEAD_TRIM_SECONDS = 2.0
REFERENCE_TAIL_TRIM_FRAMES = 10
SAMPLE_STRIDE = 3
TF_CHAIN_MAX_SPREAD_MS = 5.0
TF_ARM_CHAINS: dict[str, tuple[tuple[str, str], ...]] = {
    "左臂": (
        ("waist_link", "waist_yaw_link"),
        ("waist_yaw_link", "zarm_l1_link"),
        ("zarm_l1_link", "zarm_l2_link"),
        ("zarm_l2_link", "zarm_l3_link"),
        ("zarm_l3_link", "zarm_l4_link"),
        ("zarm_l4_link", "zarm_l5_link"),
        ("zarm_l5_link", "zarm_l6_link"),
        ("zarm_l6_link", "zarm_l7_link"),
    ),
    "右臂": (
        ("waist_link", "waist_yaw_link"),
        ("waist_yaw_link", "zarm_r1_link"),
        ("zarm_r1_link", "zarm_r2_link"),
        ("zarm_r2_link", "zarm_r3_link"),
        ("zarm_r3_link", "zarm_r4_link"),
        ("zarm_r4_link", "zarm_r5_link"),
        ("zarm_r5_link", "zarm_r6_link"),
        ("zarm_r6_link", "zarm_r7_link"),
    ),
}


def required_check_topics(reference_topic: str = REFERENCE_TOPIC) -> list[str]:
    return [
        topic
        for topic in REQUIRED_TOPICS
        if topic != reference_topic and topic not in EXCLUDED_TOPICS
    ]


def merge_required_topics(
    topics: list[str] | set[str] | tuple[str, ...],
    reference_topic: str = REFERENCE_TOPIC,
) -> list[str]:
    merged: list[str] = []
    seen: set[str] = set()
    for topic in list(topics) + required_check_topics(reference_topic):
        if (
            topic
            and topic not in seen
            and topic != reference_topic
            and topic not in EXCLUDED_TOPICS
        ):
            seen.add(topic)
            merged.append(topic)
    return merged


def default_check_topics_from_bag(
    bag_path: str | Path,
    reference_topic: str = REFERENCE_TOPIC,
) -> list[str]:
    """Use the first bag's ordered topic set plus fixed required topics."""
    from rosbags.highlevel import AnyReader

    path = Path(bag_path).expanduser().resolve()
    targets: list[str] = []
    seen: set[str] = set()

    with AnyReader([path]) as reader:
        for connection in reader.connections:
            topic = connection.topic
            if (
                topic not in seen
                and topic != reference_topic
                and topic not in EXCLUDED_TOPICS
            ):
                seen.add(topic)
                targets.append(topic)

    return merge_required_topics(targets, reference_topic)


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
    bad_samples_total: int = 0

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class TfChainDiagnostics:
    accepted_count: int = 0
    strict_equal_count: int = 0
    max_spread_ms: float | None = None
    incomplete_count: int = 0
    over_spread_count: int = 0
    chain_names: list[str] = field(default_factory=list)


def select_reference_samples(times_ns: list[int]) -> list[int]:
    """删除开头2秒和末尾10帧，再按每3帧取1帧降至约10Hz。"""
    ordered = sorted(times_ns)
    if not ordered:
        return []
    cutoff_ns = ordered[0] + int(REFERENCE_HEAD_TRIM_SECONDS * 1_000_000_000)
    head_trimmed = [timestamp for timestamp in ordered if timestamp >= cutoff_ns]
    if len(head_trimmed) <= REFERENCE_TAIL_TRIM_FRAMES:
        return []
    return head_trimmed[:-REFERENCE_TAIL_TRIM_FRAMES:SAMPLE_STRIDE]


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


def header_stamp_ns(message: object) -> int | None:
    header = getattr(message, "header", None)
    stamp = getattr(header, "stamp", None) if header is not None else None
    if stamp is None:
        return None
    sec = getattr(stamp, "sec", getattr(stamp, "secs", None))
    nanosec = getattr(stamp, "nanosec", getattr(stamp, "nsecs", None))
    if sec is None or nanosec is None:
        return None
    value = int(sec) * 1_000_000_000 + int(nanosec)
    return value if value > 0 else None


def _normalize_frame_id(frame_id: object) -> str:
    return str(frame_id or "").strip().strip("/")


def _tf_arm_chain_timestamps_ns(
    message: object,
) -> tuple[list[int], TfChainDiagnostics]:
    diagnostics = TfChainDiagnostics()
    transforms = getattr(message, "transforms", None)
    if transforms is None:
        diagnostics.incomplete_count = 1
        return [], diagnostics

    edge_stamps: dict[tuple[str, str], int | None] = {}
    for transform in transforms:
        parent = _normalize_frame_id(
            getattr(getattr(transform, "header", None), "frame_id", "")
        )
        child = _normalize_frame_id(getattr(transform, "child_frame_id", ""))
        if parent and child:
            edge_stamps[(parent, child)] = header_stamp_ns(transform)

    timestamps: list[int] = []
    for chain_name, chain_edges in TF_ARM_CHAINS.items():
        present = [edge for edge in chain_edges if edge in edge_stamps]
        if not any(edge in edge_stamps for edge in chain_edges[1:]):
            continue
        if chain_name not in diagnostics.chain_names:
            diagnostics.chain_names.append(chain_name)
        if len(present) != len(chain_edges):
            diagnostics.incomplete_count += 1
            continue
        stamps = [edge_stamps[edge] for edge in chain_edges]
        if any(stamp is None for stamp in stamps):
            diagnostics.incomplete_count += 1
            continue
        valid_stamps = [int(stamp) for stamp in stamps if stamp is not None]
        spread_ms = (max(valid_stamps) - min(valid_stamps)) / 1e6
        if diagnostics.max_spread_ms is None or spread_ms > diagnostics.max_spread_ms:
            diagnostics.max_spread_ms = spread_ms
        if spread_ms >= TF_CHAIN_MAX_SPREAD_MS:
            diagnostics.over_spread_count += 1
            continue
        diagnostics.accepted_count += 1
        if len(set(valid_stamps)) == 1:
            diagnostics.strict_equal_count += 1
        timestamps.append(int(median(valid_stamps)))
    return timestamps, diagnostics


def _message_header_timestamps_detailed(
    message: object,
    topic: str,
) -> tuple[list[int], int, int, TfChainDiagnostics | None]:
    if topic == "/tf":
        timestamps, diagnostics = _tf_arm_chain_timestamps_ns(message)
        expected = (
            diagnostics.accepted_count
            + diagnostics.incomplete_count
            + diagnostics.over_spread_count
        )
        failures = diagnostics.incomplete_count + diagnostics.over_spread_count
        return timestamps, expected, failures, diagnostics

    if topic == "/tf_static":
        transforms = getattr(message, "transforms", None)
        if transforms is None:
            return [], 1, 1, None
        sources = list(transforms)
    else:
        sources = [message]
    timestamps: list[int] = []
    failures = 0
    for source in sources:
        try:
            stamp = header_stamp_ns(source)
        except Exception:  # noqa: BLE001
            failures += 1
            continue
        if stamp is not None:
            timestamps.append(stamp)
    return timestamps, len(sources), failures, None


def _merge_tf_diagnostics(total: TfChainDiagnostics, current: TfChainDiagnostics) -> None:
    total.accepted_count += current.accepted_count
    total.strict_equal_count += current.strict_equal_count
    total.incomplete_count += current.incomplete_count
    total.over_spread_count += current.over_spread_count
    if current.max_spread_ms is not None and (
        total.max_spread_ms is None or current.max_spread_ms > total.max_spread_ms
    ):
        total.max_spread_ms = current.max_spread_ms
    for name in current.chain_names:
        if name not in total.chain_names:
            total.chain_names.append(name)


def analyze_bag(
    bag_path: str | Path,
    threshold_ms: float,
    reference_topic: str = REFERENCE_TOPIC,
    selected_topics: list[str] | set[str] | None = None,
) -> BagResult:
    """使用 header.stamp，并与批量检查项目采用相同的裁剪与TF链规则。"""
    from rosbags.highlevel import AnyReader

    path = Path(bag_path).expanduser().resolve()
    selected = None if selected_topics is None else set(selected_topics)
    required_topics = set(required_check_topics(reference_topic))
    if selected is not None:
        selected.update(required_topics)
    topic_times: dict[str, list[int]] = {}
    topic_counts: dict[str, int] = {}
    expected_entries: dict[str, int] = {}
    topic_types: dict[str, str] = {}
    failures: dict[str, int] = {}
    tf_diagnostics: dict[str, TfChainDiagnostics] = {}

    try:
        with AnyReader([path]) as reader:
            for connection in reader.connections:
                topic_times.setdefault(connection.topic, [])
                topic_counts.setdefault(connection.topic, 0)
                expected_entries.setdefault(connection.topic, 0)
                topic_types.setdefault(connection.topic, connection.msgtype)
                if connection.topic == "/tf":
                    tf_diagnostics.setdefault(connection.topic, TfChainDiagnostics())

            for connection, _, rawdata in reader.messages():
                topic = connection.topic
                topic_counts[topic] = topic_counts.get(topic, 0) + 1
                needs_stamp = (
                    topic == reference_topic
                    or (
                        topic not in EXCLUDED_TOPICS
                        and (selected is None or topic in selected)
                    )
                )
                if not needs_stamp:
                    continue
                try:
                    message = reader.deserialize(rawdata, connection.msgtype)
                    stamps, expected, failed, diagnostics = (
                        _message_header_timestamps_detailed(message, topic)
                    )
                    topic_times[topic].extend(stamps)
                    expected_entries[topic] += expected
                    failures[topic] = failures.get(topic, 0) + failed
                    if diagnostics is not None:
                        _merge_tf_diagnostics(tf_diagnostics[topic], diagnostics)
                except Exception:  # noqa: BLE001
                    expected_entries[topic] += 1
                    failures[topic] = failures.get(topic, 0) + 1

        if "/tf" in topic_times:
            topic_times["/tf"] = sorted(set(topic_times["/tf"]))

        issues: dict[str, str] = {}
        for topic, total in topic_counts.items():
            if total == 0 or (selected is not None and topic not in selected and topic != reference_topic):
                continue
            if topic in EXCLUDED_TOPICS:
                continue
            valid = len(topic_times.get(topic, []))
            failed = failures.get(topic, 0)
            expected = expected_entries.get(topic, 0)
            if topic == "/tf":
                diagnostics = tf_diagnostics.get(topic, TfChainDiagnostics())
                if diagnostics.accepted_count == 0:
                    issues[topic] = "no complete valid waist-to-arm TF chain found"
                elif diagnostics.incomplete_count or diagnostics.over_spread_count:
                    issues[topic] = (
                        "TF arm-chain validation failed: "
                        f"incomplete={diagnostics.incomplete_count}, "
                        f"spread>={TF_CHAIN_MAX_SPREAD_MS:g}ms="
                        f"{diagnostics.over_spread_count}"
                    )
            elif expected == 0:
                issues[topic] = "topic has no timestamp-bearing entries"
            elif valid == 0:
                issues[topic] = (
                    "header.stamp extraction/deserialization failed"
                    if failed else "topic has no valid top-level header.stamp"
                )
            elif valid != expected or failed:
                issues[topic] = (
                    f"header.stamp incomplete: valid={valid}, messages={expected}, "
                    f"failures={failed}"
                )

        reference_total = topic_counts.get(reference_topic, 0)
        if reference_total == 0:
            return BagResult(
                path.name, str(path), reference_topic, 0, 0, threshold_ms,
                False, "缺少主时间轴 Topic", [], f"Missing: {reference_topic}",
            )
        if reference_topic in issues or not topic_times.get(reference_topic):
            return BagResult(
                path.name, str(path), reference_topic, reference_total, 0,
                threshold_ms, False, "主时间轴无有效 header.stamp", [],
                issues.get(reference_topic, "没有有效的顶层 header.stamp"),
            )

        samples = select_reference_samples(topic_times[reference_topic])
        if not samples:
            return BagResult(
                path.name, str(path), reference_topic, reference_total, 0,
                threshold_ms, False, "主时间轴无可用采样点", [],
                f"删除开头 {REFERENCE_HEAD_TRIM_SECONDS:g}s 和末尾 "
                f"{REFERENCE_TAIL_TRIM_FRAMES} 帧后没有数据",
            )

        results: list[TopicResult] = []
        delay_bad_results: list[TopicResult] = []
        total_bad_samples = 0
        all_ok = True
        for topic in sorted(topic_counts):
            total = topic_counts[topic]
            times = sorted(topic_times.get(topic, []))
            if topic in EXCLUDED_TOPICS:
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), total, None, None, 0, "已忽略"
                ))
                continue
            if topic == reference_topic:
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), total, 0.0, 0.0, 0, "主时间轴"
                ))
                continue
            if selected is not None and topic not in selected:
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), total, None, None, 0, "未选择"
                ))
                continue
            if total == 0:
                all_ok = False
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), 0,
                    None, None, len(samples), "无消息"
                ))
                continue
            if topic in issues or not times:
                all_ok = False
                status = "TF链异常" if topic == "/tf" else "Header不完整"
                results.append(TopicResult(
                    topic, topic_types.get(topic, ""), total,
                    None, None, len(samples), status
                ))
                continue

            delays = [nearest_delay_ms(times, sample) for sample in samples]
            max_delay = max(delays)
            bad = sum(delay > threshold_ms for delay in delays)
            ok = bad == 0
            total_bad_samples += bad
            topic_result = TopicResult(
                topic=topic,
                msg_type=topic_types.get(topic, ""),
                message_count=total,
                max_delay_ms=round(max_delay, 3),
                mean_delay_ms=round(mean(delays), 3),
                bad_samples=bad,
                status="合格" if ok else "超过阈值",
            )
            results.append(topic_result)
            if bad:
                delay_bad_results.append(topic_result)

        missing_candidates = required_topics if selected is None else selected
        if missing_candidates:
            for topic in sorted(
                missing_candidates - set(topic_counts) - EXCLUDED_TOPICS - {reference_topic}
            ):
                all_ok = False
                results.append(TopicResult(
                    topic, "", 0, None, None, len(samples), "缺少Topic"
                ))

        delay_ok = total_bad_samples < EPISODE_BAD_SAMPLE_LIMIT
        if delay_ok:
            for topic_result in delay_bad_results:
                topic_result.status = TOLERATED_BAD_SAMPLE_STATUS
        else:
            all_ok = False

        bad_statuses = {
            "超过阈值", "无消息", "缺少Topic", "Header不完整", "TF链异常"
        }
        results.sort(key=lambda item: (
            0 if item.status in bad_statuses
            else 1 if item.status == "合格"
            else 2 if item.status == "主时间轴"
            else 3 if item.status == "未选择"
            else 4,
            item.topic,
        ))
        return BagResult(
            bag_name=path.name,
            bag_path=str(path),
            reference_topic=reference_topic,
            reference_messages=reference_total,
            reference_samples=len(samples),
            threshold_ms=threshold_ms,
            qualified=all_ok,
            status="合格" if all_ok else "不合格",
            topics=results,
            bad_samples_total=total_bad_samples,
        )
    except Exception as exc:  # noqa: BLE001
        return BagResult(
            path.name, str(path), reference_topic, 0, 0, threshold_ms,
            False, "分析失败", [], str(exc),
        )
