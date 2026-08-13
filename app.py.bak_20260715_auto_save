from __future__ import annotations

import json
import shutil
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from analyzer import REFERENCE_TOPIC, analyze_bag
from syncer import (
    DEFAULT_LOCAL_DIR, DEFAULT_QUALIFIED_DIR, DEFAULT_REMOTE_DIR, REMOTE_HOST,
    REMOTE_USER, AuthContext, RemoteBag, list_remote_bags, list_remote_subdirs, transfer_bag,
    validate_local_dir, validate_remote_dir,
)

HOST = "0.0.0.0"
PORT = 8766
BASE_DIR = Path(__file__).resolve().parent


@dataclass
class Config:
    remote_dir: str = DEFAULT_REMOTE_DIR
    local_dir: str = DEFAULT_LOCAL_DIR
    qualified_dir: str = DEFAULT_QUALIFIED_DIR
    threshold_ms: float = 40.0
    poll_seconds: float = 3.0
    stable_seconds: float = 10.0
    process_existing: bool = False
    selected_topics: list[str] | None = None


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
        self.auth = AuthContext()

    def log(self, message: str) -> None:
        stamp = time.strftime("%H:%M:%S")
        with self.lock:
            self.logs.append(f"[{stamp}] {message}")
            self.logs = self.logs[-300:]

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
                "remote": f"{REMOTE_USER}@{REMOTE_HOST}",
                "reference_topic": REFERENCE_TOPIC,
                "available_topics": sorted({
                    topic["topic"]
                    for result in self.results
                    for topic in result.get("topics", [])
                    if topic["topic"] not in (REFERENCE_TOPIC, "/tf_static")
                }),
            }

    def start(self, config: Config) -> None:
        with self.lock:
            if self.running:
                raise RuntimeError("监控已经在运行")
            self.config = config
            self.stop_event.clear()
            self.running = True
            self.error = ""
            self.message = "正在启动监控"
            self.logs.clear()
            self.thread = threading.Thread(target=self._worker, daemon=True)
            self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        with self.lock:
            self.message = "正在停止监控"

    def _worker(self) -> None:
        config = self.config
        candidates: dict[str, tuple[tuple[int, float], float]] = {}
        processed: dict[str, tuple[int, float]] = {}
        try:
            remote_dir = validate_remote_dir(config.remote_dir)
            local_dir = validate_local_dir(config.local_dir, "目录2")
            validate_local_dir(config.qualified_dir, "目录3")
            local_dir.mkdir(parents=True, exist_ok=True)
            initial = list_remote_bags(self.auth, remote_dir)
            if not config.process_existing:
                processed = {name: bag.signature for name, bag in initial.items()}
                self.log(f"建立基线：忽略已有 {len(initial)} 个 bag，只处理之后新增或变化的文件")
            else:
                self.log(f"发现已有 {len(initial)} 个 bag，将等待稳定后逐个处理")
            with self.lock:
                self.message = "实时监控中"

            while not self.stop_event.is_set():
                now = time.time()
                bags = list_remote_bags(self.auth, remote_dir)
                for relative, bag in sorted(bags.items()):
                    if self.stop_event.is_set():
                        break
                    if processed.get(relative) == bag.signature:
                        continue
                    candidate = candidates.get(relative)
                    if not candidate or candidate[0] != bag.signature:
                        candidates[relative] = (bag.signature, now)
                        self.log(f"发现新 bag，等待写入稳定：{relative} ({bag.size} bytes)")
                        continue
                    observed_at = candidate[1]
                    if now - observed_at < config.stable_seconds:
                        continue
                    if now - bag.mtime < config.stable_seconds:
                        continue
                    try:
                        self._process_one(config, bag, local_dir)
                        processed[relative] = bag.signature
                        candidates.pop(relative, None)
                    except Exception as exc:  # noqa: BLE001
                        self.log(f"处理失败 {relative}: {exc}")
                        candidates[relative] = (bag.signature, now)
                self.stop_event.wait(config.poll_seconds)
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.error = str(exc)
            self.log(f"监控异常停止：{exc}")
        finally:
            with self.lock:
                self.running = False
                self.message = "监控已停止" if not self.error else "监控异常停止"

    def _process_one(self, config: Config, bag: RemoteBag, local_dir: Path) -> None:
        with self.lock:
            self.message = f"正在传输：{bag.relative_path}"
        self.log(f"开始传输：{bag.relative_path}")
        local_path = transfer_bag(
            self.auth, config.remote_dir, bag, local_dir,
            on_line=lambda line: self.log("rsync: " + line) if line.strip() else None,
        )
        actual_size = local_path.stat().st_size
        if actual_size != bag.size:
            raise RuntimeError(f"传输大小不一致：远端 {bag.size}，本地 {actual_size}")
        self.log(f"传输完成，开始分析：{local_path}")
        with self.lock:
            self.message = f"正在分析：{bag.relative_path}"
        analysis = analyze_bag(
            local_path,
            config.threshold_ms,
            selected_topics=config.selected_topics,
        )
        record = analysis.to_dict()
        with self.lock:
            record.update({
                "id": self.next_id,
                "relative_path": bag.relative_path,
                "transferred_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "saved_to": "",
            })
            self.next_id += 1
            self.results.append(record)
            self.results = self.results[-200:]
            self.message = f"分析完成：{bag.relative_path} → {analysis.status}"
        self.log(
            f"分析完成：{bag.relative_path} → {analysis.status}，"
            f"Topic={len(analysis.topics)}，采样点={analysis.reference_samples}"
        )

    def save_qualified(self, result_id: int) -> str:
        with self.lock:
            result = next((item for item in self.results if item["id"] == result_id), None)
            if not result:
                raise ValueError("未找到该分析结果")
            source = Path(result["bag_path"]).resolve()
            relative = Path(result["relative_path"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("非法相对路径")
            output = validate_local_dir(self.config.qualified_dir, "目录3") / relative
        output.parent.mkdir(parents=True, exist_ok=True)
        if not output.exists():
            shutil.copy2(source, output)
        with self.lock:
            result["saved_to"] = str(output)
        self.log(f"bag 已保存到目录3：{output}")
        return str(output)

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
                    "实时监控中" if self.running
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
            self.config.threshold_ms = threshold_ms
            self.config.selected_topics = selected_topics
            self.reanalyzing = True
            self.error = ""
            self.message = f"准备按 {threshold_ms:g}ms 重新分析 {len(targets)} 个 bag"
        threading.Thread(
            target=self._reanalyze_worker,
            args=(targets, threshold_ms),
            daemon=True,
        ).start()
        return len(targets)

    def _reanalyze_worker(
        self,
        targets: list[tuple[int, str]],
        threshold_ms: float,
    ) -> None:
        try:
            total = len(targets)
            for index, (result_id, bag_path) in enumerate(targets, start=1):
                with self.lock:
                    self.message = f"重新分析 {index}/{total}: {Path(bag_path).name}"
                self.log(
                    f"按新阈值 {threshold_ms:g}ms 重新分析 "
                    f"[{index}/{total}] {bag_path}"
                )
                analysis = analyze_bag(
                    bag_path,
                    threshold_ms,
                    selected_topics=self.config.selected_topics,
                )
                updated = analysis.to_dict()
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
            self.log(f"重新分析完成：{len(targets)} 个 bag，阈值={threshold_ms:g}ms")
        except Exception as exc:  # noqa: BLE001
            self.log(f"重新分析失败：{exc}")
            with self.lock:
                self.error = str(exc)
        finally:
            with self.lock:
                self.reanalyzing = False
                self.message = "实时监控中" if self.running else "重新分析完成"


STATE = MonitorState()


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
        elif path == "/api/status":
            self.send_json(200, STATE.snapshot())
        elif path == "/api/directories":
            try:
                query = parse_qs(parsed.query)
                kind = (query.get("kind") or [""])[0]
                raw = (query.get("path") or [""])[0]
                if kind == "remote":
                    choices = list_remote_subdirs(STATE.auth, raw)
                elif kind == "local":
                    choices = list_local_subdirs(raw)
                else:
                    raise ValueError("kind 必须是 remote 或 local")
                self.send_json(200, {"choices": choices, "current": choices[0]})
            except Exception as exc:  # noqa: BLE001
                self.send_json(400, {"error": str(exc)})
        else:
            self.send_json(404, {"error": "not found"})

    def do_HEAD(self) -> None:
        path = urlparse(self.path).path
        if path not in ("/", "/index.html"):
            self.send_response(404)
            self.end_headers()
            return
        size = (BASE_DIR / "index.html").stat().st_size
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
                threshold = float(payload.get("threshold_ms", 40))
                poll = float(payload.get("poll_seconds", 3))
                stable = float(payload.get("stable_seconds", 10))
                if threshold <= 0 or poll < 1 or stable < 1:
                    raise ValueError("阈值必须大于0；扫描和稳定时间必须至少1秒")
                selected_raw = payload.get("selected_topics")
                if selected_raw is not None and not isinstance(selected_raw, list):
                    raise ValueError("selected_topics 必须是列表或 null")
                selected_topics = (
                    None if selected_raw is None
                    else sorted({str(topic).strip() for topic in selected_raw if str(topic).strip()})
                )
                if selected_topics == []:
                    raise ValueError("请至少选择一个 Topic，或启用全部 Topic")
                config = Config(
                    remote_dir=validate_remote_dir(str(payload.get("remote_dir", ""))),
                    local_dir=str(validate_local_dir(str(payload.get("local_dir", "")), "目录2")),
                    qualified_dir=str(validate_local_dir(str(payload.get("qualified_dir", "")), "目录3")),
                    threshold_ms=threshold,
                    poll_seconds=poll,
                    stable_seconds=stable,
                    process_existing=bool(payload.get("process_existing", False)),
                    selected_topics=selected_topics,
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
            elif path == "/api/reanalyze":
                selected_raw = payload.get("selected_topics")
                if selected_raw is not None and not isinstance(selected_raw, list):
                    raise ValueError("selected_topics 必须是列表或 null")
                selected_topics = (
                    None if selected_raw is None
                    else sorted({str(topic).strip() for topic in selected_raw if str(topic).strip()})
                )
                if selected_topics == []:
                    raise ValueError("请至少选择一个 Topic，或启用全部 Topic")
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
    if not shutil.which("rsync") or not shutil.which("ssh"):
        raise SystemExit("需要安装 rsync 和 ssh")
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"实时 Bag 同步检查器：http://127.0.0.1:{PORT}")
    print(f"局域网访问：http://<服务器IP>:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        STATE.stop()
    finally:
        STATE.auth.close()
        server.server_close()


if __name__ == "__main__":
    main()
