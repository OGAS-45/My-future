"""CLI entrypoint for the local MyFuture sync service.

Usage:
    python3 -m sync.main run
    python3 -m sync.main once
    python3 -m sync.main once --simulate
    python3 -m sync.main status
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any

from .bridge import BridgeServer
from .config import ConfigError, load_config
from .engine import SyncEngine
from .feishu import FeishuClient, MockFeishuClient
from .store import Store, now_iso

LOGGER = logging.getLogger("myfuture_sync")


def default_data_dir() -> Path:
    override = os.environ.get("MYFUTURE_DATA_DIR")
    if override:
        return Path(override).expanduser()
    return Path.home() / "Library" / "Application Support" / "MyFuture"


def ensure_data_dir(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(data_dir, 0o700)
    except OSError:
        pass


def setup_logging(data_dir: Path) -> None:
    log_path = data_dir / "sync.log"
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    try:
        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        handlers.append(file_handler)
    except OSError:
        pass
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )


def write_status_file(store: Store, data_dir: Path) -> dict[str, Any]:
    status = store.status()
    status["generated_at"] = now_iso()
    tmp = data_dir / "status.json.tmp"
    target = data_dir / "status.json"
    try:
        tmp.write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, target)
    except OSError as exc:
        LOGGER.warning("写入 status.json 失败: %s", type(exc).__name__)
    return status


def build_engine(store: Store, *, config_path: str | None, simulate: bool) -> SyncEngine:
    if simulate:
        client = MockFeishuClient()
        return SyncEngine(
            store=store,
            client=client,
            app_token="sim_app_token",
            secrets=[],
        )

    cfg = load_config(config_path)
    client = FeishuClient(cfg.app_id, cfg.app_secret, base_url=cfg.api_base)
    return SyncEngine(
        store=store,
        client=client,
        app_token=cfg.app_token,
        wiki_token=cfg.wiki_token,
        config_table_ids=cfg.table_ids(),
        secrets=[cfg.app_secret],
    )


def cmd_once(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir).expanduser() if args.data_dir else default_data_dir()
    ensure_data_dir(data_dir)
    with open(data_dir / "sync.lock", "a") as lock_file:
        os.chmod(data_dir / "sync.lock", 0o600)
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("同步进程正在运行；请在页面点击立即同步。")
            return 1
        return _cmd_once(args)


def _cmd_once(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir).expanduser() if args.data_dir else default_data_dir()
    ensure_data_dir(data_dir)
    store = Store(data_dir / "sync.sqlite3", retry_base_seconds=30, retry_jitter_seconds=3)
    try:
        engine = build_engine(store, config_path=args.config, simulate=args.simulate)
        engine.verify_tables()
        store.set_meta("connection_status", "connected")
        store.set_meta("status_updated_at", now_iso())
    except ConfigError as exc:
        store.set_meta("connection_status", "config_error")
        store.set_meta("last_error", str(exc))
        store.set_meta("last_failure_at", now_iso())
        store.set_meta("status_updated_at", now_iso())
        status = write_status_file(store, data_dir)
        print(json.dumps(status, ensure_ascii=False, indent=2))
        return 2
    except Exception as exc:
        message = str(exc) or type(exc).__name__
        store.set_meta("connection_status", "error")
        store.set_meta("last_error", message[:1500])
        store.set_meta("last_failure_at", now_iso())
        store.set_meta("status_updated_at", now_iso())
        status = write_status_file(store, data_dir)
        print(json.dumps(status, ensure_ascii=False, indent=2))
        return 1
    result = engine.process_all()
    try:
        engine.pull_remote()
        if not store.pending_count():
            store.set_meta("last_error", "")
    except Exception as exc:
        store.set_meta("last_error", engine._safe_error(exc))
        store.set_meta("last_failure_at", now_iso())
        store.set_meta("connection_status", "error")
    status = write_status_file(store, data_dir)
    status["processed"] = result
    print(json.dumps(status, ensure_ascii=False, indent=2))
    return 1 if result["failed"] or status["connection_status"] == "error" else 0


def cmd_status(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir).expanduser() if args.data_dir else default_data_dir()
    store = Store(data_dir / "sync.sqlite3", retry_base_seconds=30, retry_jitter_seconds=3)
    status = store.status()
    status["generated_at"] = now_iso()
    print(json.dumps(status, ensure_ascii=False, indent=2))
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir).expanduser() if args.data_dir else default_data_dir()
    ensure_data_dir(data_dir)
    setup_logging(data_dir)

    lock_path = data_dir / "sync.lock"
    lock_file = open(lock_path, "w")
    try:
        os.chmod(lock_path, 0o600)
    except OSError:
        pass
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        LOGGER.error("另一个同步进程已在运行: %s", lock_path)
        return 1

    store = Store(data_dir / "sync.sqlite3", retry_base_seconds=30, retry_jitter_seconds=3)
    wake_event = threading.Event()
    bridge = BridgeServer(store, host="127.0.0.1", port=args.port, wake_event=wake_event)
    bridge.start()
    LOGGER.info("本地桥接已启动: http://127.0.0.1:%s", bridge.port)

    stop_event = threading.Event()

    def handle_signal(signum: int, _frame: Any) -> None:
        LOGGER.info("收到信号 %s，准备退出", signum)
        stop_event.set()
        wake_event.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    engine: SyncEngine | None = None
    last_config_error = ""
    next_sync_at = 0.0
    attempted_pull_generation = 0
    try:
        while not stop_event.is_set():
            if engine is None:
                try:
                    engine = build_engine(store, config_path=args.config, simulate=args.simulate)
                    store.set_meta("connection_status", "connecting")
                    store.set_meta("last_error", "")
                    engine.pull_remote()
                    attempted_pull_generation = int(store.get_meta("pull_completed_generation", "0"))
                    next_sync_at = time.monotonic() + max(0.2, args.sync_interval)
                    store.set_meta("connection_status", "connected")
                    LOGGER.info("同步引擎已启动（模拟模式=%s）", args.simulate)
                except ConfigError as exc:
                    engine = None
                    message = str(exc)
                    if message != last_config_error:
                        LOGGER.error("配置错误: %s", message)
                        last_config_error = message
                    store.set_meta("connection_status", "config_error")
                    store.set_meta("last_error", message)
                    store.set_meta("last_failure_at", now_iso())
                    store.set_meta("status_updated_at", now_iso())
                    write_status_file(store, data_dir)
                    stop_event.wait(10)
                    continue
                except Exception as exc:
                    engine = None
                    message = str(exc) or type(exc).__name__
                    LOGGER.error("启动同步引擎失败: %s", message)
                    store.set_meta("connection_status", "error")
                    store.set_meta("last_error", message[:1500])
                    store.set_meta("last_failure_at", now_iso())
                    store.set_meta("status_updated_at", now_iso())
                    write_status_file(store, data_dir)
                    stop_event.wait(5)
                    continue

            try:
                requested_generation = int(store.get_meta("pull_request_generation", "0"))
                refresh_requested = requested_generation > attempted_pull_generation
                if time.monotonic() < next_sync_at and not refresh_requested:
                    wake_event.wait(max(0.2, min(args.interval, next_sync_at - time.monotonic())))
                    wake_event.clear()
                    continue
                attempted_pull_generation = requested_generation
                result = engine.process_all()
                if result["processed"]:
                    LOGGER.info(
                        "本轮处理 %s 条：成功 %s，失败 %s",
                        result["processed"],
                        result["succeeded"],
                        result["failed"],
                    )
                engine.pull_remote()
                if not store.pending_count():
                    store.set_meta("last_error", "")
                    store.set_meta("connection_status", "connected")
                store.set_meta("status_updated_at", now_iso())
                write_status_file(store, data_dir)
            except Exception as exc:
                message = engine._safe_error(exc) if engine else type(exc).__name__
                LOGGER.error("同步循环异常: %s", message[:500])
                store.set_meta("connection_status", "error")
                store.set_meta("last_error", message[:1500])
                store.set_meta("last_failure_at", now_iso())
                store.set_meta("status_updated_at", now_iso())
                write_status_file(store, data_dir)

            # Count from completion: a slow request never creates overlapping
            # cycles or a burst of overdue retries.
            next_sync_at = time.monotonic() + max(0.2, args.sync_interval)
            wake_event.wait(max(0.2, args.interval))
            wake_event.clear()
    finally:
        try:
            bridge.stop()
        except Exception:
            pass
        store.set_meta("connection_status", "stopped")
        store.set_meta("status_updated_at", now_iso())
        write_status_file(store, data_dir)
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_file.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="myfuture-sync", description="MyFuture 本地队列同步飞书")
    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", help="feishu.yaml 路径（默认 ~/Library/Application Support/MyFuture/feishu.yaml）")
    common.add_argument("--data-dir", help="本地数据目录（默认 ~/Library/Application Support/MyFuture）")
    common.add_argument("--simulate", action="store_true", help="本地模拟模式，不访问飞书")

    run_p = sub.add_parser("run", parents=[common], help="运行本地桥接和同步循环")
    run_p.add_argument("--port", type=int, default=8765, help="本地桥接端口（默认 8765）")
    run_p.add_argument("--interval", type=float, default=2.0, help="本机队列检查间隔秒数（默认 2，不代表飞书请求频率）")
    run_p.add_argument("--sync-interval", type=float, default=30.0, help="飞书自动同步轮次间隔秒数（默认 30，手动刷新可提前）")
    run_p.set_defaults(func=cmd_run)

    once_p = sub.add_parser("once", parents=[common], help="处理一轮队列后退出")
    once_p.set_defaults(func=cmd_once)

    status_p = sub.add_parser("status", parents=[common], help="打印同步状态")
    status_p.set_defaults(func=cmd_status)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
