"""Convenience entry point: start coordinator + local worker processes."""

from __future__ import annotations

import argparse
import time

from .cluster import LocalCluster


def main() -> None:
    parser = argparse.ArgumentParser(description="Launch the fault-injection delivery UI")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--worker-base-port", type=int, default=8811)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--runtime-dir", default=".runtime")
    parser.add_argument("--work-units", type=int, default=2)
    args = parser.parse_args()

    cluster = LocalCluster(
        worker_count=args.workers,
        coordinator_port=args.port,
        worker_base_port=args.worker_base_port,
        runtime_dir=args.runtime_dir,
        work_units=args.work_units,
    )
    cluster.start()
    print("\n系统已启动：")
    print(f"  界面/API : http://127.0.0.1:{args.port}/")
    print(f"  运行目录 : {args.runtime_dir}")
    print("按 Ctrl+C 停止全部子进程。\n", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        cluster.stop()
        print("已停止 coordinator 和 workers")


if __name__ == "__main__":
    main()
