"""CLI entrypoint for mcp-tasks-async-state-machine."""
import argparse
import json
import sys
from typing import List, Optional

from .core import McpTaskError, McpTaskStore


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mcp-tasks-async-state-machine",
        description="Simulate MCP Tasks lifecycle transitions, adaptive poll backoff, and TTL cleanup.",
    )
    parser.add_argument("--task-id", default="task_demo_1", help="Task ID to simulate")
    parser.add_argument("--ttl", type=float, default=60.0, help="Task TTL in seconds")
    parser.add_argument("--final-status", choices=["completed", "failed", "cancelled"], default="completed")
    args = parser.parse_args(argv)

    try:
        store = McpTaskStore(base_poll_interval_ms=250, max_poll_interval_ms=4000, default_ttl_seconds=300.0)
        task = store.create_task(task_id=args.task_id, status_message="Starting job", ttl_seconds=args.ttl, now=0.0)
        p1 = store.get_task(task.task_id, now=1.0).poll_interval_ms
        p2 = store.get_task(task.task_id, now=2.0).poll_interval_ms
        p3 = store.get_task(task.task_id, now=3.0).poll_interval_ms
        store.update_progress(task.task_id, progress=50, total=100, status_message="Halfway", now=4.0)
        p4 = store.get_task(task.task_id, now=5.0).poll_interval_ms
        if args.final_status == "completed":
            end = store.transition(task.task_id, "completed", status_message="Done", result={"ok": True}, now=6.0)
        elif args.final_status == "failed":
            end = store.transition(task.task_id, "failed", status_message="Errored", error={"code": -32000}, now=6.0)
        else:
            end = store.cancel_task(task.task_id, now=6.0)

        print(
            json.dumps(
                {
                    "status": "ok",
                    "task": end.to_dict(),
                    "poll_backoff_ms": [p1, p2, p3, p4],
                },
                indent=2,
            )
        )
        return 0
    except McpTaskError as exc:
        print(json.dumps({"status": "error", "code": exc.code, "message": exc.message}, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
