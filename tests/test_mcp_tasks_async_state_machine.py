"""Unit tests for mcp_tasks_async_state_machine."""
import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout

from mcp_tasks_async_state_machine import McpTaskError, McpTaskStore
from mcp_tasks_async_state_machine.cli import main


class TestMcpTasksAsyncStateMachine(unittest.TestCase):
    def setUp(self) -> None:
        self.store = McpTaskStore(
            base_poll_interval_ms=200,
            max_poll_interval_ms=1600,
            default_ttl_seconds=30.0,
        )

    def test_valid_transitions_and_terminal_lock(self) -> None:
        t = self.store.create_task(task_id="t1", now=0.0)
        self.store.transition("t1", "input_required", status_message="Need approval", now=2.0)
        self.store.transition("t1", "working", status_message="Resumed", now=5.0)
        done = self.store.transition("t1", "completed", result={"items": 10}, now=10.0)
        self.assertEqual(done.status, "completed")
        self.assertEqual(self.store.get_task("t1", now=11.0).poll_interval_ms, 0)

        with self.assertRaises(McpTaskError) as ctx:
            self.store.transition("t1", "cancelled", now=12.0)
        self.assertEqual(ctx.exception.code, "illegal_transition")

    def test_adaptive_backoff_and_progress_reset(self) -> None:
        self.store.create_task(task_id="t2", now=0.0)
        self.assertEqual(self.store.get_task("t2", now=1.0).poll_interval_ms, 200)
        self.assertEqual(self.store.get_task("t2", now=2.0).poll_interval_ms, 400)
        self.assertEqual(self.store.get_task("t2", now=3.0).poll_interval_ms, 800)
        self.assertEqual(self.store.get_task("t2", now=4.0).poll_interval_ms, 1600)
        self.assertEqual(self.store.get_task("t2", now=5.0).poll_interval_ms, 1600)

        self.store.update_progress("t2", progress=75, total=100, now=6.0)
        self.assertEqual(self.store.get_task("t2", now=7.0).poll_interval_ms, 200)

    def test_ttl_purge_and_pagination(self) -> None:
        self.store.create_task(task_id="a", ttl_seconds=10.0, now=0.0)
        self.store.create_task(task_id="b", ttl_seconds=50.0, now=1.0)
        self.store.create_task(task_id="c", ttl_seconds=50.0, now=2.0)

        page1 = self.store.list_tasks(limit=2, now=15.0)
        self.assertEqual([t.task_id for t in page1.tasks], ["b", "c"])
        self.assertIsNone(page1.next_cursor)

        with self.assertRaises(McpTaskError) as ctx:
            self.store.get_task("a", now=15.0)
        self.assertEqual(ctx.exception.code, "task_not_found")

    def test_cli(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--final-status", "completed"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["poll_backoff_ms"], [250, 500, 1000, 250])

        err = io.StringIO()
        with redirect_stderr(err):
            fail_rc = main(["--ttl", "-5"])
        self.assertEqual(fail_rc, 1)


if __name__ == "__main__":
    unittest.main()
