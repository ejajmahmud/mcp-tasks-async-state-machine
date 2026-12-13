"""Core MCP Tasks async lifecycle state machine, adaptive poll backoff, and TTL cleanup."""
import secrets
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


TERMINAL_STATUSES: Tuple[str, ...] = ("completed", "failed", "cancelled")
VALID_TRANSITIONS: Dict[str, Tuple[str, ...]] = {
    "working": ("working", "input_required", "completed", "failed", "cancelled"),
    "input_required": ("working", "completed", "failed", "cancelled"),
    "completed": (),
    "failed": (),
    "cancelled": (),
}


class McpTaskError(Exception):
    """Raised on unknown task, expired TTL, or illegal MCP Task state transition."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class McpTask:
    """Tracked asynchronous MCP Task record."""

    task_id: str
    status: str
    created_at: float
    last_updated_at: float
    expires_at: float
    poll_interval_ms: int
    status_message: str = ""
    progress: Optional[int] = None
    total: Optional[int] = None
    result: Any = None
    error: Optional[Dict[str, Any]] = None
    unchanged_polls: int = 0
    _dirty_since_poll: bool = field(default=True, repr=False)

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "taskId": self.task_id,
            "status": self.status,
            "statusMessage": self.status_message,
            "createdAt": self.created_at,
            "lastUpdatedAt": self.last_updated_at,
            "ttlMsRemaining": max(0, int((self.expires_at - self.last_updated_at) * 1000)),
            "pollInterval": self.poll_interval_ms,
        }
        if self.progress is not None:
            payload["progress"] = self.progress
        if self.total is not None:
            payload["total"] = self.total
        if self.result is not None:
            payload["result"] = self.result
        if self.error is not None:
            payload["error"] = self.error
        return payload


@dataclass(frozen=True)
class McpTaskPage:
    """Cursor-paginated slice of MCP Tasks."""

    tasks: Tuple[McpTask, ...]
    next_cursor: Optional[str]


class McpTaskStore:
    """Manages MCP Task lifecycles, adaptive polling backoff, and TTL expiration."""

    def __init__(
        self,
        base_poll_interval_ms: int = 500,
        max_poll_interval_ms: int = 16000,
        default_ttl_seconds: float = 300.0,
    ) -> None:
        if base_poll_interval_ms <= 0 or max_poll_interval_ms < base_poll_interval_ms:
            raise ValueError("Invalid poll interval bounds.")
        if default_ttl_seconds <= 0:
            raise ValueError("default_ttl_seconds must be positive.")
        self.base_poll_interval_ms = base_poll_interval_ms
        self.max_poll_interval_ms = max_poll_interval_ms
        self.default_ttl_seconds = default_ttl_seconds
        self._tasks: Dict[str, McpTask] = {}

    def create_task(
        self,
        task_id: Optional[str] = None,
        status_message: str = "Task queued",
        ttl_seconds: Optional[float] = None,
        now: float = 0.0,
    ) -> McpTask:
        tid = task_id or f"task_{secrets.token_urlsafe(12)}"
        if tid in self._tasks:
            raise McpTaskError("duplicate_task_id", f"Task '{tid}' already exists.")
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        if ttl <= 0:
            raise McpTaskError("invalid_ttl", "TTL must be positive.")
        task = McpTask(
            task_id=tid,
            status="working",
            created_at=now,
            last_updated_at=now,
            expires_at=now + ttl,
            poll_interval_ms=self.base_poll_interval_ms,
            status_message=status_message,
        )
        self._tasks[tid] = task
        return task

    def _require_active(self, task_id: str, now: float) -> McpTask:
        task = self._tasks.get(task_id)
        if task is None:
            raise McpTaskError("task_not_found", f"Unknown task '{task_id}'.")
        if now > task.expires_at:
            del self._tasks[task_id]
            raise McpTaskError("task_expired", f"Task '{task_id}' expired and was purged.")
        return task

    def transition(
        self,
        task_id: str,
        new_status: str,
        status_message: Optional[str] = None,
        result: Any = None,
        error: Optional[Dict[str, Any]] = None,
        now: float = 0.0,
    ) -> McpTask:
        task = self._require_active(task_id, now)
        if new_status not in VALID_TRANSITIONS:
            raise McpTaskError("invalid_status", f"Unknown status '{new_status}'.")
        allowed = VALID_TRANSITIONS[task.status]
        if new_status not in allowed:
            raise McpTaskError(
                "illegal_transition",
                f"Cannot transition task '{task_id}' from '{task.status}' to '{new_status}'.",
            )
        if new_status == "failed" and error is None:
            raise McpTaskError("missing_error", "Transitioning to 'failed' requires an error payload.")

        task.status = new_status
        task.last_updated_at = now
        if status_message is not None:
            task.status_message = status_message
        if new_status == "completed":
            task.result = result
        if new_status == "failed":
            task.error = error
        task.unchanged_polls = 0
        task.poll_interval_ms = self.base_poll_interval_ms
        task._dirty_since_poll = True
        return task

    def update_progress(
        self,
        task_id: str,
        progress: int,
        total: Optional[int] = None,
        status_message: Optional[str] = None,
        now: float = 0.0,
    ) -> McpTask:
        task = self._require_active(task_id, now)
        if task.status in TERMINAL_STATUSES:
            raise McpTaskError("terminal_task", f"Cannot update progress on terminal task '{task_id}'.")
        if progress < 0 or (total is not None and progress > total):
            raise McpTaskError("invalid_progress", "Progress must be >= 0 and <= total.")
        task.progress = progress
        if total is not None:
            task.total = total
        if status_message is not None:
            task.status_message = status_message
        task.last_updated_at = now
        task.unchanged_polls = 0
        task.poll_interval_ms = self.base_poll_interval_ms
        task._dirty_since_poll = True
        return task

    def get_task(self, task_id: str, now: float = 0.0) -> McpTask:
        """Fetch task state and adapt poll_interval_ms with exponential backoff when unchanged."""
        task = self._require_active(task_id, now)
        if task.status in TERMINAL_STATUSES:
            task.poll_interval_ms = 0
            return task

        if task._dirty_since_poll:
            task._dirty_since_poll = False
            task.unchanged_polls = 0
            task.poll_interval_ms = self.base_poll_interval_ms
        else:
            task.unchanged_polls += 1
            next_ms = self.base_poll_interval_ms * (2 ** min(task.unchanged_polls, 10))
            task.poll_interval_ms = min(self.max_poll_interval_ms, next_ms)
        return task

    def cancel_task(self, task_id: str, reason: str = "Cancelled by client", now: float = 0.0) -> McpTask:
        return self.transition(task_id, "cancelled", status_message=reason, now=now)

    def purge_expired(self, now: float) -> int:
        """Remove all expired tasks and return number purged."""
        expired_ids = [tid for tid, t in self._tasks.items() if now > t.expires_at]
        for tid in expired_ids:
            del self._tasks[tid]
        return len(expired_ids)

    def list_tasks(self, cursor: Optional[str] = None, limit: int = 20, now: float = 0.0) -> McpTaskPage:
        self.purge_expired(now)
        if limit < 1:
            raise McpTaskError("invalid_limit", "limit must be >= 1.")
        ordered = sorted(self._tasks.values(), key=lambda t: (t.created_at, t.task_id))
        start = 0
        if cursor is not None:
            try:
                start = int(cursor)
                if start < 0:
                    raise ValueError("negative")
            except ValueError:
                raise McpTaskError("invalid_cursor", f"Invalid pagination cursor '{cursor}'.")
        slice_tasks = ordered[start : start + limit]
        next_cur = str(start + limit) if (start + limit) < len(ordered) else None
        return McpTaskPage(tasks=tuple(slice_tasks), next_cursor=next_cur)
