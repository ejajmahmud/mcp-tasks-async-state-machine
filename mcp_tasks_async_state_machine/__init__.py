"""MCP Tasks Async State Machine: Lifecycle transitions, adaptive polling & TTL cleanup."""
from .core import (
    TERMINAL_STATUSES,
    VALID_TRANSITIONS,
    McpTask,
    McpTaskError,
    McpTaskPage,
    McpTaskStore,
)

__version__ = "0.1.0"
__all__ = [
    "TERMINAL_STATUSES",
    "VALID_TRANSITIONS",
    "McpTask",
    "McpTaskError",
    "McpTaskPage",
    "McpTaskStore",
]
