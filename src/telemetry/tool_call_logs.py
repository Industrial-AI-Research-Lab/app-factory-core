import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar


tool_call_message_id: ContextVar[str | None] = ContextVar(
    "tool_call_message_id", default=None
)


@contextmanager
def tool_call_log_scope(message_id: str | None) -> Iterator[None]:
    token = tool_call_message_id.set(message_id)
    try:
        yield
    finally:
        tool_call_message_id.reset(token)


def include_tool_call_message_id(record: logging.LogRecord) -> bool:
    message_id = tool_call_message_id.get()
    if message_id:
        record.msg = f"{record.msg} tool_call_message_id={message_id}"
    return True
