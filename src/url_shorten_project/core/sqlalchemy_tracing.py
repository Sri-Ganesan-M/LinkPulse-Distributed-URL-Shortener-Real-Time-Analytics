"""SQLAlchemy async engine tracing using its underlying synchronous events."""

from __future__ import annotations

import re
from weakref import WeakSet
from sqlalchemy import event
from sqlalchemy.engine import Engine
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

from url_shorten_project.core.tracing import get_tracer

_OPERATION = re.compile(r"^\s*(SELECT|INSERT|UPDATE|DELETE|REPLACE)\b", re.IGNORECASE)
_TABLE = re.compile(
    r"\b(?:FROM|INTO|UPDATE|JOIN)\s+[\"`]?([A-Za-z_][\w.]*)", re.IGNORECASE
)
_INSTRUMENTED_ENGINES: WeakSet = WeakSet()


def _span_name(statement: str) -> tuple[str, str, str | None]:
    operation_match = _OPERATION.search(statement)
    operation = operation_match.group(1).upper() if operation_match else "QUERY"
    table_match = _TABLE.search(statement)
    table = table_match.group(1).split(".")[-1] if table_match else None
    return (f"{operation} {table}" if table else operation, operation, table)


def instrument_async_engine(engine) -> None:
    """Instrument the existing AsyncEngine through its sync_engine event target."""
    sync_engine: Engine = engine.sync_engine
    if sync_engine in _INSTRUMENTED_ENGINES:
        return

    _INSTRUMENTED_ENGINES.add(sync_engine)

    @event.listens_for(sync_engine, "before_cursor_execute")
    def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
        if (
            statement.strip().rstrip(";").upper() == "SELECT 1"
            and not trace.get_current_span().get_span_context().is_valid
        ):
            # The excluded readiness endpoint runs this probe without a server
            # span; avoid exporting it as an unrelated root database span.
            return
        name, operation, table = _span_name(statement)
        span = get_tracer().start_span(name)
        span.set_attribute("app.component", "postgresql")
        span.set_attribute("db.system", "postgresql")
        span.set_attribute("db.operation", operation)
        if table:
            span.set_attribute("db.sql.table", table)
        # Connection-local storage is safe for concurrent async tasks using the pool.
        conn.info.setdefault("_linkpulse_otel_span_stack", []).append(span)

    @event.listens_for(sync_engine, "after_cursor_execute")
    def after_cursor_execute(conn, cursor, statement, parameters, context, executemany):
        stack = conn.info.get("_linkpulse_otel_span_stack", [])
        if stack:
            stack.pop().end()

    @event.listens_for(sync_engine, "handle_error")
    def handle_error(exception_context):
        conn = exception_context.connection
        if conn is None:
            return
        stack = conn.info.get("_linkpulse_otel_span_stack", [])
        if stack:
            span = stack.pop()
            exc = exception_context.original_exception
            span.set_attribute("error.type", type(exc).__name__)
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            span.end()
