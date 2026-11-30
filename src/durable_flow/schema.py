"""Tables.

df_run    one row per workflow run (status, input, result)
df_event  append-only history of a run, numbered 1, 2, 3... per run
df_task   work queue; a worker claims a task with FOR UPDATE SKIP LOCKED and
          holds it with a lease. If the worker dies, the lease expires and
          another worker can claim the task.
"""

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID

metadata = MetaData()

runs = Table(
    "df_run",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("workflow_name", String(200), nullable=False),
    Column("status", String(20), nullable=False),  # pending | running | completed | failed
    Column("input", JSONB, nullable=True),
    Column("result", JSONB, nullable=True),
    Column("error", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
)
Index("ix_run_status", runs.c.status)

events = Table(
    "df_event",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("run_id", UUID(as_uuid=True), ForeignKey("df_run.id", ondelete="CASCADE"), nullable=False),
    Column("seq", Integer, nullable=False),
    Column("type", String(40), nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint("run_id", "seq", name="uq_event_run_seq"),
)

tasks = Table(
    "df_task",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("run_id", UUID(as_uuid=True), ForeignKey("df_run.id", ondelete="CASCADE"), nullable=False, unique=True),
    Column("available_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("locked_by", String(100), nullable=True),
    Column("locked_until", DateTime(timezone=True), nullable=True),
    Column("attempts", Integer, nullable=False, server_default="0"),
)
Index("ix_task_available", tasks.c.available_at)
