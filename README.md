# durable-flow

A durable workflow engine for Python. You write a business process as normal
async Python code, and the engine makes sure it runs to the end even if the
worker crashes halfway, restarts, or a step fails.

```python
@workflow()
async def place_order(ctx, order):
    reservation = await ctx.execute_activity("reserve_stock", order)
    charge = await ctx.execute_activity("charge_card", order)
    await ctx.execute_activity("send_confirmation", order)
    return {**reservation, **charge}
```

Workflows only orchestrate. Activities do the real side effects. Every step is
recorded in an append-only event log in PostgreSQL.

## Status

This is the starting scaffold.

| Area | State |
|---|---|
| Workflow and activity registry | done |
| Append-only event log, gap-free sequence numbers per run | done |
| Start a run (run row + WorkflowStarted + queued task in one transaction) | done |
| Worker: claim with `FOR UPDATE SKIP LOCKED`, lease, execute, record every step | done |
| Activity failures recorded and raised in the workflow as `ActivityError` | done |
| Expired lease lets another worker take over; a stale worker cannot finish the run | done |
| CLI: `init-db`, `demo`, `events <run-id>` | done |
| Deterministic replay after a crash (completed activities are not run again) | planned |
| Detection of non-deterministic workflow code | planned |
| Lease renewal for long-running workflows | planned |
| Durable timers (`await ctx.sleep(days=30)` survives restarts) | planned |
| Retries with backoff, per-activity timeouts, cancellation | planned |
| Sagas: compensation in reverse order when a later step fails | planned |
| Workflow versioning while old runs are in flight | planned |
| Crash-injection and property-based tests (crashed+resumed run == uninterrupted run) | planned |

`tests/test_claiming.py` has one test marked `xfail(strict=True)`: after a crash,
the re-claimed run starts over and charges the customer a second time. Fixing
that with replay is the first piece of work.

## Design notes

- `df_run`: one row per run. `df_event`: the history, numbered 1, 2, 3... per run.
  `df_task`: the queue, with a lease (`locked_by`, `locked_until`).
- Only the worker holding the lease writes a run's events and finishes it.
- Inputs and results are JSON values, because they live in the event log.

## Layout

```
src/durable_flow/
  registry.py       @workflow / @activity
  client.py         start_workflow, get_run, list_events
  worker.py         claim, lease, execute, finish
  context.py        WorkflowContext.execute_activity
  events.py         event types, append-only log
  schema.py, db.py  tables
  __main__.py       CLI
tests/
```

## Run

Requires PostgreSQL 14+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# tests (use a disposable database; tables are dropped and recreated)
DF_TEST_DATABASE_URL="postgresql+psycopg://df:df@localhost:5432/durable_flow_test" pytest -q

# demo
DF_DATABASE_URL="postgresql+psycopg://df:df@localhost:5432/durable_flow" python -m durable_flow demo
```

## License

MIT, see [LICENSE](LICENSE).
