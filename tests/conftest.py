"""Tests run against a real PostgreSQL (DF_TEST_DATABASE_URL).

The engine commits as it goes (that is what makes it durable), so instead of
rolling back, each test starts from empty tables.
"""

import os

import pytest
from sqlalchemy import text

from durable_flow.db import create_schema, make_engine
from durable_flow.registry import Registry
from durable_flow.schema import metadata

TEST_URL = os.environ.get("DF_TEST_DATABASE_URL")


@pytest.fixture(scope="session")
def engine():
    if not TEST_URL:
        pytest.skip("set DF_TEST_DATABASE_URL to a disposable PostgreSQL database")
    eng = make_engine(TEST_URL)
    metadata.drop_all(eng)
    create_schema(eng)
    yield eng
    eng.dispose()


@pytest.fixture(autouse=True)
def clean(request):
    if "engine" not in request.fixturenames:
        yield
        return
    eng = request.getfixturevalue("engine")
    with eng.begin() as conn:
        conn.execute(text("TRUNCATE df_task, df_event, df_run"))
    yield


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def reg():
    return Registry()
