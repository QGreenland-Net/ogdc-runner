from __future__ import annotations

import os
from functools import cache
from pathlib import Path

import pytest
from dataone.auth import ACCESS_MODE_OPEN
from sqlmodel import Session, StaticPool, create_engine

# OIDC-specific tests provide their own temporary credentials.
os.environ.setdefault("ACCESS_MODE", ACCESS_MODE_OPEN)

from ogdc_runner.service import db

SHELL_RECIPE_TEST_PATH = Path(__file__).parent / "test_shell_workflow_recipe_dir"
VIZ_RECIPE_TEST_PATH = Path(__file__).parent / "test_viz_workflow_recipe_dir"
PARALLEL_SHELL_RECIPE_TEST_PATH = (
    Path(__file__).parent / "test_parallel_shell_recipe_dir"
)
TEMP_OUTPUT_RECIPE_TEST_PATH = Path(__file__).parent / "test_temp_output_recipe_dir"


@pytest.fixture
def test_shell_workflow_recipe_directory() -> Path:
    return SHELL_RECIPE_TEST_PATH


@pytest.fixture
def test_viz_workflow_recipe_directory() -> Path:
    return VIZ_RECIPE_TEST_PATH


@pytest.fixture
def test_parallel_shell_workflow_recipe_directory() -> Path:
    return PARALLEL_SHELL_RECIPE_TEST_PATH


@pytest.fixture
def test_temp_output_recipe_directory() -> Path:
    return TEMP_OUTPUT_RECIPE_TEST_PATH


@pytest.fixture
def mock_db_engine(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        # Needed for pytest running tests in different threads.
        connect_args={"check_same_thread": False},
        # Use one connection for all requests during tests.
        # https://docs.sqlalchemy.org/en/13/core/pooling.html#sqlalchemy.pool.StaticPool
        poolclass=StaticPool,
    )

    @cache
    def mock_get_engine():
        return engine

    # TODO: this should be set elsewhere?
    monkeypatch.setenv(
        "OGDC_SECRET_KEY",
        "2ae25b5398824129235724f243811d7a335a98339abe4630e4e27d25e4f144a2",
    )

    monkeypatch.setattr(db, "get_engine", mock_get_engine)

    yield engine

    engine.dispose()


@pytest.fixture
def mock_init_db(
    mock_db_engine,  # noqa: ARG001
):
    db.init_db()


@pytest.fixture
def mock_db_session(mock_db_engine):
    """Fixture to mock out the OGDC API database. Yields a db session.

    Uses an in-memory sqlite database instead of the live postgresql database.

    Ensures required envvars are set:
        * `OGDC_SECRET_KEY`
    """
    with Session(mock_db_engine) as session:
        yield session


@pytest.fixture(autouse=True)
def mock_dataone_node_url(monkeypatch):
    # Use the production dastaone node URL for tests.
    # NOTE/TODO: when publishing capabilities are added, we will need to be
    # careful to set the `DATAONE_NODE_URL` to a test env.
    monkeypatch.setenv(
        "DATAONE_NODE_URL",
        "https://arcticdata.io/metacat/d1/mn",
    )
    monkeypatch.setenv(
        "ENVIRONMENT",
        "local",
    )
