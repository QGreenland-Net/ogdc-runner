from __future__ import annotations

import sqlalchemy as sa
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlmodel import SQLModel

from ogdc_runner.service import db
from ogdc_runner.service.migrations import ALEMBIC_INI


def _alembic_head() -> str:
    head = ScriptDirectory.from_config(Config(str(ALEMBIC_INI))).get_current_head()
    if not head:
        err_msg = "Expected to find `head` from Alembic migration config but found None"
        raise ValueError(err_msg)

    return head


def _alembic_current_revision(engine) -> str | None:
    with engine.connect() as conn:
        return MigrationContext.configure(conn).get_current_revision()


def test_fresh_db_is_created_from_scratch(
    mock_db_engine,
    mock_init_db,  # noqa: ARG001
):
    tables = set(sa.inspect(mock_db_engine).get_table_names())
    assert "order" in tables
    assert "alembic_version" in tables
    assert _alembic_current_revision(mock_db_engine) == _alembic_head()


def test_existing_db_is_updated_with_alembic_metadata(
    mock_db_engine,
):
    SQLModel.metadata.create_all(mock_db_engine)

    tables = set(sa.inspect(mock_db_engine).get_table_names())
    assert "order" in tables
    assert "alembic_version" not in tables

    db.init_db()
    tables = set(sa.inspect(mock_db_engine).get_table_names())
    assert "order" in tables
    assert "alembic_version" in tables
    assert _alembic_current_revision(mock_db_engine) == _alembic_head()


def test_migrations_match_models(mock_db_engine):
    """Test that init DB's migration has metadata identical to what we define in SQModel."""
    db.init_db()
    with mock_db_engine.connect() as conn:
        ctx = MigrationContext.configure(conn, opts={"compare_type": True})
        assert compare_metadata(ctx, SQLModel.metadata) == []
