from __future__ import annotations

from collections.abc import Callable
from typing import Any

import sqlalchemy as sa
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlmodel import SQLModel

from ogdc_runner.service import db
from ogdc_runner.service.migrations import ALEMBIC_INI, include_ogdc_objects
from ogdc_runner.service.orders import Order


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
    # Create the Order table to simulate an existing db with just the `orders` table.
    SQLModel.metadata.create_all(
        mock_db_engine,
        tables=[Order.__table__],  # type: ignore[attr-defined]
    )

    tables = set(sa.inspect(mock_db_engine).get_table_names())
    assert "order" in tables
    assert "alembic_version" not in tables

    # `init_db` should now create any other tables including the alembic metadata tables.
    db.init_db()
    tables = set(sa.inspect(mock_db_engine).get_table_names())
    assert "order" in tables
    assert "published_output" in tables
    assert "alembic_version" in tables
    assert _alembic_current_revision(mock_db_engine) == _alembic_head()


def _compare_schema_metadata(
    engine,
    include_object: Callable | None = include_ogdc_objects,  # type: ignore[type-arg]
):
    migration_opts: dict[str, Any] = {
        "compare_type": True,
    }
    if include_object is not None:
        migration_opts["include_object"] = include_object

    with engine.connect() as conn:
        ctx = MigrationContext.configure(
            conn,
            opts=migration_opts,
        )
        return compare_metadata(ctx, SQLModel.metadata)


def test_migrations_match_models(mock_db_engine):
    """Test that init DB's migration has metadata identical to what we define in SQModel."""
    db.init_db()
    assert _compare_schema_metadata(mock_db_engine) == []


def test_autogenerate_ignores_tables_not_owned_by_ogdc(mock_db_engine):
    """Tables from other apps sharing the DB (e.g., Argo) must not be dropped."""
    with mock_db_engine.begin() as conn:
        conn.execute(sa.text("CREATE TABLE argo_foo (id INTEGER PRIMARY KEY)"))
    db.init_db()

    assert _compare_schema_metadata(mock_db_engine) == []

    # When include_object is not provided, `remove_table` is present. This is
    # the default behavior and not what we expect.
    diff = _compare_schema_metadata(mock_db_engine, include_object=None)
    assert len(diff) > 0
    assert any(op[0] == "remove_table" for op in diff)
