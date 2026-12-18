from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from loguru import logger
from sqlalchemy import text
from sqlmodel import SQLModel

from ogdc_runner.service import (
    db,
    orders,  # noqa: F401  (registers models)
    published_outputs,  # noqa: F401  (registers models)
)
from ogdc_runner.service.migrations import include_ogdc_objects

# this is the Alembic Config object, which provides
# access to the values within the .ini file in use.
config = context.config

# Interpret the config file for Python logging.
# This line sets up loggers basically.
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# add your model's MetaData object here
# for 'autogenerate' support
# from myapp import mymodel
# target_metadata = mymodel.Base.metadata
target_metadata = SQLModel.metadata

# other values from the config, defined by the needs of env.py,
# can be acquired:
# my_important_option = config.get_main_option("my_important_option")
# ... etc.


# Postgres advisory lock takes a bigint as an identifier. This converts "OGDC"
# into the integer 1330070595.
MIGRATION_LOCK_ID: int = int.from_bytes(b"OGDC", "big")


def run_migrations_online() -> None:
    with db.get_engine().begin() as connection:
        is_postgres = connection.dialect.name == "postgresql"
        if is_postgres:
            # Obtain a transaction-scoped advisory lock to guard against
            # replicas attempting to perform the same migration in
            # parallel. Blocks until any other holder commits or rolls back, and
            # is released automatically at the end of this transaction
            # (including on failure).
            # At writing, OGDC service only has a single replica, so this is
            # unlikely to be necessary, but this serves as a risk mitigation in
            # case we adjust the replica count in the future.
            logger.info(
                f"Alembic migration is obtaining pg_advisory_xact_lock with ID: {MIGRATION_LOCK_ID}"
            )
            connection.execute(
                text("SELECT pg_advisory_xact_lock(:id)"), {"id": MIGRATION_LOCK_ID}
            )
            logger.info(
                f"Alembic migration obtained pg_advisory_xact_lock with ID: {MIGRATION_LOCK_ID}"
            )
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
            include_object=include_ogdc_objects,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    err_msg = "Offline migrations are not supported"
    raise RuntimeError(err_msg)

run_migrations_online()
