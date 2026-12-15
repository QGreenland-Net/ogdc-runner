from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy.schema import SchemaItem
from sqlmodel import SQLModel

from ogdc_runner.service import (
    db,
    orders,  # noqa: F401  (registers models)
)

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


def include_ogdc_objects(
    _obj: SchemaItem,
    _name: str | None,
    type_: str,
    reflected: bool,
    compare_to: SchemaItem | None,
) -> bool:
    """Restrict Alembic autogenerate to tables defined by OGDC SQLModel metadata.

    The database is shared with other applications (e.g., Argo's archive
    tables). A table that exists in the database (`reflected`) but has no
    matching model (`compare_to is None`) would otherwise be picked up as
    "removed" and a `drop_table` would be generated for it, so we ignore it.

    Only tables are filtered. Columns, indexes, and constraints on our own
    tables are still compared normally. Note that this also means deleting a
    model will not auto-generate a `drop_table`; write that migration by hand.
    """
    if type_ == "table" and reflected and compare_to is None:
        return False
    return True


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode.

    This configures the context with just a URL
    and not an Engine, though an Engine is acceptable
    here as well.  By skipping the Engine creation
    we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.

    """
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_object=include_ogdc_objects,
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    with db.get_engine().begin() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
            include_object=include_ogdc_objects,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
