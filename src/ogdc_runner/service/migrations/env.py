from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlmodel import SQLModel

from ogdc_runner.service import (
    db,
    orders,  # noqa: F401  (registers models)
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
    err_msg = "Offline migrations are not supported"
    raise RuntimeError(err_msg)

run_migrations_online()
