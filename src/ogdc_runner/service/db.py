"""Module containing code for interacting with the OGDC database."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager
from functools import cache
from typing import Annotated

import sqlalchemy
from alembic import command
from alembic.config import Config
from fastapi import Depends
from loguru import logger
from sqlmodel import Session, create_engine

from ogdc_runner.exceptions import OgdcMissingEnvvar
from ogdc_runner.service.migrations import ALEMBIC_INI


@cache
def get_engine() -> sqlalchemy.engine.base.Engine:
    db_user = os.environ.get("OGDC_DB_USERNAME")
    db_pass = os.environ.get("OGDC_DB_PASSWORD")
    db_host = os.environ.get("OGDC_DB_HOST")
    if not db_user or not db_pass or not db_host:
        err_msg = (
            "`OGDC_DB_USERNAME`, `OGDC_DB_PASSWORD`, and `OGDC_DB_HOST` must be set."
        )
        raise OgdcMissingEnvvar(err_msg)

    db_name = os.environ.get("OGDC_DB_NAME", "ogdc")

    engine = create_engine(
        sqlalchemy.engine.URL.create(
            drivername="postgresql+psycopg",
            username=db_user,
            password=db_pass,
            host=db_host,
            database=db_name,
        ),
    )

    return engine


# Create a FastAPI dependency on the database session.
def _get_session() -> Generator[Session]:
    """Yield a database session for FastAPI routes."""
    with Session(get_engine()) as session:
        yield session


SessionDependency = Annotated[Session, Depends(_get_session)]

get_db_session = contextmanager(_get_session)


def close_db() -> None:
    logger.info("Disposing of Database engine.")
    get_engine().dispose()


def init_db() -> None:
    """Apply any pending database migrations."""
    logger.info("Ensuring database is ready on app startup...")
    # See: https://alembic.sqlalchemy.org/en/latest/api/commands.html
    try:
        cfg = Config(str(ALEMBIC_INI))
        command.upgrade(cfg, "head")
    except Exception as e:
        err_msg = f"Failed to configure database: {e}"
        logger.exception(err_msg)
        raise e
    logger.info("Database tables are ready.")
