from __future__ import annotations

import datetime as dt

from sqlmodel import Field, SQLModel


class PublishedOutput(SQLModel, table=True):
    """Record of currently-published output for a recipe and output type.

    One row per (recipe_id, output_type), updated in place. `Order` remains
    the historical record of executions.
    """

    __tablename__ = "published_output"

    # Composite primary key: at most one live output per recipe and type.
    recipe_id: str = Field(primary_key=True)
    output_type: str = Field(primary_key=True)  # "pvc" | "temporary" | "dataone"

    # `order_id` is optional because recipes may have been executed before we
    # defined the orders table. `None` means we lack the information to say when
    # the order was placed and who placed it.
    order_id: str | None = Field(default=None, foreign_key="order.id")

    published_at: dt.datetime = Field(default_factory=lambda: dt.datetime.now(dt.UTC))
    # Temporary outputs have an expiry. `None` means the output doesn't expire
    # (pvc).
    expires_at: dt.datetime | None = None
