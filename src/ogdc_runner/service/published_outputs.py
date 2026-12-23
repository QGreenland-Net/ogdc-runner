from __future__ import annotations

import datetime as dt

from sqlmodel import Field, Session, SQLModel

from ogdc_runner.constants import PUBLISHED_EXPIRY_MARGIN, TEMPORARY_OUTPUT_TTL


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


def record_published_output(
    *,
    session: Session,
    order_id: str | None,
    output_type: str,
    recipe_id: str,
) -> None:
    """Add/update a publication record for the recipe."""
    expires_at = (
        dt.datetime.now(dt.UTC) + TEMPORARY_OUTPUT_TTL
        if output_type == "temporary"
        else None
    )

    # Perform an upsert. If the recipe_id/output_type combo already exists,
    # overwrite with updated information.
    session.merge(
        PublishedOutput(
            recipe_id=recipe_id,
            output_type=output_type,
            order_id=order_id,
            expires_at=expires_at,
        )
    )


def remove_published_output_record(
    *,
    session: Session,
    output_type: str,
    recipe_id: str,
) -> None:
    """Remove the published output record for the given `recipe_id` and
    `output_type` from the database if it exists.

    Runs `session.commit()`
    """
    published_output = session.get(PublishedOutput, (recipe_id, output_type))
    if published_output is not None:
        session.delete(published_output)
        session.commit()


def get_published_output_record(
    *,
    session: Session,
    recipe_id: str,
    output_type: str,
) -> PublishedOutput | None:
    """Get the published output for the given recipe.

    Records expired or expiring within the margin are treated as not published.
    """
    published_output = session.get(PublishedOutput, (recipe_id, output_type))

    if not published_output:
        return None

    if (
        published_output.expires_at
        and published_output.expires_at
        <= dt.datetime.now(dt.UTC) + PUBLISHED_EXPIRY_MARGIN
    ):
        return None

    return published_output
