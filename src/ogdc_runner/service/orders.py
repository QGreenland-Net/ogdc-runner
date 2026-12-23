from __future__ import annotations

import datetime as dt
import enum
import uuid
from typing import NewType, Self, cast

from loguru import logger
from sqlmodel import Field, Session, SQLModel, col, select, update

from ogdc_runner.exceptions import OgdcOrderNotFound
from ogdc_runner.models.recipe_config import RecipeConfig
from ogdc_runner.service.published_outputs import record_published_output


class OrderStatus(enum.StrEnum):
    SUBMITTED = "Submitted"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"

    @classmethod
    def _missing_(cls, value: object) -> Self | None:
        """Return `FAILED` if an argo workflow reports status `Error`.

        According to
        `https://argo-workflows.readthedocs.io/en/latest/lifecyclehook/`, a
        workflow status can have `Failed` or `Error`. For the purposes of an
        order, each map to `FAILED`. The user should seek additional details as
        to why an order failed via the `status_message` attached to `Order` or
        via inspection of the associated workflow in the Argo dashboard.
        """
        if isinstance(value, str) and value.lower() == "error":
            return cls.FAILED
        return None


ALLOWED_STATUS_TRANSITIONS: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.SUBMITTED: frozenset(
        {
            OrderStatus.RUNNING,
            OrderStatus.SUCCEEDED,
            OrderStatus.FAILED,
            OrderStatus.UNKNOWN,
        }
    ),
    OrderStatus.RUNNING: frozenset(
        {OrderStatus.SUCCEEDED, OrderStatus.FAILED, OrderStatus.UNKNOWN}
    ),
    # Terminal conditions
    OrderStatus.SUCCEEDED: frozenset(),
    OrderStatus.FAILED: frozenset(),
    # Unknown is unlikely to be encountered, and would occur if the exit handler
    # is given an unexpected status message. This could be a failure. This is
    # considered a terminal status because it would originate from the recipe
    # workflow's exit handler, which is the final factor in determining an
    # order's status.
    OrderStatus.UNKNOWN: frozenset(),
}


class Order(SQLModel, table=True):
    id: str = Field(primary_key=True)  # uuid4, returned to the user
    submitted_at: dt.datetime = Field(default_factory=lambda: dt.datetime.now(dt.UTC))
    status: OrderStatus = OrderStatus.SUBMITTED
    status_message: str | None = None
    # Username is `None` if authentication is not performed (e.g., in local development mode)
    # For ORCID-authenticated users, the username will be the ORCID identifier string.
    username: str | None = None

    # Recipe execution details.
    recipe_location: str  # where the recipe came from (path or URL as submitted)
    recipe_id: str | None = None  # set after parsing
    output_type: str | None = None  # "pvc" | "temporary" | "dataone"
    updated_at: dt.datetime = Field(default_factory=lambda: dt.datetime.now(dt.UTC))


def get_order(*, session: Session, order_id: str) -> Order:
    order_record = session.get(Order, order_id)
    if not order_record:
        raise OgdcOrderNotFound(f"Order with {order_id=} not found.")

    return order_record


OrderId = NewType("OrderId", str)


def create_order(
    *,
    session: Session,
    recipe_location: str,
    username: str | None = None,
) -> OrderId:
    """Create a new Order with the "SUBMITTED" status and return it's ID."""
    order_id = str(uuid.uuid4())

    new_order = Order(
        id=order_id,
        status=OrderStatus.SUBMITTED,
        recipe_location=recipe_location,
        username=username,
    )
    # Register the submission
    session.add(new_order)
    session.commit()

    order_id = cast(OrderId, order_id)

    return order_id


def _apply_order_status_transition(
    *,
    session: Session,
    order_id: str,
    order_status: OrderStatus,
    message: str | None = None,
) -> bool:
    """Update the order with `order_status` if the status transition is allowed.

    Returns `True` if the update requested by this function succeeded or was
    already applied, otherwise `False`. A `False` return indicates that an
    invalid status transition was requested (likely due to a race condition).

    This function does not run `commit()`, so the caller must do so.
    """
    try:
        valid_from = [
            current
            for current, targets in ALLOWED_STATUS_TRANSITIONS.items()
            if order_status in targets
        ]

        values_to_update = {
            "status": order_status,
            "updated_at": dt.datetime.now(dt.UTC),
        }

        if message is not None:
            values_to_update["status_message"] = message

        result = session.exec(
            update(Order)
            .where(
                col(Order.id) == order_id,
                col(Order.status).in_(valid_from),
            )
            .values(**values_to_update)
        )

        if result.rowcount == 1:
            logger.info(f"Order {order_id} updated with status {order_status}")
            return True

        # Nothing updated: either the order is missing, already in this status,
        # or the transition is stale.
        current_status = session.exec(
            select(Order.status).where(Order.id == order_id)
        ).one_or_none()
        if current_status is None:
            err_msg = f"Order with {order_id=} not found."
            raise RuntimeError(err_msg)
        if current_status == order_status:
            logger.debug(f"Order {order_id} already has status {order_status}")
            return True

        logger.warning(
            f"Ignoring stale status transition for order {order_id}: {current_status} -> {order_status}"
        )
        return False
    except Exception as e:
        logger.error(f"Failed to update {order_id} with status {order_status}: {e}")
        raise e


def update_order_status(
    *,
    session: Session,
    order_id: str,
    order_status: OrderStatus,
    message: str | None = None,
) -> bool:
    """Update the order with `order_status` if the status transition is allowed.

    Returns `True` if the update requested by this function succeeded or was
    already applied, otherwise `False`. A `False` return indicates that an
    invalid status transition was requested (likely due to a race condition).

    Runs `session.commit()` so that the status is committed to the database.
    """
    transition_applied = _apply_order_status_transition(
        session=session,
        order_id=order_id,
        order_status=order_status,
        message=message,
    )

    session.commit()

    return transition_applied


def finalize_order(
    *,
    session: Session,
    order_id: str,
    order_status: OrderStatus,
    message: str | None = None,
) -> None:
    """Finalize the given order.

    This function:

    * Applies the provided status and message to the given order record.
    * Records the recipe as published in the `published_output` table.
    """
    try:
        transition_applied = _apply_order_status_transition(
            session=session,
            order_id=order_id,
            order_status=order_status,
            message=message,
        )
        if transition_applied and order_status == OrderStatus.SUCCEEDED:
            order = get_order(session=session, order_id=order_id)
            if order.recipe_id and order.output_type:
                record_published_output(
                    session=session,
                    order_id=order.id,
                    output_type=order.output_type,
                    recipe_id=order.recipe_id,
                )
            else:
                logger.warning(
                    f"`finalize_order` got {order.recipe_id=} and {order.output_type=} for {order.id=}."
                    f" Expected both to be set."
                )
        session.commit()
    except Exception as e:
        session.rollback()
        raise e


def get_order_status(*, session: Session, order_id: str) -> OrderStatus:
    order_record = get_order(session=session, order_id=order_id)

    return order_record.status


def update_order_recipe_config(
    *,
    session: Session,
    order_id: OrderId,
    recipe_config: RecipeConfig,
) -> None:
    """Update the order with information from the recipe configuration."""
    order = get_order(session=session, order_id=order_id)

    order.recipe_id = recipe_config.id
    order.output_type = recipe_config.output.type

    order.updated_at = dt.datetime.now(dt.UTC)
    session.commit()
