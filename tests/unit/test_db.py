from __future__ import annotations

import datetime as dt
import uuid
from types import SimpleNamespace
from typing import cast

import pytest
from sqlmodel import Session

from ogdc_runner.constants import TEMPORARY_OUTPUT_PUBLISHED_WINDOW
from ogdc_runner.exceptions import (
    OgdcDataAlreadyPublished,
    OgdcOrderNotFound,
    OgdcRecipeStagingError,
)
from ogdc_runner.recipe import get_recipe_config
from ogdc_runner.service.auth_routes import _submit_recipe
from ogdc_runner.service.orders import (
    ALLOWED_STATUS_TRANSITIONS,
    Order,
    OrderId,
    OrderStatus,
    create_order,
    get_order,
    get_order_status,
    get_published_order_for_recipe,
    update_order_status,
)


def test_create_order_and_update_order_status(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    order_id = create_order(
        session=mock_db_session,
        recipe_location="/test/location",
    )

    assert (
        update_order_status(
            session=mock_db_session, order_id=order_id, order_status=OrderStatus.RUNNING
        )
        is True
    )

    assert (
        get_order_status(session=mock_db_session, order_id=order_id)
        == OrderStatus.RUNNING
    )


def _create_order_with_status(
    session: Session, order_status: OrderStatus, **order_kwargs
) -> OrderId:
    order_id = str(uuid.uuid4())
    session.add(
        Order(
            id=order_id,
            status=order_status,
            recipe_location="/test/location",
            **order_kwargs,
        )
    )
    session.commit()
    order_id = cast(OrderId, order_id)
    return order_id


@pytest.mark.parametrize(
    ("start_status", "target_status"),
    [
        (start_status, target_status)
        for start_status, targets in ALLOWED_STATUS_TRANSITIONS.items()
        for target_status in targets
    ],
)
def test_update_order_status_allowed_transition_is_applied(
    start_status,
    target_status,
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=start_status,
    )

    assert (
        update_order_status(
            session=mock_db_session,
            order_id=order_id,
            order_status=target_status,
        )
        is True
    )

    assert get_order_status(session=mock_db_session, order_id=order_id) == target_status


@pytest.mark.parametrize(
    ("start_status", "target_status"),
    [
        (OrderStatus.SUCCEEDED, OrderStatus.RUNNING),  # late "Running" hook
        (OrderStatus.FAILED, OrderStatus.RUNNING),
        (OrderStatus.SUCCEEDED, OrderStatus.FAILED),
        (OrderStatus.RUNNING, OrderStatus.SUBMITTED),  # backwards
        (OrderStatus.UNKNOWN, OrderStatus.RUNNING),  # UNKNOWN is terminal
        (OrderStatus.UNKNOWN, OrderStatus.SUCCEEDED),
    ],
)
def test_update_order_status_disallowed_transition_is_ignored(
    start_status,
    target_status,
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=start_status,
    )

    assert (
        update_order_status(
            session=mock_db_session,
            order_id=order_id,
            order_status=target_status,
        )
        is False
    )

    assert get_order_status(session=mock_db_session, order_id=order_id) == start_status


def test_update_order_status_same_status_is_idempotent(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    shared_status = OrderStatus.RUNNING
    order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=shared_status,
    )

    assert (
        update_order_status(
            session=mock_db_session,
            order_id=order_id,
            order_status=shared_status,
        )
        is True
    )

    assert get_order_status(session=mock_db_session, order_id=order_id) == shared_status


def test__get_order(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    order_id = create_order(session=mock_db_session, recipe_location="/test/location")

    order_record = get_order(session=mock_db_session, order_id=order_id)

    assert order_record.id == order_id

    # Test that an appropriate error is raised when an order does not exist.
    with pytest.raises(OgdcOrderNotFound):
        get_order(session=mock_db_session, order_id="does_not_exist")


def test__submit_recipe_with_bad_recipe_location_sets_failed_message(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    """Test that `_submit_recipe` updates the db status when an error staging the recipe is encountered."""
    bad_recipe_location = "/does/not/exist"
    order_id = create_order(
        session=mock_db_session,
        recipe_location=bad_recipe_location,
    )

    with pytest.raises(OgdcRecipeStagingError):
        _submit_recipe(
            recipe_path=bad_recipe_location,
            overwrite=False,
            order_id=order_id,
        )

    order = get_order(session=mock_db_session, order_id=order_id)

    assert order.status == OrderStatus.FAILED
    assert order.status_message
    assert "Failed to stage recipe" in order.status_message
    assert "FileNotFoundError" in order.status_message
    assert "/does/not/exist" in order.status_message


def test__submit_recipe_with_already_published_data_sets_failed_message(
    mock_db_session,
    test_shell_workflow_recipe_directory,
    mock_init_db,  # noqa: ARG001
):
    """Test that `_submit_recipe` updates the db status when data for the recipe are already published."""
    recipe_config = get_recipe_config(
        recipe_directory=test_shell_workflow_recipe_directory
    )
    this_order_id = create_order(
        session=mock_db_session,
        recipe_location=str(test_shell_workflow_recipe_directory),
    )
    successful_order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=OrderStatus.SUCCEEDED,
        recipe_id=recipe_config.id,
        output_type=recipe_config.output.type,
    )

    with pytest.raises(OgdcDataAlreadyPublished):
        _submit_recipe(
            recipe_path=str(test_shell_workflow_recipe_directory),
            overwrite=False,
            order_id=this_order_id,
        )

    order = get_order(session=mock_db_session, order_id=this_order_id)

    assert order.status == OrderStatus.FAILED
    assert order.status_message
    assert (
        f"Data for recipe {recipe_config.id} have already been published"
        in order.status_message
    )
    assert f"via order {successful_order_id}" in order.status_message


def _fake_recipe_config(*, recipe_id: str, output_type: str):
    return SimpleNamespace(id=recipe_id, output=SimpleNamespace(type=output_type))


def test_get_published_order_for_recipe_pvc_output(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    """Test that `get_published_order_for_recipe` returns the correct order when output_type='pvc'."""
    shared_recipe_id = "foo"
    shared_output_type = "pvc"
    # Create a failed order to ensure only the successful one is
    # retrieved
    failed_order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=OrderStatus.FAILED,
        recipe_id=shared_recipe_id,
        output_type=shared_output_type,
    )

    # Create the successful order we expect to be returned
    successful_order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=OrderStatus.SUCCEEDED,
        recipe_id=shared_recipe_id,
        output_type=shared_output_type,
    )

    published_order = get_published_order_for_recipe(
        session=mock_db_session,
        recipe_config=_fake_recipe_config(
            recipe_id=shared_recipe_id,
            output_type=shared_output_type,
        ),
    )

    assert published_order is not None
    assert published_order.id == successful_order_id
    assert published_order.id != failed_order_id


def test_get_published_order_for_recipe_temporary_output(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    """Test that `get_published_order_for_recipe` returns the correct order when output_type='temporary'."""
    shared_recipe_id = "foo"
    shared_output_type = "temporary"
    # Create the successful order that has expired
    _create_order_with_status(
        session=mock_db_session,
        order_status=OrderStatus.SUCCEEDED,
        recipe_id=shared_recipe_id,
        output_type=shared_output_type,
        # Last updated is outside the published window
        updated_at=dt.datetime.now(dt.UTC)
        - (TEMPORARY_OUTPUT_PUBLISHED_WINDOW + dt.timedelta(days=1)),
    )

    published_order = get_published_order_for_recipe(
        session=mock_db_session,
        recipe_config=_fake_recipe_config(
            recipe_id=shared_recipe_id,
            output_type=shared_output_type,
        ),
    )

    assert published_order is None

    # Now assert that a temporary output still within the temporary output published window returns

    # Create the successful order that has NOT expired
    successful_order_id = _create_order_with_status(
        session=mock_db_session,
        order_status=OrderStatus.SUCCEEDED,
        recipe_id=shared_recipe_id,
        output_type=shared_output_type,
        # Last updated is inside the published window
        updated_at=dt.datetime.now(dt.UTC)
        - (TEMPORARY_OUTPUT_PUBLISHED_WINDOW - dt.timedelta(days=1)),
    )

    published_order = get_published_order_for_recipe(
        session=mock_db_session,
        recipe_config=_fake_recipe_config(
            recipe_id=shared_recipe_id,
            output_type=shared_output_type,
        ),
    )

    assert published_order is not None
    assert published_order.id == successful_order_id
