from __future__ import annotations

from typing import cast
from unittest.mock import MagicMock

from ogdc_runner import publish
from ogdc_runner.recipe import get_recipe_config
from ogdc_runner.service.orders import Order, OrderId, OrderStatus
from ogdc_runner.service.published_outputs import (
    get_published_output_record,
    record_published_output,
)


def test_data_already_published_with_overwrite(
    monkeypatch,
    test_shell_workflow_recipe_directory,
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    """Test `data_already_published` with `overwrite=True`"""
    # Patch `remove_existing_published_data` so that it executes as expected.
    monkeypatch.setattr(publish, "remove_existing_published_data", MagicMock)

    # Get test recipe config
    recipe_config = get_recipe_config(test_shell_workflow_recipe_directory)

    # Create an order object for the present submission passing `--overwrite=True`
    test_order_id = "test-order"
    test_order_id = cast(OrderId, test_order_id)
    mock_db_session.add(
        Order(
            id=test_order_id,
            status=OrderStatus.SUBMITTED,
            recipe_location=str(test_shell_workflow_recipe_directory),
            recipe_id=recipe_config.id,
            output_type=recipe_config.output.type,
        ),
    )

    # Now create an existing publication record
    record_published_output(
        session=mock_db_session,
        output_type=recipe_config.output.type,
        recipe_id=recipe_config.id,
        order_id=None,
    )
    # Assert we can get the record
    assert (
        get_published_output_record(
            session=mock_db_session,
            output_type=recipe_config.output.type,
            recipe_id=recipe_config.id,
        )
        is not None
    )

    mock_db_session.commit()

    # Overwrite the data, which should remove the publication order.
    publish.data_already_published(
        recipe_config=recipe_config,
        order_id=test_order_id,
        overwrite=True,
    )

    assert (
        get_published_output_record(
            session=mock_db_session,
            output_type=recipe_config.output.type,
            recipe_id=recipe_config.id,
        )
        is None
    )
