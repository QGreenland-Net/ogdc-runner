from __future__ import annotations

import datetime as dt

import pytest

from ogdc_runner.exceptions import (
    OgdcDataAlreadyPublished,
)
from ogdc_runner.recipe import get_recipe_config
from ogdc_runner.service.auth_routes import _submit_recipe
from ogdc_runner.service.orders import OrderStatus, create_order, get_order
from ogdc_runner.service.published_outputs import (
    PublishedOutput,
    get_published_output_record,
    record_published_output,
)


def test__submit_recipe_with_already_published_data_sets_failed_message(
    mock_db_session,
    test_shell_workflow_recipe_directory,
    mock_init_db,  # noqa: ARG001
):
    """Test that `_submit_recipe` updates the db status when data for the recipe are already published."""
    recipe_config = get_recipe_config(
        recipe_directory=test_shell_workflow_recipe_directory
    )

    successful_order_id = "an_existing_order_id"
    # Create a pre-existing published record for this recipe.
    record_published_output(
        session=mock_db_session,
        order_id=successful_order_id,
        output_type=recipe_config.output.type,
        recipe_id=recipe_config.id,
    )

    # Now create a new order that would re-submit the already-published recipe.
    this_order_id = create_order(
        session=mock_db_session,
        recipe_location=str(test_shell_workflow_recipe_directory),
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


def test_record_published_output(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    def _make_and_return_published_order(order_id) -> PublishedOutput | None:
        record_published_output(
            session=mock_db_session,
            order_id=order_id,
            output_type="pvc",
            recipe_id="recipe",
        )
        mock_db_session.commit()

        published_output = get_published_output_record(
            session=mock_db_session,
            recipe_id="recipe",
            output_type="pvc",
        )

        return published_output

    # Create a published record and assert we can get it back
    published_output = _make_and_return_published_order("order1")
    assert published_output
    assert published_output.recipe_id == "recipe"
    assert published_output.output_type == "pvc"
    assert published_output.order_id == "order1"
    first_published_at = published_output.published_at

    # Now update that order and assert the update is applied
    new_published_output = _make_and_return_published_order("order2")
    assert new_published_output
    assert new_published_output.recipe_id == "recipe"
    assert new_published_output.output_type == "pvc"
    assert new_published_output.order_id == "order2"
    assert new_published_output.published_at > first_published_at


def test_get_published_output_record_temporary_outputs(
    mock_db_session,
    mock_init_db,  # noqa: ARG001
):
    """Test that `get_published_output_record` works as expected with temporary outputs
    that expire."""
    recipe_id = "foo"
    output_type = "temporary"
    # First, create a temporary published output that expired 10 days ago and
    # assert that it is not returned.
    mock_db_session.merge(
        PublishedOutput(
            recipe_id=recipe_id,
            output_type=output_type,
            expires_at=dt.datetime.now(dt.UTC) - dt.timedelta(days=10),
        )
    )
    mock_db_session.commit()

    published_output = get_published_output_record(
        session=mock_db_session,
        recipe_id=recipe_id,
        output_type=output_type,
    )

    assert published_output is None

    # then, create a temporary published output that expires in 10 days and
    # assert that it is returned.
    mock_db_session.merge(
        PublishedOutput(
            recipe_id=recipe_id,
            output_type=output_type,
            expires_at=dt.datetime.now(dt.UTC) + dt.timedelta(days=10),
        )
    )
    mock_db_session.commit()

    published_output = get_published_output_record(
        session=mock_db_session,
        recipe_id=recipe_id,
        output_type=output_type,
    )

    assert published_output
    assert published_output.recipe_id == recipe_id
    assert published_output.output_type == output_type
