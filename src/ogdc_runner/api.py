"""API for interacting with the OGDC."""

from __future__ import annotations

from ogdc_runner.constants import TEMPORARY_OUTPUT_TTL
from ogdc_runner.exceptions import OgdcDataAlreadyPublished
from ogdc_runner.models.recipe_config import RecipeConfig
from ogdc_runner.publish import data_already_published
from ogdc_runner.service.orders import OrderId
from ogdc_runner.workflow.shell import make_and_submit_shell_workflow
from ogdc_runner.workflow.viz_workflow import make_and_submit_viz_workflow


def submit_ogdc_recipe(
    *,
    recipe_config: RecipeConfig,
    overwrite: bool,
    order_id: OrderId,
) -> str:
    """Submit an OGDC recipe for processing via argo workflows.

    Args:
        recipe_dir: Path to the recipe directory
        overwrite: Whether to overwrite existing published data
        order_id: OGDC Order ID associated with this recipe submission.

    Returns the name of the OGDC recipe submitted to Argo.
    """
    # Check if the user-submitted workflow has already been published
    if published_order := data_already_published(
        recipe_config=recipe_config,
        overwrite=overwrite,
        order_id=order_id,
    ):
        err_msg = (
            f"Data for recipe {recipe_config.id} have already been published"
            f" via order {published_order.id}"
        )

        if published_order.output_type == "temporary":
            expiration = published_order.updated_at + TEMPORARY_OUTPUT_TTL
            err_msg += f" (expires at approximately {expiration.isoformat()} UTC)"

        raise OgdcDataAlreadyPublished(err_msg)

    # Check if the recipe is a visualization workflow
    if recipe_config.workflow.type == "visualization":
        return make_and_submit_viz_workflow(
            recipe_config=recipe_config,
            order_id=order_id,
        )

    # We currently expect all other recipes to be "shell"
    return make_and_submit_shell_workflow(
        recipe_config=recipe_config,
        order_id=order_id,
    )
