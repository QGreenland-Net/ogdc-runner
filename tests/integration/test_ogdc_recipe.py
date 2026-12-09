from __future__ import annotations

from pathlib import Path

import pytest

from ogdc_runner.api import submit_ogdc_recipe
from ogdc_runner.argo import (
    get_recipe_workflows_for_order,
    get_workflows_for_order,
    wait_for_workflow_completion,
)
from ogdc_runner.exceptions import OgdcDataAlreadyPublished, OgdcInvalidRecipeDir
from ogdc_runner.recipe import get_recipe_config


def test_get_recipe_config_with_invalid_dir(tmp_path):
    """Test submitting a recipe from a non-existent directory raises an error."""
    with pytest.raises(OgdcInvalidRecipeDir):
        get_recipe_config(Path(tmp_path / "nonexistent"))


def test_submit_ogdc_recipe(test_shell_workflow_recipe_directory, test_order_id):
    """Test that an ogdc recipe can be submitted and executed successfully.

    Also tests that `get_workflows_for_order` and `get_recipe_workflows_for_order`.
    """

    # Note: `overwrite` is set here to ensure that outputs from a previous test
    # run are overwritten. This is not ideal. Tests that create data should
    # cleanup after themselves.
    wf_name = submit_ogdc_recipe(
        recipe_config=get_recipe_config(test_shell_workflow_recipe_directory),
        overwrite=True,
        order_id=test_order_id,
    )
    wait_for_workflow_completion(wf_name)

    workflows = get_workflows_for_order(order_id=test_order_id)
    # We expect two workflows to have executed: the `overwrite` publication
    # workflow and the recipe workflow itself.
    assert len(workflows) == 2
    for workflow in workflows:
        assert workflow.metadata.labels
        assert workflow.metadata.labels.get("ogdc/order_id") == test_order_id

    # Test that `get_recipe_workflows_for_order` gets the one recipe workflow we expect.
    recipe_workflows = get_recipe_workflows_for_order(order_id=test_order_id)

    assert len(recipe_workflows) == 1
    assert recipe_workflows[0].metadata.labels
    assert recipe_workflows[0].metadata.labels.get("ogdc/order_id") == test_order_id
    assert recipe_workflows[0].metadata.labels.get("ogdc/recipe-workflow") == "true"


@pytest.mark.order(after="test_submit_ogdc_recipe")
def test_submit_ogdc_recipe_fails_already_published(
    test_shell_workflow_recipe_directory,
    test_order_id,
):
    """Test that the ogdc recipe has been published and an exception is raised
    on re-submission (without overwrite option)."""
    with pytest.raises(OgdcDataAlreadyPublished):
        submit_ogdc_recipe(
            recipe_config=get_recipe_config(test_shell_workflow_recipe_directory),
            overwrite=False,
            order_id=test_order_id,
        )
