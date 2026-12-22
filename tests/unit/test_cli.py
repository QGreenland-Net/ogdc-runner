"""Unit tests for the CLI."""

from __future__ import annotations

import json

import pytest
from click.testing import CliRunner

from ogdc_runner.__main__ import cli
from ogdc_runner.recipe import get_recipe_config
from ogdc_runner.service.finalize_order_cli import finalize_order_cli
from ogdc_runner.service.orders import (
    OrderStatus,
    create_order,
    get_order,
    update_order_recipe_config,
)
from ogdc_runner.service.published_outputs import get_published_output_record

TARGET_MODULE_FOR_MOCK = "ogdc_runner.__main__"


@pytest.fixture
def mock_cache_paths(tmp_path, monkeypatch):
    """Safely redirects token storage to a temporary folder during tests."""
    mock_dir = tmp_path / "ogdc"
    mock_file = mock_dir / "tokens.json"

    monkeypatch.setenv("TOKEN_CACHE_FILE", str(mock_file))
    return mock_file


def test_help():
    """Tests that the CLI's `--help` works."""
    runner = CliRunner()
    result = runner.invoke(cli, ["--help"])
    assert result.exit_code == 0


def test_set_token_with_explicit_flags(mock_cache_paths):
    """Tests setting tokens using the --access and --refresh flags."""
    runner = CliRunner()
    result = runner.invoke(
        cli,
        ["set-token", "--access", "dummy_access_123", "--refresh", "dummy_refresh_456"],
    )

    assert result.exit_code == 0
    assert "OGDC tokens updated successfully." in result.output

    # Verify the file was created and contains the correct data
    assert mock_cache_paths.exists()
    with mock_cache_paths.open("r") as f:
        saved_data = json.load(f)

    assert saved_data["access_token"] == "dummy_access_123"
    assert saved_data["refresh_token"] == "dummy_refresh_456"


def test_set_token_with_json_string(mock_cache_paths):
    """Tests setting tokens using a raw JSON payload."""
    runner = CliRunner()
    json_payload = (
        '{"message":"Success","token":{"access_token":"access.token.text",'
        '"refresh_token":"refresh.token.text"}}'
    )

    result = runner.invoke(cli, ["set-token", "--json-str", json_payload])

    assert result.exit_code == 0

    with mock_cache_paths.open("r") as f:
        saved_data = json.load(f)

    assert saved_data["access_token"] == "access.token.text"
    assert saved_data["refresh_token"] == "refresh.token.text"


def test_set_token_missing_all_arguments(mock_cache_paths):
    """Tests that the command fails cleanly if no tokens are provided."""
    runner = CliRunner()
    result = runner.invoke(cli, ["set-token"])

    # Since we raised click.UsageError, Click exits with code 2
    assert result.exit_code == 2
    assert "At least one of 'access', 'refresh'," in result.output

    # Ensure no file was mistakenly created
    assert not mock_cache_paths.exists()


def test_finalize_order_cli_success(
    mock_db_session,
    test_shell_workflow_recipe_directory,
    mock_init_db,  # noqa: ARG001
):
    """Test that the `finalize_order_cli` works as expected with a successful recipe
    execution."""
    recipe_config = get_recipe_config(test_shell_workflow_recipe_directory)
    # Create a test order and assert the status is "Submitted"
    test_order_id = create_order(
        session=mock_db_session,
        recipe_location="/foo/",
    )
    order = get_order(
        session=mock_db_session,
        order_id=test_order_id,
    )
    update_order_recipe_config(
        session=mock_db_session,
        recipe_config=recipe_config,
        order_id=test_order_id,
    )
    assert order.status == OrderStatus.SUBMITTED

    # Use the CLI to update the status to "Succeeded"
    runner = CliRunner()
    result = runner.invoke(
        finalize_order_cli,
        [
            "--order-id",
            test_order_id,
            "--workflow-status",
            OrderStatus.SUCCEEDED,
        ],
    )
    assert result.exit_code == 0

    # Assert that the new order status is "Succeeded"
    mock_db_session.expire_all()
    order = get_order(
        session=mock_db_session,
        order_id=test_order_id,
    )
    assert order.status == OrderStatus.SUCCEEDED

    # Assert that a publication record exists.
    published_output_record = get_published_output_record(
        session=mock_db_session,
        recipe_id=recipe_config.id,
        output_type=recipe_config.output.type,
    )

    assert published_output_record is not None
    assert published_output_record.recipe_id == recipe_config.id
    assert published_output_record.output_type == recipe_config.output.type


def test_finalize_order_cli_failure(
    mock_db_session,
    test_shell_workflow_recipe_directory,
    mock_init_db,  # noqa: ARG001
):
    """Test that the `finalize_order_cli` works as expected with a failed recipe
    execution."""
    recipe_config = get_recipe_config(test_shell_workflow_recipe_directory)

    # Create a test order and assert the status is "Submitted"
    test_order_id = create_order(
        session=mock_db_session,
        recipe_location="/foo/",
    )
    order = get_order(
        session=mock_db_session,
        order_id=test_order_id,
    )
    update_order_recipe_config(
        session=mock_db_session,
        recipe_config=recipe_config,
        order_id=test_order_id,
    )
    assert order.status == OrderStatus.SUBMITTED

    # Use the CLI to update the status to "Failed"
    runner = CliRunner()
    result = runner.invoke(
        finalize_order_cli,
        [
            "--order-id",
            test_order_id,
            "--workflow-status",
            OrderStatus.FAILED,
        ],
    )
    assert result.exit_code == 0

    # Assert that the new order status is "Failed"
    mock_db_session.expire_all()
    order = get_order(
        session=mock_db_session,
        order_id=test_order_id,
    )
    assert order.status == OrderStatus.FAILED
    assert order.status_message
    assert "Order failed during recipe execution" in order.status_message

    # Assert that no resulting publication record exists
    published_output_record = get_published_output_record(
        session=mock_db_session,
        recipe_id=recipe_config.id,
        output_type=recipe_config.output.type,
    )

    assert published_output_record is None
