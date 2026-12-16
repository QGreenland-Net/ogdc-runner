from __future__ import annotations

from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from ogdc_runner import __version__
from ogdc_runner.exceptions import OgdcDataAlreadyPublished
from ogdc_runner.service import auth_routes
from ogdc_runner.service.db import get_db_session
from ogdc_runner.service.main import app
from ogdc_runner.service.orders import OrderStatus, create_order, get_order


def test_version(mock_db_session):  # noqa: ARG001
    with TestClient(app) as client:
        response = client.get("/version")
        assert response.status_code == 200
        assert response.json() == {"ogdc_runner_version": __version__}


def test_create_new_order_records_orcid_from_claims(
    mock_db_session,  # noqa: ARG001
    test_shell_workflow_recipe_directory,
    monkeypatch,
):
    """Test that POSTing an order with a mocked auth claim correctly sets the username."""
    claims = {"orcid": "https://orcid.org/0000-0002-5510-0055", "scope": "ogdc:admin"}
    # Mock the logic that actually submits the recipe - we don't want to test that here.
    monkeypatch.setattr(auth_routes, "_submit_recipe", MagicMock())
    try:
        app.dependency_overrides[auth_routes.require_admin] = lambda: claims
        with TestClient(app) as client:
            response = client.post(
                "/orders",
                json={"recipe_path": str(test_shell_workflow_recipe_directory)},
                headers={"Authorization": "Bearer x"},
            )
            assert response.status_code == 201

            # assert the saved Order.username == orcid
            with get_db_session() as session:
                order = get_order(session=session, order_id=response.json()["order_id"])
                assert order.username == claims["orcid"]
    finally:
        # Ensure we clear the dependency overrides
        app.dependency_overrides.clear()


def test_create_new_order_async_with_submit_recipe_failure(
    mock_db_session,  # noqa: ARG001
    test_shell_workflow_recipe_directory,
    monkeypatch,
):
    """Assert that creating an order via POST on `/orders/` is async.

    Mocks `submit_ogdc_recipe` to raise an `OgdcDataAlreadyPublished`
    error. Asserts that the POST response is 201 (registered order) and then
    asserts that the db logged the error.
    """
    claims = {"orcid": "https://orcid.org/0000-0002-5510-0055", "scope": "ogdc:admin"}
    # Mock the logic that actually submits the recipe - we don't want to test that here.
    err_msg = "Data already published"
    monkeypatch.setattr(
        auth_routes,
        "submit_ogdc_recipe",
        MagicMock(side_effect=OgdcDataAlreadyPublished(err_msg)),
    )
    try:
        app.dependency_overrides[auth_routes.require_admin] = lambda: claims
        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.post(
                "/orders",
                json={"recipe_path": str(test_shell_workflow_recipe_directory)},
                headers={"Authorization": "Bearer x"},
            )
            assert response.status_code == 201

            # assert the saved Order.username == orcid
            with get_db_session() as session:
                order = get_order(session=session, order_id=response.json()["order_id"])
                assert order.username == claims["orcid"]
                assert order.status == OrderStatus.FAILED
                assert order.status_message == err_msg
    finally:
        # Ensure we clear the dependency overrides
        app.dependency_overrides.clear()


def test_get_order_details(
    mock_db_session,
    test_shell_workflow_recipe_directory,
    mock_init_db,  # noqa: ARG001
):
    test_order_id = create_order(
        session=mock_db_session,
        recipe_location=str(test_shell_workflow_recipe_directory),
    )
    with TestClient(app) as client:
        response = client.get(f"/orders/{test_order_id}")
        assert response.status_code == 200
        response_data = response.json()
        assert response_data["order_id"] == test_order_id


def test_get_order_details_not_found(
    mock_db_session,  # noqa: ARG001
):
    """Asserts that a 404 is returned when an order is not found for `/orders/{order_id}`."""
    with TestClient(app) as client:
        response = client.get("/orders/does-not-exist")
        assert response.status_code == 404
