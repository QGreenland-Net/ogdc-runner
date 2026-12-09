"""Module containing FastAPI routes requiring an access token."""

from __future__ import annotations

import datetime as dt
import os
from typing import Annotated, Any, cast

import pydantic
from dataone.auth import extract_orcid
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status
from fastapi.security import HTTPBearer
from loguru import logger

from ogdc_runner.api import submit_ogdc_recipe
from ogdc_runner.argo import get_recipe_workflows_for_order
from ogdc_runner.exceptions import OgdcOrderNotFound, OgdcOutputDataRetrievalError
from ogdc_runner.publish import get_temporary_output_data_url
from ogdc_runner.recipe import get_recipe_config, stage_ogdc_recipe
from ogdc_runner.service.auth import auth_client
from ogdc_runner.service.db import SessionDependency, get_db_session
from ogdc_runner.service.orders import (
    OrderId,
    OrderStatus,
    create_order,
    get_order,
    update_order_recipe_config,
    update_order_status,
)

bearer_schema = HTTPBearer(auto_error=False)

SCOPE_ADMIN = os.getenv("OGDC_SCOPE_ADMIN", "ogdc:admin")


require_admin = auth_client.require_scope(SCOPE_ADMIN)

orders_router = APIRouter(
    prefix="/orders",
    tags=["orders"],
    # Require that all routes in this module be authenticated via an access
    # token with appropriate scopes
    dependencies=[
        Depends(bearer_schema),
        Depends(require_admin),
    ],
)


class OrderSubmitRequest(pydantic.BaseModel):
    recipe_path: str
    overwrite: bool = False


class OrderSubmitResponse(pydantic.BaseModel):
    message: str
    order_id: str


def _submit_recipe(
    recipe_path: str,
    overwrite: bool,
    order_id: OrderId,
) -> None:
    """Submits the given recipe for execution and then cleans up the staged recipe."""
    try:
        with stage_ogdc_recipe(recipe_path) as staged_recipe_dir:
            # Get the recipe configuration
            recipe_config = get_recipe_config(staged_recipe_dir)
            # update the database with recipe_id and output type
            with get_db_session() as session:
                update_order_recipe_config(
                    session=session,
                    order_id=order_id,
                    recipe_config=recipe_config,
                )

            # Submit the recipe.
            submit_ogdc_recipe(
                recipe_config=recipe_config,
                overwrite=overwrite,
                order_id=order_id,
            )
            # Update the order with "RUNNING" status.
            with get_db_session() as session:
                update_order_status(
                    order_id=order_id,
                    order_status=OrderStatus.RUNNING,
                    session=session,
                )
    except Exception as e:
        # Get the order record and update it with "Failed" status.
        with get_db_session() as session:
            update_order_status(
                order_id=order_id,
                order_status=OrderStatus.FAILED,
                session=session,
                message=str(e),
            )
        raise e


@orders_router.post(
    "",
    response_model=OrderSubmitResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_new_order(
    payload: OrderSubmitRequest,
    background_tasks: BackgroundTasks,
    session: SessionDependency,
    claims: Annotated[dict[str, Any], Depends(require_admin)],
) -> OrderSubmitResponse:
    """Submit a recipe to OGDC for execution.

    Requires a valid auth token and scope.
    """
    try:
        order_id = create_order(
            session=session,
            recipe_location=payload.recipe_path,
            username=extract_orcid(claims),  # `None` in "open"-auth mode (local dev)
        )
        # Background task to run the recipe submission logic.
        background_tasks.add_task(
            _submit_recipe,
            recipe_path=payload.recipe_path,
            overwrite=payload.overwrite,
            order_id=order_id,
        )
        # return a generic success message immediately
        return OrderSubmitResponse(
            message="Recipe submission accepted.",
            order_id=order_id,
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to initiate submission: {e}.",
        ) from e


class OrderDetailResponse(pydantic.BaseModel):
    order_id: str
    status: OrderStatus
    status_message: str | None = None
    timestamp: dt.datetime = pydantic.Field(default_factory=dt.datetime.now)


@orders_router.get(
    "/{order_id}",
    response_model=OrderDetailResponse,
)
def get_order_details(
    order_id: str,
    session: SessionDependency,
) -> OrderDetailResponse:
    """Check an OGDC order status."""
    try:
        order = get_order(session=session, order_id=order_id)
        return OrderDetailResponse(
            order_id=order_id,
            status=order.status,
            status_message=order.status_message,
        )
    except OgdcOrderNotFound as e:
        raise HTTPException(
            status_code=404,
            detail=f"Order {order_id} was not found: {e}.",
        ) from e


class OrderOutputResponse(pydantic.BaseModel):
    data_url: str


@orders_router.get(
    "/{order_id}/output",
    response_model=OrderOutputResponse,
)
def get_order_output(order_id: str) -> OrderOutputResponse:
    """Get a signed `/storage` download link for the outputs of the given order.

    The link is minted by `ogdc_runner.storage_links.build_signed_url` and
    expires after `ogdc_runner.storage_links.LINK_TTL_SECONDS` seconds (2 hours).

    TODO: support other output types. This assumes a temporary output stored on
    Argo's artifact s3 storage.
    """
    try:
        order_id = cast(OrderId, order_id)
        recipe_workflows = get_recipe_workflows_for_order(order_id)
        if (
            recipe_workflows
            and len(recipe_workflows) == 1
            and recipe_workflows[0].metadata.name
        ):
            recipe_workflow_name = recipe_workflows[0].metadata.name
            s3_location = get_temporary_output_data_url(
                workflow_name=recipe_workflow_name
            )
        else:
            err_msg = f"Could not find matching workflow output for {order_id=}: {recipe_workflows=}"
            logger.error(err_msg)
            raise OgdcOutputDataRetrievalError(err_msg)
    except OgdcOutputDataRetrievalError as e:
        raise HTTPException(
            status_code=404,
            detail=f"The requested output for {order_id} was not found: {e}.",
        ) from e

    return OrderOutputResponse(data_url=s3_location)
