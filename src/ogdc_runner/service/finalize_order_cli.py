"""Module providing a CLI to finalize a given order.

This CLI is used by the exit handler of `OgdcRecipeWorkflow` to update the order
status and publication information after the recipe workflow has completed.
"""

from __future__ import annotations

import click

from ogdc_runner.service.db import get_db_session
from ogdc_runner.service.orders import OrderStatus, finalize_order


@click.command()
@click.option("--order-id", required=True, type=str)
@click.option("--workflow-status", required=True, type=str)
def finalize_order_cli(
    order_id: str,
    workflow_status: str,
) -> None:
    """CLI to finalize an order's status and publication information
    from an `OgdcRecipeWorkflow`'s exit handler."""

    try:
        order_status = OrderStatus(workflow_status)
    except ValueError:
        order_status = OrderStatus.UNKNOWN

    # TODO: this is a generic error message indicating that something went wrong
    # during recipe logic execution and that the user should e.g., check the
    # Argo dashboard/logs for details on the error. Ideally this message would
    # include information about what actually went wrong, but the workflow exit
    # handler that calls this doesn't have access to that information. We would
    # have to query Argo for the associated workflow(s) and extract error
    # message(s).
    # TO be addressed in: https://github.com/QGreenland-Net/ogdc-runner/issues/214
    message = None
    if order_status == OrderStatus.FAILED:
        message = "Order failed during recipe execution. See associated Argo Workflow logs for details."

    with get_db_session() as session:
        finalize_order(
            order_id=order_id,
            order_status=order_status,
            session=session,
            message=message,
        )


if __name__ == "__main__":
    finalize_order_cli()
