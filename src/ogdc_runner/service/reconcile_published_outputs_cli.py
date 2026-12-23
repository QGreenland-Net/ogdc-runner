"""Reconcile published PVC outputs with the database.

This CLI is used to add recipe outputs saved to PVC to the database's
`published_output` table. Intended for use when recipe outputs were saved to PVC
before the `published_output` table was created and is therefore primarily a
one-off.
"""

from __future__ import annotations

import datetime as dt

import click
from hera.workflows import (
    Container,
    Parameter,
    Steps,
    Workflow,
    models,
)
from loguru import logger
from sqlmodel import Session

from ogdc_runner.argo import (
    ARGO_WORKFLOW_SERVICE,
    OGDC_WORKFLOW_PVC,
    submit_workflow,
    wait_for_workflow_completion,
)
from ogdc_runner.exceptions import OgdcWorkflowExecutionError
from ogdc_runner.service.db import get_db_session
from ogdc_runner.service.published_outputs import PublishedOutput


def list_existing_pvc_published_outputs() -> dict[str, dt.datetime]:
    """Run an argo workflow that lists contents of the recipe outputs mount.

    Returns a dict with keys representing dirs and `dt.datetime` representing
    the modification time for each dir.
    """
    list_script = (
        "for d in /mnt/*/; do "
        'if [ -d "$d" ]; then echo "$(basename "$d") $(stat -c %Y "$d")"; fi; '
        "done > /tmp/dirs.txt"
    )
    pvc_template_name = "list-published-pvc"
    with Workflow(
        generate_name=f"{pvc_template_name}-",
        entrypoint="steps",
        workflows_service=ARGO_WORKFLOW_SERVICE,
    ) as w:
        check_dir_template = Container(
            name=pvc_template_name,
            command=["sh", "-c"],
            args=[list_script],
            outputs=[
                Parameter(
                    name="pvc-dirs",
                    value_from=models.ValueFrom(path="/tmp/dirs.txt"),
                ),
            ],
            volume_mounts=[
                models.VolumeMount(
                    name=OGDC_WORKFLOW_PVC.name,
                    mount_path="/mnt/",
                    read_only=True,
                ),
            ],
        )

        with Steps(name="steps"):
            check_dir_template()

    # wait for the workflow to complete.
    workflow_name = submit_workflow(workflow=w)

    try:
        wait_for_workflow_completion(workflow_name)
        completed_workflow = ARGO_WORKFLOW_SERVICE.get_workflow(name=workflow_name)
        result = next(
            (
                p.value
                for node in completed_workflow.status.nodes.values()  # type: ignore[union-attr]
                if node.template_name == pvc_template_name
                for p in node.outputs.parameters  # type: ignore[union-attr]
                if p.name == "pvc-dirs"
            ),
            None,
        )
        if result is None:
            err_msg = "Failed to check PVC"
            raise OgdcWorkflowExecutionError(err_msg)
    finally:
        # Cleanup this workflow, it is no longer needed
        ARGO_WORKFLOW_SERVICE.delete_workflow(workflow_name)

    found = {
        name: dt.datetime.fromtimestamp(int(ts), dt.UTC)
        for name, ts in (line.rsplit(" ", 1) for line in result.splitlines())
    }

    return found


def make_published_output_records(
    *,
    session: Session,
    found: dict[str, dt.datetime],
) -> list[PublishedOutput]:
    """Return a list of `PublishedOuput` records from `found` that are not already in the database."""
    to_add = []
    for recipe_id, mtime in sorted(found.items()):
        if session.get(PublishedOutput, (recipe_id, "pvc")) is not None:
            continue  # add-only: never touch existing rows
        to_add.append(
            PublishedOutput(
                recipe_id=recipe_id,
                output_type="pvc",
                order_id=None,
                published_at=mtime,
                expires_at=None,
            )
        )
    return to_add


def add_found_published_outputs(
    *,
    apply_to_db: bool,
    found: dict[str, dt.datetime],
) -> None:
    """Add found published outputs to the database if they are not already
    present and `apply_to_db` is True.
    """
    with get_db_session() as session:
        records = make_published_output_records(session=session, found=found)
        for record in records:
            logger.info(
                f"{'ADD' if apply_to_db else 'would add'}: {record.recipe_id} (mtime {record.published_at})"
            )
        if apply_to_db:
            session.add_all(records)
            session.commit()


def reconcile_published_outputs(
    *,
    apply_to_db: bool,
    exclude: tuple[str, ...],
) -> None:
    found = {
        k: v
        for k, v in list_existing_pvc_published_outputs().items()
        if k not in exclude
    }
    if not found:
        err_msg = "PVC listing is empty after exclusions; refusing to continue."
        raise ValueError(err_msg)
    add_found_published_outputs(
        found=found,
        apply_to_db=apply_to_db,
    )


@click.command()
@click.option(
    "--apply-to-db",
    is_flag=True,
    help="Insert rows and commit to DB. Default is dry-run.",
)
@click.option(
    "--exclude",
    multiple=True,
    help="Directory names to ignore. Must be exact - does not support wildcards.",
)
def reconcile_published_outputs_cli(
    apply_to_db: bool,
    exclude: tuple[str, ...],
) -> None:
    """Reconcile published outputs in the database with what is found on the OGDC_WORKFLOW_PVC.

    Directories found in the OGDC_WORKFLOW_PVC that are not excluded are assumed
    to be recipe execution outputs. The name of the directory is assumed to be
    the `recipe_id`.

    Matching directories will be added to the `published_output` table as a
    record of their publication if `apply_to_db` is True.
    """
    reconcile_published_outputs(apply_to_db=apply_to_db, exclude=exclude)


if __name__ == "__main__":
    reconcile_published_outputs_cli()
