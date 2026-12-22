"""Code for interacting with and publishing outputs of OGDC recipes"""

from __future__ import annotations

import os
import shlex
from functools import cache

import boto3
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError
from hera.workflows import (
    Artifact,
    Container,
    NoneArchiveStrategy,
    Steps,
    models,
)
from loguru import logger

from ogdc_runner.argo import (
    ARGO_WORKFLOW_SERVICE,
    OGDC_WORKFLOW_PVC,
    OgdcWorkflow,
    submit_workflow,
    wait_for_workflow_completion,
)
from ogdc_runner.exceptions import (
    OgdcMissingEnvvar,
    OgdcOutputDataRetrievalError,
)
from ogdc_runner.models.recipe_config import (
    DataOneRecipeOutput,
    PvcRecipeOutput,
    RecipeConfig,
    TemporaryRecipeOutput,
)
from ogdc_runner.service.db import get_db_session
from ogdc_runner.service.orders import OrderId
from ogdc_runner.service.published_outputs import (
    PublishedOutput,
    get_published_output_record,
    remove_published_output_record,
)
from ogdc_runner.storage_links import build_signed_url


def _publish_template_for_pvc(
    *,
    recipe_config: RecipeConfig,
) -> Container:
    """Creates a container template that will move final output data into the
    OGDC data storage volume under a subpath named for the recipe_id.

    Args:
        recipe_id: Recipe identifier

    Returns:
        Container template
    """
    # Create the recipe directory from inside the container
    output_dir = shlex.quote(f"/mnt/workflow/{recipe_config.id}")
    command = f"mkdir -p {output_dir} && rsync --progress /input_dir/* {output_dir}/"
    volume_mounts = [
        models.VolumeMount(
            name=OGDC_WORKFLOW_PVC.name,
            mount_path="/mnt/workflow",
        )
    ]
    inputs = [Artifact(name="input-dir", path="/input_dir/")]

    return Container(
        name="publish-data-",
        command=["sh", "-c"],
        args=[command],
        inputs=inputs,
        volume_mounts=volume_mounts,
    )


def _publish_template_for_temporary_output(
    *,
    recipe_config: RecipeConfig,
) -> Container:
    """Creates a container template that will zip final output data and store
    the output as an artifact in s3."""
    output_filepath = f"/output_dir/{recipe_config.id}.zip"
    template = Container(
        name="publish-data-",
        command=["sh", "-c"],
        args=[
            f"mkdir -p /output_dir/ && cd /input_dir/ && zip -r {output_filepath} ./*",
        ],
        inputs=[Artifact(name="input-dir", path="/input_dir/")],
        outputs=[
            Artifact(
                name="published_zip",
                path=output_filepath,
                archive=NoneArchiveStrategy(),
            )
        ],
    )

    return template


def _publish_template_for_dataone(
    *,
    recipe_config: RecipeConfig,
) -> Container:
    """Creates a container template that will zip final output data and store
    the output as an artifact in dataone."""
    err = "Publishing recipe outputs to DataONE is not implemented."
    raise NotImplementedError(err)


def make_publish_template(
    *,
    recipe_config: RecipeConfig,
) -> Container:
    """Creates a container template that will publish final output data."""
    if isinstance(recipe_config.output, PvcRecipeOutput):
        return _publish_template_for_pvc(recipe_config=recipe_config)
    if isinstance(recipe_config.output, TemporaryRecipeOutput):
        return _publish_template_for_temporary_output(recipe_config=recipe_config)
    if isinstance(recipe_config.output, DataOneRecipeOutput):
        return _publish_template_for_dataone(recipe_config=recipe_config)
    err_msg = f"{type(recipe_config.output)} is not a recognized publication method."  # type: ignore[unreachable]
    raise NotImplementedError(err_msg)


def remove_existing_published_data(
    *,
    order_id: OrderId,
    recipe_config: RecipeConfig,
) -> None:
    """Executes an argo workflow that removes published data for a recipe if it
    exists."""
    with OgdcWorkflow(
        order_id=order_id,
        name="remove-existing-data",
        entrypoint="steps",
    ) as w:
        overwrite_template = Container(
            name="overwrite-already-published-",
            command=["sh", "-c"],
            args=[
                f"rm -rf /mnt/{recipe_config.id}",
            ],
            volume_mounts=[
                models.VolumeMount(
                    name=OGDC_WORKFLOW_PVC.name,
                    mount_path="/mnt/",
                ),
            ],
        )

        with Steps(name="steps"):
            overwrite_template()

    # wait for the workflow to complete. This is necessary so that reprocessing
    # doesn't begin before this cleanup finishes.
    workflow_name = submit_workflow(workflow=w)
    wait_for_workflow_completion(workflow_name)


def check_for_existing_published_output(
    *,
    recipe_config: RecipeConfig,
) -> PublishedOutput | None:
    """Check the database for publications that are already active for the given recipe.

    Returns a session-detached `PublishedOutput` object if data have already been
    published for the given recipe, otherwise `None`.
    """
    # Query the database to find out if a given recipe has already been published.
    with get_db_session() as session:
        published_output = get_published_output_record(
            session=session,
            recipe_id=recipe_config.id,
            output_type=recipe_config.output.type,
        )

        return published_output


def data_already_published(
    *,
    recipe_config: RecipeConfig,
    order_id: OrderId,
    overwrite: bool,
) -> PublishedOutput | None:
    """Check for the existence of published data for the given
    recipe and optionally remove it.

    If `overwrite=True`, this function will always return `None` so submissions
    can proceed. For recipes with a PVC output type, the data are removed and
    the publication record deleted. Temporary outputs are left to be updated by
    the next successful order completion.

    If `overwrite=False`, returns a `PublishedOutput` object if data have
    already been published for the given recipe.
    """
    if overwrite:
        if isinstance(recipe_config.output, TemporaryRecipeOutput):
            logger.warning(
                f"Skipping overwrite cleanup for temporary output recipe '{recipe_config.name}'."
            )
            return None

        # Now remove the existing data
        remove_existing_published_data(
            recipe_config=recipe_config,
            order_id=order_id,
        )

        # Cleanup the publication record after successful cleanup of published
        # data.
        with get_db_session() as session:
            remove_published_output_record(
                session=session,
                output_type=recipe_config.output.type,
                recipe_id=recipe_config.id,
            )

        return None

    published_output = check_for_existing_published_output(
        recipe_config=recipe_config,
    )

    return published_output


def get_s3_bucket() -> str:
    """Return the bucket holding argo artifacts and temporary outputs."""
    return os.environ.get("S3_BUCKET", "argo-workflows")


@cache
def get_s3_client() -> BaseClient:
    """Return an S3 client configured from the `S3_*` environment variables."""
    s3_secret_access_key_id = os.environ.get("S3_SECRET_KEY_ID")
    s3_secret_access_key = os.environ.get("S3_SECRET_KEY_KEY")
    s3_endpoint_url = os.environ.get("S3_ENDPOINT_URL")
    required = {
        "S3_SECRET_KEY_ID": s3_secret_access_key_id,
        "S3_SECRET_KEY_KEY": s3_secret_access_key,
        "S3_ENDPOINT_URL": s3_endpoint_url,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        err_msg = f"Missing required environment variable(s): {', '.join(missing)}."
        raise OgdcMissingEnvvar(err_msg)

    return boto3.client(
        service_name="s3",
        endpoint_url=s3_endpoint_url,
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        aws_access_key_id=s3_secret_access_key_id,
        aws_secret_access_key=s3_secret_access_key,
        config=Config(
            s3={"addressing_style": os.environ.get("S3_ADDRESSING_STYLE", "path")},
            signature_version="s3v4",
        ),
    )


def _check_s3_key_object_exists(s3_key: str) -> bool:
    """Checks if the object given by the s3 key exists.

    Returns `True` if the object exists, otherwise raises an
    OgdcOutputDataRetrievalError.
    """
    s3_client = get_s3_client()
    try:
        response = s3_client.head_object(Bucket=get_s3_bucket(), Key=s3_key)
        logger.info(
            f"Found object with key {s3_key}. Size: {response.get('ContentLength')}."
        )
        return True
    except ClientError as e:
        err_msg = f"Failed to find s3 object {s3_key}: {e}"
        raise OgdcOutputDataRetrievalError(err_msg) from e


def get_temporary_output_data_url(*, workflow_name: str) -> str:
    """Return the s3 URL for the temporary published output.

    Raises an `OgdcOutputDataRetrievalError` if the published output is not found.
    """
    completed_workflow = ARGO_WORKFLOW_SERVICE.get_workflow(name=workflow_name)
    for node in completed_workflow.status.nodes.values():  # type: ignore[union-attr]
        if node.outputs and node.outputs.artifacts:
            for artifact in node.outputs.artifacts:
                # There is only one expected `published_zip`.
                if artifact.name == "published_zip":
                    s3_key = artifact.s3.key  # type: ignore[union-attr]
                    assert s3_key is not None
                    s3_key = str(s3_key)
                    _check_s3_key_object_exists(s3_key)
                    s3_url = build_signed_url(s3_key)
                    return s3_url

    err_msg = "Failed to find an output s3 location from workflow."
    raise OgdcOutputDataRetrievalError(err_msg)
