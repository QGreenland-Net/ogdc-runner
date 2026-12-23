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
    Env,
    NoneArchiveStrategy,
    Parameter,
    SecretEnv,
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
from ogdc_runner.constants import (
    DATAONE_CN_BASE_URL,
    DATAONE_MN_BASE_URL,
    DATAONE_SOURCE_MN_BASE_URL,
    DATAONE_SOURCE_VIEW_URL,
    DATAONE_TOKEN_SECRET_KEY,
    DATAONE_TOKEN_SECRET_NAME,
)
from ogdc_runner.exceptions import (
    OgdcInvalidRecipeConfig,
    OgdcMissingEnvvar,
    OgdcOutputDataRetrievalError,
    OgdcWorkflowExecutionError,
)
from ogdc_runner.models.recipe_config import (
    DataOneInput,
    DataOnePublishMode,
    DataOneRecipeOutput,
    PvcRecipeOutput,
    RecipeConfig,
    TemporaryRecipeOutput,
)
from ogdc_runner.service.orders import OrderId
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
    """Creates a container template that publishes final output data to DataONE.

    Depending on the output's `mode`, the outputs become a new dataset derived
    from the recipe's DataONE input, or a new version of an existing dataset.

    The DataONE token is read from the Kubernetes secret named by
    `DATAONE_TOKEN_SECRET_NAME`. Node URLs come from the `DATAONE_*` envvars
    where the workflow is built, and default to the test Arctic Data Center.
    """
    output = recipe_config.output
    if not isinstance(output, DataOneRecipeOutput):
        err_msg = f"Expected a DataONE output, got {type(output)}"
        raise TypeError(err_msg)

    dataone_inputs = [
        param for param in recipe_config.input.params if isinstance(param, DataOneInput)
    ]
    if output.mode == DataOnePublishMode.NEW and len(dataone_inputs) > 1:
        err_msg = (
            "A new DataONE dataset can cite one source dataset, but recipe "
            f"'{recipe_config.name}' has {len(dataone_inputs)} DataONE inputs."
        )
        raise OgdcInvalidRecipeConfig(err_msg)

    args = [
        "--config",
        output.model_dump_json(),
        "--recipe-name",
        recipe_config.name,
        "--input-dir",
        "/input_dir/",
    ]
    for param in dataone_inputs:
        args += ["--source-dataset", param.dataset_identifier]
        for obj in param.resolved_objects:
            args += ["--input-pid", obj["identifier"]]

    return Container(
        name="publish-data-",
        command=[".venv/bin/python", "-m", "ogdc_runner.dataone.publish_step"],
        args=args,
        inputs=[Artifact(name="input-dir", path="/input_dir/")],
        env=[
            SecretEnv(
                name="DATAONE_AUTH_TOKEN",
                secret_name=DATAONE_TOKEN_SECRET_NAME,
                secret_key=DATAONE_TOKEN_SECRET_KEY,
            ),
            Env(name="DATAONE_MN_BASE_URL", value=DATAONE_MN_BASE_URL),
            Env(name="DATAONE_CN_BASE_URL", value=DATAONE_CN_BASE_URL),
            Env(name="DATAONE_SOURCE_MN_BASE_URL", value=DATAONE_SOURCE_MN_BASE_URL),
            Env(name="DATAONE_SOURCE_VIEW_URL", value=DATAONE_SOURCE_VIEW_URL),
        ],
    )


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


def check_for_existing_pvc_published_data(
    *,
    order_id: OrderId,
    recipe_config: RecipeConfig,
) -> bool:
    """Execute argo workflow that checks if the given recipe has published data to PVC.

    Waits for the workflow to complete and returns `True` if data have already
    been published for the given recipe, otherwise `False`.
    """
    with OgdcWorkflow(
        order_id=order_id,
        name="check-published",
        entrypoint="steps",
        workflows_service=ARGO_WORKFLOW_SERVICE,
    ) as w:
        check_dir_template = Container(
            name="check-already-published",
            command=["sh", "-c"],
            # Check for the existence of the recipe-specific subpath. If it
            # exists, write out a file with "yes". Otherwise write out a file
            # with "no". This file becomes an argo parameter that we can check
            # later.
            args=[
                f'test -d /mnt/{recipe_config.id} && echo "yes" > /tmp/published.txt || echo "no" > /tmp/published.txt',
            ],
            outputs=[
                Parameter(
                    name="data-published",
                    value_from=models.ValueFrom(path="/tmp/published.txt"),
                ),
            ],
            volume_mounts=[
                models.VolumeMount(
                    name=OGDC_WORKFLOW_PVC.name,
                    mount_path="/mnt/",
                ),
            ],
        )

        with Steps(name="steps"):
            check_dir_template()

    # wait for the workflow to complete.
    workflow_name = submit_workflow(workflow=w)

    wait_for_workflow_completion(workflow_name)

    # If overwrite is not True, we need to check the result of the
    # `check-already-published` step to see if the data have been published or
    # not.
    # Check the result. Get an updated instance of the workflow, with the latest
    # states for all notdes. Then, iterate through the nodes and find the
    # template we define above ("check-already-published") and extract its
    # output parameter.
    completed_workflow = ARGO_WORKFLOW_SERVICE.get_workflow(name=workflow_name)
    result = None
    for node in completed_workflow.status.nodes.values():  # type: ignore[union-attr]
        if node.template_name == "check-already-published":
            result = node.outputs.parameters[0].value  # type: ignore[union-attr, index]
    if not result:
        err_msg = "Failed to check if data have been published"
        raise OgdcWorkflowExecutionError(err_msg)

    assert result in ("yes", "no")

    # Cleanup this workflow, it is no longer needed
    ARGO_WORKFLOW_SERVICE.delete_workflow(workflow_name)

    return result == "yes"


def check_for_existing_published_data(
    *,
    recipe_config: RecipeConfig,
    order_id: OrderId,
) -> bool:
    """Execute argo workflow that checks if the given recipe has published data.

    Returns `True` if data have already been published for the given recipe,
    otherwise `False`.
    """
    if recipe_config.output.type == "pvc":
        return check_for_existing_pvc_published_data(
            recipe_config=recipe_config, order_id=order_id
        )
    if recipe_config.output.type == "temporary":
        # TODO: implement check for temporary output status. This cannot be
        # derived from the recipe_config alone, because the temporary output
        # location uses a key that's based on the argo workflow name. We could
        # probably use `hera` to filter for a matching workflow based on the
        # `recipe_config.id`, and check its output, but this will be much easier
        # to implement once we track recipe executions in the database.
        # Will be addressed in: https://github.com/QGreenland-Net/ogdc-runner/issues/213
        logger.warning(
            f"Assuming temporary data are not published for '{recipe_config.name}'"
        )
        return False
    if recipe_config.output.type == "dataone":
        # Publishing to DataONE never overwrites: `update` mode adds a new
        # version, and `new` mode creates another dataset on each run.
        # TODO: detect a dataset already published by an earlier run of a
        # `new` mode recipe, so re-running doesn't create duplicates.
        logger.warning(
            f"Assuming DataONE data are not published for '{recipe_config.name}'"
        )
        return False
    err_msg = f"Checking publication status of {recipe_config.output.type} output type is not supported."  # type: ignore[unreachable]
    raise NotImplementedError(err_msg)


def data_already_published(
    *,
    recipe_config: RecipeConfig,
    order_id: OrderId,
    overwrite: bool,
) -> bool:
    """Check for the existence of published data for the given
    recipe and optionally remove it.

    If `overwrite=True`, this function will remove any existing published data
    for the provided recipe.

    Returns `True` if data have already been published for the given recipe,
    otherwise `False`.
    """
    if overwrite:
        if isinstance(recipe_config.output, DataOneRecipeOutput):
            logger.warning(
                f"Skipping overwrite cleanup for DataONE output recipe "
                f"'{recipe_config.name}': published DataONE data are never removed."
            )
            return False

        if isinstance(recipe_config.output, TemporaryRecipeOutput):
            logger.warning(
                f"Skipping overwrite cleanup for temporary output recipe '{recipe_config.name}'."
            )
            return False

        # If `overwrite` is True, remove the existing data and return `False`.
        remove_existing_published_data(
            recipe_config=recipe_config,
            order_id=order_id,
        )
        return False

    return check_for_existing_published_data(
        recipe_config=recipe_config,
        order_id=order_id,
    )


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
