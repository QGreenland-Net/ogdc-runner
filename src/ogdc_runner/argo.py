from __future__ import annotations

import json
import os
import time
from collections.abc import Generator
from contextlib import contextmanager
from hashlib import sha256
from typing import Any

import hera.workflows.models as workflow_models
from hera.shared import global_config
from hera.workflows import (
    ConfigMapEnv,
    Container,
    SecretEnv,
    Workflow,
    WorkflowsService,
    models,
)
from loguru import logger

from ogdc_runner.constants import TEMPORARY_OUTPUT_TTL
from ogdc_runner.exceptions import OgdcInvalidRecipeConfig, OgdcWorkflowExecutionError
from ogdc_runner.models.recipe_config import PvcMountInput, RecipeConfig
from ogdc_runner.service.orders import OrderId

# Kubernetes names must be no more than 63 characters.
# Argo appends a 5-character random suffix to generate_name, so we reserve space for it.
KUBERNETES_NAME_MAX_LENGTH = 63
ARGO_GENERATED_SUFFIX_LENGTH = 5


def _env_bool(name: str, default: bool) -> bool:
    """Parse a Helm-rendered boolean environment variable."""
    return os.environ.get(name, str(default)).lower() == "true"


def make_generate_name(*, identifier: str, suffix: str = "") -> str:
    """Create a workflow generate_name, truncating recipe_id if necessary.

    Kubernetes names must be no more than 63 characters. Argo appends a 5-character
    random suffix to generate_name to create the final workflow name. This function
    truncates the recipe_id as needed to ensure the final name stays within the limit.

    Args:
        identifier: The workflow identifier to use as the base name (e.g.,
                    `recipe_id` or `order_id`)
        suffix: The suffix to append (e.g., "remove-existing-data")

    Returns:
        A generate_name string that will produce a valid Kubernetes name
    """
    # Reserve space for Argo's generated suffix
    max_generate_name_length = KUBERNETES_NAME_MAX_LENGTH - ARGO_GENERATED_SUFFIX_LENGTH
    max_id_length = max_generate_name_length - len(suffix)
    truncated_id = identifier[:max_id_length]
    if suffix:
        return f"{truncated_id}-{suffix}-"
    return truncated_id


OGDC_WORKFLOW_PVC_CLAIM_NAME = os.environ.get(
    "OGDC_WORKFLOW_PVC_NAME", "cephfs-qgnet-ogdc-workflow-pvc"
)

OGDC_WORKFLOW_PVC = models.Volume(
    name="workflow-volume",
    persistent_volume_claim=models.PersistentVolumeClaimVolumeSource(
        claim_name=OGDC_WORKFLOW_PVC_CLAIM_NAME,
    ),
)


def _is_workflow_pvc_claim(claim_name: str) -> bool:
    return claim_name == OGDC_WORKFLOW_PVC_CLAIM_NAME


def _input_pvc_volume_name(claim_name: str) -> str:
    """Deterministic, k8s-safe volume name for an input PVC."""
    if _is_workflow_pvc_claim(claim_name):
        return OGDC_WORKFLOW_PVC.name
    volume_name = f"input-pvc-{claim_name}"
    if len(volume_name) <= KUBERNETES_NAME_MAX_LENGTH:
        return volume_name

    digest = sha256(claim_name.encode("utf-8")).hexdigest()[:10]
    prefix_len = KUBERNETES_NAME_MAX_LENGTH - len("input-pvc-") - len(digest) - 1
    claim_prefix = claim_name[:prefix_len].rstrip("-")
    return f"input-pvc-{claim_prefix}-{digest}"


def make_input_pvc_volume(claim_name: str) -> models.Volume:
    """Build an Argo Volume referencing a user-provided input PVC."""
    return models.Volume(
        name=_input_pvc_volume_name(claim_name),
        persistent_volume_claim=models.PersistentVolumeClaimVolumeSource(
            claim_name=claim_name,
            read_only=True,
        ),
    )


def make_input_pvc_volume_mount(pvc_input: PvcMountInput) -> models.VolumeMount:
    """Build a read-only VolumeMount for an input PVC at `/mnt/data/{claim_name}`."""
    return models.VolumeMount(
        name=_input_pvc_volume_name(pvc_input.claim_name),
        mount_path=pvc_input.mount_path,
        read_only=True,
    )


def _get_pvc_inputs(recipe_config: RecipeConfig) -> list[PvcMountInput]:
    return [p for p in recipe_config.input.params if isinstance(p, PvcMountInput)]


def get_allowed_input_pvc_claims(
    raw_allowlist: str | None = None,
) -> set[str]:
    """Parse configured input PVC claim names from OGDC_ALLOWED_INPUT_PVCS."""
    if raw_allowlist is None:
        raw_allowlist = os.environ.get("OGDC_ALLOWED_INPUT_PVCS", "[]")

    if not raw_allowlist.strip():
        raw_allowlist = "[]"

    try:
        allowlist = json.loads(raw_allowlist)
    except json.JSONDecodeError as e:
        msg = "OGDC_ALLOWED_INPUT_PVCS must be a JSON array"
        raise OgdcInvalidRecipeConfig(msg) from e

    if not isinstance(allowlist, list):
        msg = "OGDC_ALLOWED_INPUT_PVCS must be a JSON array"
        raise OgdcInvalidRecipeConfig(msg)

    claim_names: set[str] = set()
    for item in allowlist:
        claim_name: Any
        if isinstance(item, str):
            claim_name = item
        elif isinstance(item, dict):
            claim_name = item.get("claimName") or item.get("claim_name")
        else:
            msg = (
                "OGDC_ALLOWED_INPUT_PVCS entries must be strings or objects with "
                "claimName"
            )
            raise OgdcInvalidRecipeConfig(msg)

        if not isinstance(claim_name, str) or not claim_name:
            msg = "OGDC_ALLOWED_INPUT_PVCS entries must include a non-empty claimName"
            raise OgdcInvalidRecipeConfig(msg)

        claim_names.add(claim_name)

    claim_names.add(OGDC_WORKFLOW_PVC_CLAIM_NAME)
    return claim_names


def validate_recipe_input_pvcs_allowed(recipe_config: RecipeConfig) -> None:
    """Reject recipe input PVC claims not configured by the deployment."""
    requested_claims = {pvc.claim_name for pvc in _get_pvc_inputs(recipe_config)}
    if not requested_claims:
        return

    allowed_claims = get_allowed_input_pvc_claims()
    rejected_claims = sorted(requested_claims - allowed_claims)
    if rejected_claims:
        msg = (
            "Recipe references input PVC claim(s) that are not configured in "
            f"OGDC_ALLOWED_INPUT_PVCS: {', '.join(rejected_claims)}. "
            "Ask an operator to add approved claims to the Helm "
            "ogdc_input_pvcs value."
        )
        raise OgdcInvalidRecipeConfig(msg)


def get_input_pvc_volumes(recipe_config: RecipeConfig) -> list[models.Volume]:
    """Return Argo Volumes for every PVC input referenced by the recipe.

    Deduplicates by claim_name so the same PVC referenced twice yields one volume.
    """
    seen: set[str] = set()
    volumes: list[models.Volume] = []
    for pvc in _get_pvc_inputs(recipe_config):
        if pvc.claim_name in seen:
            continue
        seen.add(pvc.claim_name)
        if _is_workflow_pvc_claim(pvc.claim_name):
            continue
        volumes.append(make_input_pvc_volume(pvc.claim_name))
    return volumes


def get_input_pvc_volume_mounts(
    recipe_config: RecipeConfig,
) -> list[models.VolumeMount]:
    """Return read-only VolumeMounts for every PVC input referenced by the recipe."""
    seen: set[str] = set()
    mounts: list[models.VolumeMount] = []
    for pvc in _get_pvc_inputs(recipe_config):
        if pvc.claim_name in seen:
            continue
        seen.add(pvc.claim_name)
        mounts.append(make_input_pvc_volume_mount(pvc))
    return mounts


class ArgoConfig:
    """Configuration for Argo workflows."""

    def __init__(
        self,
        namespace: str,
        service_account_name: str,
        workflows_service_url: str,
        runner_image: str,
        runner_image_tag: str,
        image_pull_policy: str,
        workflow_retry_strategy: models.RetryStrategy | None,
    ):
        self.namespace = namespace
        self.service_account_name = service_account_name
        self.workflows_service_url = workflows_service_url
        self.runner_image = runner_image
        self.runner_image_tag = runner_image_tag
        self.image_pull_policy = image_pull_policy
        self.workflow_retry_strategy = workflow_retry_strategy

    @property
    def full_image_path(self) -> str:
        """Return the full image path with tag."""
        return f"{self.runner_image}:{self.runner_image_tag}"


class ArgoManager:
    """Manager for Argo workflow configurations and services."""

    def __init__(self) -> None:
        self._config = self._initialize_config()
        self._workflow_service = self._setup_workflow_service()
        self._apply_global_config()

    def _initialize_config(self) -> ArgoConfig:
        """Initialize Argo configuration from environment variables with defaults."""
        env = os.environ.get("ENVIRONMENT")
        is_dev_environment = env == "dev"
        is_local_environment = env == "local"
        logger.info(f"Using ENVIRONMENT={env}")

        # Default runner image configuration
        runner_image = (
            "ogdc-runner"
            if is_local_environment
            else "ghcr.io/qgreenland-net/ogdc-runner"
        )
        runner_image_tag = os.environ.get("OGDC_RUNNER_IMAGE_TAG", "latest")

        image_pull_policy = "IfNotPresent"
        if is_dev_environment:
            # In dev, we expect the `latest` image to be used, so we always want
            # the latest pulled and updated.
            image_pull_policy = "Always"

        # Argo workflows service URL
        workflows_service_url = os.environ.get(
            "ARGO_WORKFLOWS_SERVICE_URL",
            # Default to locally-hosted argo workflows.
            "http://localhost:2746",
        )
        logger.info(f"Using ARGO_WORKFLOWS_SERVICE_URL={workflows_service_url}")

        workflow_retry_strategy = None
        if _env_bool("ARGO_WORKFLOW_RETRY_ENABLED", True):
            retry_limit = int(os.environ.get("ARGO_WORKFLOW_RETRY_LIMIT", "3"))
            if retry_limit < 0:
                err_msg = "ARGO_WORKFLOW_RETRY_LIMIT must be >= 0"
                raise ValueError(err_msg)
            workflow_retry_strategy = models.RetryStrategy(
                limit=models.IntOrString(root=retry_limit),
                retry_policy=os.environ.get(
                    "ARGO_WORKFLOW_RETRY_POLICY", "OnTransientError"
                ),
            )

        return ArgoConfig(
            namespace=os.environ.get("ARGO_NAMESPACE", "qgnet"),
            service_account_name=os.environ.get(
                "ARGO_SERVICE_ACCOUNT_NAME", "argo-workflow"
            ),
            workflows_service_url=workflows_service_url,
            runner_image=runner_image,
            runner_image_tag=runner_image_tag,
            image_pull_policy=image_pull_policy,
            workflow_retry_strategy=workflow_retry_strategy,
        )

    def _setup_workflow_service(self) -> WorkflowsService:
        """Set up and return the Argo WorkflowsService with namespace set."""
        return WorkflowsService(
            host=self._config.workflows_service_url, namespace=self._config.namespace
        )

    def _workflow_archival_and_deletion_config(self) -> dict[str, Any]:
        """Setup workflow TTL and artifact garbage collection.

        These two settings work together.

        TTLStrategy sets the number of seconds until a workflow is deleted when
        the workflow is successful. On deletion, artifacts are cleaned up, per
        the ArtifactGC configuration.

        TTL is set for 1 day to provide sufficient time for inspection of
        intermediate outputs if necessary. Workflows that need artifacts stored
        for longer should override this option (e.g., recipes with the
        `temporary` output type).

        Only successful workflows are automatically cleaned up. Failed workflows
        are not automatically archived or cleaned up to provide unlimited time
        for debugging/inspection of outputs.
        """
        # Setup default TTL strategy
        ttl_strategy = models.TTLStrategy(
            # Cleanup successful workflows after 1 day.
            seconds_after_success=60 * 60 * 24 * 1,
        )

        # Setup artifact garbage collection
        artifact_gc = models.ArtifactGC(
            strategy="OnWorkflowDeletion",
            service_account_name=self._config.service_account_name,
        )

        return {
            "artifact_gc": artifact_gc,
            "ttl_strategy": ttl_strategy,
        }

    def _apply_global_config(self) -> None:
        """Apply the current configuration to Hera's global config."""
        global_config.namespace = self._config.namespace
        global_config.service_account_name = self._config.service_account_name
        global_config.image = self._config.full_image_path

        global_config.set_class_defaults(
            Container,
            image_pull_policy=self._config.image_pull_policy,
        )

        global_config.set_class_defaults(
            Workflow,
            # Setup default OGDC workflow pvc
            volumes=[OGDC_WORKFLOW_PVC],
            # Setup workflow archival and deletion
            **self._workflow_archival_and_deletion_config(),
        )

    @property
    def workflow_service(self) -> WorkflowsService:
        """Get the current workflow service."""
        return self._workflow_service

    @property
    def config(self) -> ArgoConfig:
        """Get the current configuration."""
        return self._config

    def update_image(
        self,
        image: str | None = None,
        tag: str | None = None,
        pull_policy: str | None = None,
    ) -> None:
        """
        Update the runner image configuration and re-apply global config.

        Args:
            image: New image path (without tag)
            tag: New image tag
            pull_policy: New image pull policy
        """
        if image is not None:
            self._config.runner_image = image

        if tag is not None:
            self._config.runner_image_tag = tag

        if pull_policy is not None:
            self._config.image_pull_policy = pull_policy

        # Re-apply global config with updated values
        self._apply_global_config()
        logger.info(
            f"Updated runner image to {self._config.full_image_path} with pull policy {self._config.image_pull_policy}"
        )


# Initialize the ArgoManager as a singleton
ARGO_MANAGER: ArgoManager = ArgoManager()
ARGO_WORKFLOW_SERVICE: WorkflowsService = ARGO_MANAGER.workflow_service


def get_workflows_for_order(order_id: OrderId) -> list[workflow_models.Workflow]:
    """Get a list of workflows associated with the given OrderID."""
    workflows = ARGO_WORKFLOW_SERVICE.list_workflows(
        label_selector=f"ogdc/order_id={order_id}"
    )
    if workflows.items:
        return workflows.items
    return []


def get_recipe_workflows_for_order(order_id: OrderId) -> list[workflow_models.Workflow]:
    """Get a list of recipe-labeled workflows associated with the given OrderID.

    It is currently assumed that one recipe workflow is associated with each
    order and that workflow is responsible for executing the logic of the user's
    recipe.
    """
    workflows = ARGO_WORKFLOW_SERVICE.list_workflows(
        label_selector=f"ogdc/order_id={order_id},ogdc/recipe-workflow=true"
    )
    if workflows.items:
        return workflows.items
    return []


def get_workflow_status(workflow_name: str) -> str | None:
    """Return the named workflow's status (e.g., `'Succeeded'`).

    Returns `None` if no matching workflow with a status is found.
    """
    try:
        workflow = ARGO_WORKFLOW_SERVICE.get_workflow(name=workflow_name)
        # Note: ignore the type-error here so we can catch the exception below
        # and try getting the workflow via label-selector instead.
        return workflow.status.phase  # type: ignore[union-attr]
    except Exception:
        return None


def wait_for_workflow_completion(workflow_name: str) -> None:
    while True:
        status = get_workflow_status(workflow_name)
        if status:
            logger.info(f"Workflow status: {status}")
            # Terminal states
            if status in ("Failed", "Error"):
                raise OgdcWorkflowExecutionError(
                    f"Workflow with name '{workflow_name}' failed."
                )
            if status == "Succeeded":
                return
        time.sleep(5)


def submit_workflow(workflow: Workflow) -> str:
    """Submit the given workflow and return its name as a str."""
    workflow.create()

    workflow_name = workflow.name

    # mypy seems to think that the workflow name might be `None`. I have not
    # encountered this case, but maybe it would indicate a problem we should be
    # aware of?
    if workflow_name is None:
        err_msg = "Problem with submitting workflow."
        raise OgdcWorkflowExecutionError(err_msg)

    logger.success(f"Successfully submitted workflow with name {workflow_name}")

    return workflow_name


def _update_status_template(order_id: str) -> Container:
    """Template for updating the Order's status when Argo's Workflow exit lifecycle hook fires.

    Requires access to database secrets `OGDC_DB_USERNAME` and
    `OGDC_DB_PASSWORD` in `{release_name}-db-postgres-secrets` and
    `OGDC_DB_HOST` in `{release_name}-ogdc-service-config` configmap.

    `release_name` is obtained from the `RELEASE_NAME` envvar when
    provided. Default is `qgnet-ogdc`.
    """
    release_name = os.environ.get("RELEASE_NAME", "qgnet-ogdc")
    return Container(
        name="update-order-status",
        command=[".venv/bin/python", "-m", "ogdc_runner.service.update_order_status"],
        args=["--order-id", order_id, "--workflow-status", "{{workflow.status}}"],
        env=[
            SecretEnv(
                name="OGDC_DB_USERNAME",
                secret_name=f"{release_name}-db-postgres-secrets",
                secret_key="username",
            ),
            SecretEnv(
                name="OGDC_DB_PASSWORD",
                secret_name=f"{release_name}-db-postgres-secrets",
                secret_key="password",
            ),
            ConfigMapEnv(
                name="OGDC_DB_HOST",
                config_map_name=f"{release_name}-ogdc-service-config",
                config_map_key="OGDC_DB_HOST",
            ),
        ],
    )


@contextmanager
def OgdcWorkflow(
    *,
    name: str,
    order_id: OrderId,
    **kwargs: Any,
) -> Generator[Workflow]:
    """Contexts manager that yields an argo workflow for the OGDC.

    Recipe workflows - those that execute the logic of a user's order - should
    use the `OgdcRecipeWorkflow`, which drives configuration based on the
    provided `recipe_config`.

    kwargs:

        - `name`: name of this workflow. Used with the order ID to generate a
          name for the argo workflow.

    This context manager sets the following on argo.workflows.Workflow:

    * `generate_name`: based on recipe ID and the `name`.
    * `workflows_service`: uses the ogdc's configured Argo workflows service
    * `ttl_strategy`: Set to 7 days if the recipe's output type is `temporary`
      to allow sufficient type for the submitter of the recipe to retrieve the
      results. Otherwise this is left unset.

    All other kwargs are passed directly to `argo.workflows.Workflow`.
    """
    labels = {
        **kwargs.pop("labels", {}),
        "ogdc/order_id": order_id,
    }

    workflow_kwargs = {
        "generate_name": make_generate_name(
            identifier=order_id,
            suffix=name.replace(" ", "-"),
        ),
        "workflows_service": ARGO_WORKFLOW_SERVICE,
        "labels": labels,
        **kwargs,
    }

    if (
        ARGO_MANAGER.config.workflow_retry_strategy is not None
        and "retry_strategy" not in workflow_kwargs
    ):
        workflow_kwargs["retry_strategy"] = ARGO_MANAGER.config.workflow_retry_strategy

    with Workflow(
        **workflow_kwargs,
    ) as w:
        yield w


@contextmanager
def OgdcRecipeWorkflow(
    *,
    recipe_config: RecipeConfig,
    name: str,
    order_id: OrderId,
    archive_workflow: bool = False,
    **kwargs: Any,
) -> Generator[Workflow]:
    """Contexts manager that yields an argo workflow with configuration driven by `recipe_config`.

    kwargs:

        - `recipe_config`: Recipe configuration that is driving this workflow.
        - `name`: name of this workflow. Used with the recipe ID to generate a
          name for the argo workflow.
        - `archive_workflow`: Set to `True` to archive this workflow on workflow
          success. It is recommended to archive workflows that are used to
          transform data for provenance and metrics reasons. Workflows that do
          some task not related to data transformation can set this to `False`.

    This context manager sets the following on argo.workflows.Workflow:

    * `generate_name`: based on recipe ID and the `name`.
    * `workflows_service`: uses the ogdc's configured Argo workflows service
    * `labels`: Adds `ogdc/persist-workflow-in-archive` label based on
      `archive_workflow` kwarg. Other passed `labels` are preserved.
    * `ttl_strategy`: Set to 7 days if the recipe's output type is `temporary`
      to allow sufficient type for the submitter of the recipe to retrieve the
      results. Otherwise this is left unset.

    All other kwargs are passed directly to `argo.workflows.Workflow`.
    """
    validate_recipe_input_pvcs_allowed(recipe_config)

    # Merge labels provided by user with `ogdc/persist-workflow-in-archive`.
    labels = {
        **kwargs.pop("labels", {}),
        # Label to indicate that this is a recipe workflow - it is executing the
        # logic of the user's recipe.
        "ogdc/recipe-workflow": "true",
        "ogdc/persist-workflow-in-archive": "true" if archive_workflow else "false",
        # Label the workflow with the recipe's identifier
        "ogdc/recipe-id": recipe_config.id,
    }

    # Update the order's status with lifecycle hooks.
    status_template = _update_status_template(order_id=order_id)
    hooks = {
        **kwargs.pop("hooks", {}),
        # NOTE: use of the "running" lifecycle hook causes issues, so it is not
        # used here to update the order status to `RUNNING`. In setting
        # up the "running" hook to update order status, we ran into some odd
        # behavior - the main workflow logic got ran 3 times and the
        # "running" hook was also run 3 times. This seems to interact with the
        # retry policy in some way, but it was not clear what was causing the
        # retries/multiple runs, even though no clear errors occur (I see status
        # updated to "running", and pods exit successfully).Having Python
        # directly update the status appears to work fine.
        "exit": workflow_models.LifecycleHook(template=status_template.name),
    }
    templates = [
        *kwargs.pop("templates", []),
        status_template,
    ]

    workflow_kwargs = {
        # user kwargs first. This ensures that configurations set by this
        # function get priority (everything after this).
        **kwargs,
        # OGDC-specific behavior that we want to be consistent about.
        "generate_name": make_generate_name(
            identifier=recipe_config.id,
            suffix=name.replace(" ", "-"),
        ),
        "labels": labels,
        "hooks": hooks,
        "templates": templates,
    }

    if recipe_config.output.type == "temporary":
        # Sufficient time should be provided to allow users to download
        # outputs if they are of the "temporary" type (7 days)
        ttl_strategy = models.TTLStrategy(
            seconds_after_success=int(TEMPORARY_OUTPUT_TTL.total_seconds()),
        )
        workflow_kwargs["ttl_strategy"] = ttl_strategy

    with OgdcWorkflow(
        name=name,
        order_id=order_id,
        **workflow_kwargs,
    ) as w:
        yield w
