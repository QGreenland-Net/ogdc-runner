from __future__ import annotations

import json
import logging
import re
from enum import StrEnum
from functools import cache, cached_property
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, Literal, Self, TypeAlias

import requests
from pydantic import (
    AnyUrl,
    Field,
    ValidationInfo,
    computed_field,
    field_validator,
    model_validator,
)

from ogdc_runner.dataone.resolver import resolve_dataone_input
from ogdc_runner.exceptions import OgdcInvalidRecipeConfig
from ogdc_runner.models.base import OgdcBaseModel

logger = logging.getLogger(__name__)


class ParallelConfig(OgdcBaseModel):
    """Configuration for parallel execution behavior.

    Attributes:
        enabled: Whether parallel execution is enabled
        partition_strategy: Strategy for dividing work ("files" or "file_chunks")
        partition_size: Number of files per partition; None means use the
            orchestrator default (typically 1 000)
        max_parallelism: Maximum number of concurrent Argo pods across all
            parallel stages; None means no cap beyond the cluster default
    """

    enabled: bool = Field(
        default=False,
        description="Enable parallel execution for this workflow",
    )

    # Partitioning strategy for parallel execution
    # "files": One or more files per partition based on partition_size
    partition_strategy: Literal["files"] = Field(
        default="files",
        description="Strategy for partitioning work across parallel tasks",
    )
    partition_size: int | None = Field(
        default=None,
        description="Number of files per partition. Must be >= 1 when set.",
    )
    max_parallelism: int | None = Field(
        default=None,
        description=(
            "Maximum number of concurrent Argo pods for this workflow. "
            "Must be >= 1 when set."
        ),
    )

    @field_validator("partition_size", "max_parallelism")
    @classmethod
    def must_be_positive(cls, v: int | None) -> int | None:
        if v is not None and v < 1:
            msg = "must be >= 1"
            raise ValueError(msg)
        return v


class InputParam(OgdcBaseModel):
    """Input parameter for a recipe."""

    type: Literal["url", "pvc_mount", "file_system", "dataone"]


class UrlInput(InputParam):
    """Inpurt from URL.

    When instantiated with `context={"check_urls": True}`, URL-type parameters
    will be validated to ensure they are accessible via HTTP HEAD request.
    """

    type: Literal["url"] = "url"
    value: AnyUrl | str

    @model_validator(mode="after")
    def validate_url_accessible(self, info: ValidationInfo) -> Self:
        """Validate that URL-type parameters are accessible."""
        context = info.context or {}
        if not context.get("check_urls", False):
            return self

        url = str(self.value)
        timeout = context.get("url_timeout", 30)

        try:
            response = requests.head(url, timeout=timeout, allow_redirects=True)
            response.raise_for_status()
        except requests.exceptions.HTTPError as e:
            raise ValueError(
                f"URL validation failed for {url}: HTTP {e.response.status_code}"
            ) from e
        except requests.exceptions.ConnectionError as e:
            raise ValueError(
                f"URL validation failed for {url}: Connection failed"
            ) from e
        except requests.exceptions.Timeout as e:
            raise ValueError(
                f"URL validation failed for {url}: Timeout after {timeout}s"
            ) from e
        except Exception as e:
            raise ValueError(f"URL validation failed for {url}: {e}") from e

        return self


class DataOneInput(InputParam):
    """DataOne input parameters."""

    type: Literal["dataone"] = "dataone"
    dataset_identifier: str

    filename: str | None = None

    # Private fields for all matched objects with full metadata
    dataset_pid: str | None = None
    resolved_objects: list[dict[str, Any]] = Field(default_factory=list)

    @model_validator(mode="after")
    def resolve_dataone_inputs(self) -> DataOneInput:
        """Resolve DataONE dataset identifiers to data object URLs."""

        try:
            selected_objects = resolve_dataone_input(
                dataset_identifier=str(self.dataset_identifier),
                filename=self.filename,
            )

            if not selected_objects:
                raise ValueError(
                    f"No data objects found in dataset {self.dataset_identifier}"
                )

            # Store all matched objects
            self.resolved_objects = selected_objects
            self.dataset_pid = str(self.dataset_identifier)

            matched_files = [obj["filename"] for obj in selected_objects]

            msg = f"Resolved {self.dataset_identifier} -> {len(selected_objects)} file(s): {matched_files}"
            logger.info(msg)

        except Exception as e:
            msg = f"Failed to resolve DataONE input {self.dataset_identifier}: {e}"
            logger.error(msg)
            raise ValueError(
                f"Failed to resolve DataONE package {self.dataset_identifier}. "
                f"Make sure the dataset_identifier is a dataset package identifier (e.g., resource_map_urn:uuid:...). "
                f"Error: {e}"
            ) from e

        return self


class PvcMountInput(InputParam):
    """Input from a Kubernetes PersistentVolumeClaim mount.

    The specified PVC is mounted read-only at `/mnt/data/{claim_name}/` in
    workflow containers. Files under `path` (relative to the PVC root) are
    available for recipe commands to read directly.
    """

    type: Literal["pvc_mount"] = "pvc_mount"
    claim_name: str
    path: str
    glob: str = "*"

    @field_validator("claim_name")
    @classmethod
    def validate_claim_name(cls, v: str) -> str:
        # PVC claim names are Kubernetes DNS labels. Generated Argo volume names
        # are truncated separately when the "input-pvc-" prefix would exceed 63.
        if len(v) > 63:
            msg = f"claim_name too long ({len(v)} > 63)"
            raise ValueError(msg)
        if not re.match(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$", v):
            msg = f"claim_name must be a valid K8s DNS label: {v!r}"
            raise ValueError(msg)
        return v

    @field_validator("path")
    @classmethod
    def validate_path(cls, v: str) -> str:
        if "\x00" in v:
            msg = "path must not contain null bytes"
            raise ValueError(msg)

        path = PurePosixPath(v)
        if ".." in path.parts:
            msg = "path must not contain parent directory references"
            raise ValueError(msg)
        return v

    @field_validator("glob")
    @classmethod
    def validate_glob(cls, v: str) -> str:
        if "\x00" in v:
            msg = "glob must not contain null bytes"
            raise ValueError(msg)
        path = PurePosixPath(v)
        if path.is_absolute():
            msg = "glob must be relative to the PVC input path"
            raise ValueError(msg)
        if ".." in path.parts:
            msg = "glob must not contain parent directory references"
            raise ValueError(msg)
        return v

    @property
    def mount_path(self) -> str:
        return f"/mnt/data/{self.claim_name}"

    @property
    def full_path(self) -> str:
        # Normalize to avoid double-slashes when `path` starts/ends with `/`.
        stripped = self.path.strip("/")
        if not stripped:
            return self.mount_path
        return f"{self.mount_path}/{stripped}"


InputParamType: TypeAlias = Annotated[
    DataOneInput | UrlInput | PvcMountInput,
    Field(discriminator="type"),
]


# Create a model for the recipe input
class RecipeInput(OgdcBaseModel):
    params: list[InputParamType]

    @field_validator("params")
    def validate_params(cls, params: list[InputParamType]) -> list[InputParamType]:
        """Ensure inputs are non-empty and do not mix PVC with fetched inputs."""
        if not params:
            error_msg = "At least one input parameter is required"
            raise ValueError(error_msg)
        has_pvc_input = any(isinstance(param, PvcMountInput) for param in params)
        has_fetched_input = any(
            isinstance(param, (DataOneInput, UrlInput)) for param in params
        )
        if has_pvc_input and has_fetched_input:
            error_msg = "pvc_mount inputs cannot be combined with URL or DataONE inputs"
            raise ValueError(error_msg)
        return params


class RecipeOutput(OgdcBaseModel):
    """Base model for recipe output configuration."""

    type: Literal["dataone", "temporary", "pvc"]


ORCID_PATTERN = r"^https://orcid\.org/\d{4}-\d{4}-\d{4}-\d{3}[\dX]$"


class DataOneCreator(OgdcBaseModel):
    """A person credited as a creator of a new DataONE dataset."""

    given_name: str
    sur_name: str
    orcid: str | None = Field(default=None, pattern=ORCID_PATTERN)
    email: str | None = None


class DataOnePublishMode(StrEnum):
    """How a DataONE output is published."""

    NEW = "new"
    UPDATE = "update"


class DataOneRecipeOutput(RecipeOutput):
    """DataONE output configuration.

    Recipe outputs will be published to a DataONE dataset. Either as a new version
    of an existing dataset (update) or as a new datasate dervide from a DataONE input (new).
    """

    type: Literal["dataone"] = "dataone"
    mode: DataOnePublishMode = DataOnePublishMode.UPDATE

    # mode: update
    dataone_id: str | None = Field(
        default=None,
        description="Resource map PID of the dataset to add a new version to.",
    )

    # mode: new
    title: str | None = None
    abstract: str | None = None
    creators: list[DataOneCreator] = Field(
        default_factory=list,
        # TODO: figure out what the credit should be.
        description="If empty, the dataset is credited to QGreenland-Net",
    )
    keywords: list[str] = Field(default_factory=lambda: ["QGreendland-Net"])

    # both modes
    public: bool = False

    @model_validator(mode="after")
    def validate_mode_fields(self) -> DataOneRecipeOutput:
        if self.mode == "update":
            if not self.dataone_id:
                error_msg = "`dataone_id` is required when mode is update"
                raise ValueError(error_msg)
            new_only = [f for f in ("title", "abstract") if getattr(self, f)]
            if new_only:
                error_msg = f"{new_only} only apply when mode is new"
                raise ValueError(error_msg)
        if self.mode == "new":
            if self.dataone_id:
                error_msg = "`dataone_id` only applies when mode is update"
                raise ValueError(error_msg)
            missing = [f for f in ("title", "abstract") if not getattr(self, f)]
            if missing:
                error_msg = f"{missing} only apply when mode is new"
                raise ValueError(error_msg)
        return self


class TemporaryRecipeOutput(RecipeOutput):
    """Temporary output configuration.

    Recipe outputs will be stored temporarily in a user-accessible location.
    """

    type: Literal["temporary"] = "temporary"


class PvcRecipeOutput(RecipeOutput):
    """PVC output configuration.

    Recipe outputs will be stored on a specified PVC in kubernetes.
    """

    type: Literal["pvc"] = "pvc"


class Workflow(OgdcBaseModel):
    type: Literal["shell", "visualization"]


def _validate_filename_with_directory(
    filename: str,
    info: ValidationInfo,
) -> Path:
    """Validate that the given filename is a file that exists in the `info.context["recipe_directory"]`."""
    if not isinstance(info.context, dict) or "recipe_directory" not in info.context:
        err_str = "`recipe_directory` is required context."
        raise ValueError(err_str)

    recipe_directory = Path(info.context["recipe_directory"])

    config_filepath = recipe_directory / filename

    if not config_filepath.exists():
        raise FileNotFoundError(
            f"The file {filename} is not present in the recipe directory"
        )

    return config_filepath


class ShellWorkflow(Workflow):
    """Model representing the shell workflow configuration.

    Requires that the `recipe_directory` context be set when instantiating
    the class. E.g.,:

    .. code-block:: python

        workflow = ShellWorkflow.model_validate(
            {"sh_file": "recipe.sh"},
            context={"recipe_directory": Path("/path/to/recipe_directory")},
        )

    """

    type: Literal["shell"] = "shell"
    # the name of the `.sh` file containing the list of commands to run.
    sh_file: str | Path = "recipe.sh"
    # Optional parallel execution configuration
    parallel: ParallelConfig = Field(
        default_factory=ParallelConfig,
        description="Configuration for parallel execution",
    )

    @model_validator(mode="after")
    def sh_file_path(
        self,
        info: ValidationInfo,
    ) -> Self:
        """Model-level validator that constructs a full path to `sh_file`."""
        if isinstance(self.sh_file, Path):
            return self

        filepath = _validate_filename_with_directory(self.sh_file, info)

        self.sh_file = filepath

        return self

    def get_commands_from_sh_file(self) -> list[str]:
        """Returns a list of commands run from the workflow `sh_file`."""
        if not isinstance(self.sh_file, Path):
            raise TypeError(
                "`sh_file` must be a fully qualified `Path`."
                f" Got: {self.sh_file} (type: {type(self.sh_file)})."
            )

        lines = self.sh_file.read_text().split("\n")
        commands = [line for line in lines if line and not line.startswith("#")]

        return commands


@cache
def _read_config_json(config_filepath: Path) -> str:
    """Validate that the config filepath has valid json."""
    config_text = config_filepath.read_text()

    try:
        json.loads(config_text)
    except json.JSONDecodeError as e:
        raise OgdcInvalidRecipeConfig(
            f"Failed to read json from {config_filepath}"
        ) from e

    return config_text


class VizWorkflow(Workflow):
    """Model representing the visualization workflow configuration.

    Requires that the `recipe_directory` context be set when instantiating
    the class. E.g.,:

    .. code-block:: python

        workflow = VizWorkflow.model_validate(
            {"config_file": "config.json"},
            context={"recipe_directory": Path("/path/to/recipe_directory")},
        )

    """

    type: Literal["visualization"] = "visualization"

    # the name of the viz workflow json configuration file. By default, this is
    # `None`, which means that the viz workflow will use its default
    # configuration.
    config_file: str | Path | None = None

    # Optional parallel execution configuration
    parallel: ParallelConfig = Field(
        default_factory=ParallelConfig,
        description="Configuration for parallel execution",
    )

    @model_validator(mode="after")
    def config_file_path(
        self,
        info: ValidationInfo,
    ) -> Self:
        """Model-level validator that constructs a full path to `sh_file`."""
        if self.config_file is None or isinstance(self.config_file, Path):
            return self

        config_filepath = _validate_filename_with_directory(self.config_file, info)

        # Verify that the file can be read and returns valid json.
        _read_config_json(config_filepath)

        self.config_file = config_filepath

        return self

    def get_config_file_json(self) -> str:
        """Get the viz workflow config as json.

        If passed a JSON file, read the file content and return. Otherwise, an empty
        configuration will be returned (`"{}"`).

        This configuration is used by the pdgworkflow for visualization workflows.
        When an empty config ({}) is returned, WorkflowManager will use its default behavior.

        For documentation on available configuration options, see:
        - ConfigManager documentation: https://github.com/PermafrostDiscoveryGateway/viz-workflow/blob/feature-wf-k8s/pdgworkflow/ConfigManager.py
        - Example config: https://github.com/QGreenland-Net/ogdc-recipes/blob/main/recipes/viz-workflow/config.json

        Returns:
            The content of the config.json file as a string, or empty JSON if file doesn't exist.
            An empty config ({}) will cause ConfigManager to use default behavior.
        """
        if isinstance(self.config_file, Path):
            return _read_config_json(self.config_file)

        return "{}"


class RecipeMeta(OgdcBaseModel):
    """Model for a recipe's metadata (`meta.yaml`)."""

    # Allow alphanumeric characters, `.`, ` ` (space), and `,`.
    # The name is used to create an ID for the recipe that must be k8s-compliant
    # (lower-case, alphanumeric characters, `.`, and `,`).
    name: str = Field(..., pattern=r"^[a-zA-Z0-9 .-]+$")

    # Workflow-specific configuration
    workflow: ShellWorkflow | VizWorkflow

    input: RecipeInput
    output: DataOneRecipeOutput | TemporaryRecipeOutput | PvcRecipeOutput = (
        PvcRecipeOutput()
    )

    @model_validator(mode="after")
    def validate_viz_workflow_pvc_output_only(self) -> Self:
        """Ensure viz workflow recipes use PVC output.

        The viz workflow is hard-coded to write outputs to PVC and setting
        `output` to anything else has no effect. This is because we always
        expect visualization workflows to write their outputs to a PVC for
        visualization in the QGreenland Portal, and it doesn't make sense to
        host these outputs as temporary outputs or on DataONE as a dataset.
        """
        if isinstance(self.workflow, VizWorkflow) and not isinstance(
            self.output, PvcRecipeOutput
        ):
            err_msg = (
                "Recipes with the `visualization` type workflow only support PVC output."
                f" Got: {self.output.type}"
            )
            raise TypeError(err_msg)
        return self


class RecipeConfig(RecipeMeta):
    """Model for a recipe's configuration.

    This includes the data in `meta.yaml`, plus some internal metadata/config
    that is generated dynamically at runtime (e.g., `recipe_directory`).
    """

    # Path to recipe directory on disk
    # This is where the rest of the config was set from.
    recipe_directory: Path

    @computed_field  # type: ignore[prop-decorator]
    @cached_property
    def id(self) -> str:
        k8s_name = self.name.lower().replace(" ", "-")

        return k8s_name


class RecipeImage(OgdcBaseModel):
    """
    Image configuration for the recipe.

    Supports both local and hosted Docker images.
    """

    image: str = Field(..., description="Docker image name")
    tag: str = Field(default="latest", description="Docker image tag")

    @property
    def full_image_path(self) -> str:
        """Return the full image path including tag."""
        return f"{self.image}:{self.tag}"
