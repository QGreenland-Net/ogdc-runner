"""Workflow step that publishes a recipe's outputs to DataONE.

Runs inside the ogdc-runner image as the last step of a recipe workflow whose
output has `type: dataone`. `ogdc_runner.publish._publish_template_for_dataone`
builds the step, passing the output config and the recipe's DataONE inputs as
arguments, and the token and node URLs as environment variables.
"""

from __future__ import annotations

import dataclasses
import json
import os
import pathlib

import click

from ogdc_runner.dataone import publish
from ogdc_runner.exceptions import OgdcMissingEnvvar
from ogdc_runner.models.recipe_config import DataOnePublishMode, DataOneRecipeOutput

TOKEN_ENVVAR = "DATAONE_AUTH_TOKEN"
MN_ENVVAR = "DATAONE_MN_BASE_URL"
CN_ENVVAR = "DATAONE_CN_BASE_URL"
SOURCE_MN_ENVVAR = "DATAONE_SOURCE_MN_BASE_URL"
SOURCE_VIEW_ENVVAR = "DATAONE_SOURCE_VIEW_URL"


def output_files(input_dir: pathlib.Path) -> list[pathlib.Path]:
    """Every file the recipe produced, in a stable order."""
    files = sorted(p for p in input_dir.rglob("*") if p.is_file())
    if not files:
        msg = f"No output files to publish in {input_dir}"
        raise ValueError(msg)
    return files


def run(
    *,
    output: DataOneRecipeOutput,
    files: list[pathlib.Path],
    recipe_name: str,
    source_dataset: str | None,
    input_pids: list[str],
    client: publish.D1Client,
    source_client: publish.D1Client,
    rights_holder: str,
    cn_base_url: str,
    source_view_url: str,
) -> publish.PublishResult:
    """Publish `files` according to `output`. Split from `main` for testing."""
    methods_text = f"Produced by the ogdc-runner recipe '{recipe_name}'."

    if output.mode == DataOnePublishMode.NEW:
        if output.title is None or output.abstract is None:
            # The model's validator should have caught this already.
            msg = "`title` and `abstract` are required when `mode` is 'new'"
            raise ValueError(msg)
        return publish.publish_new_dataset(
            client,
            files,
            rights_holder=rights_holder,
            cn_base_url=cn_base_url,
            title=output.title,
            abstract=output.abstract,
            methods_text=methods_text,
            creators=[
                publish.Person(c.given_name, c.sur_name, c.orcid, c.email)
                for c in output.creators
            ],
            source_client=source_client if source_dataset else None,
            source_resource_map_pid=source_dataset,
            source_input_pids=input_pids or None,
            source_url=(
                f"{source_view_url.rstrip('/')}/{source_dataset}"
                if source_dataset
                else None
            ),
            public=output.public,
            keywords=output.keywords,
        )

    if output.dataone_id is None:
        # The model's validator should have caught this already.
        msg = "`dataone_id` is required when `mode` is 'update'"
        raise ValueError(msg)
    return publish.publish_new_version(
        client,
        output.dataone_id,
        files,
        cn_base_url=cn_base_url,
        input_pids=input_pids or None,
        methods_text=methods_text,
    )


def _envvar(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        msg = f"The `{name}` envvar must be set to publish to DataONE."
        raise OgdcMissingEnvvar(msg)
    return value


@click.command()
@click.option(
    "--config",
    "config_json",
    required=True,
    help="The recipe's DataONE output config, as JSON.",
)
@click.option("--recipe-name", required=True)
@click.option(
    "--input-dir",
    type=click.Path(exists=True, file_okay=False, path_type=pathlib.Path),
    default="/input_dir/",
    show_default=True,
)
@click.option(
    "--source-dataset",
    help="Resource map PID of the dataset the recipe's inputs came from.",
)
@click.option(
    "--input-pid",
    "input_pids",
    multiple=True,
    help="PID of a source object the outputs were derived from. Repeatable.",
)
def main(
    config_json: str,
    recipe_name: str,
    input_dir: pathlib.Path,
    source_dataset: str | None,
    input_pids: tuple[str, ...],
) -> None:
    """Publish the files in INPUT_DIR to DataONE."""
    output = DataOneRecipeOutput.model_validate_json(config_json)
    token = _envvar(TOKEN_ENVVAR)

    result = run(
        output=output,
        files=output_files(input_dir),
        recipe_name=recipe_name,
        source_dataset=source_dataset,
        input_pids=list(input_pids),
        client=publish.make_client(_envvar(MN_ENVVAR), token),
        source_client=publish.make_client(_envvar(SOURCE_MN_ENVVAR)),
        rights_holder=publish.subject_from_token(token),
        cn_base_url=_envvar(CN_ENVVAR),
        source_view_url=_envvar(SOURCE_VIEW_ENVVAR),
    )
    # Shows up in the step's logs in the Argo UI.
    click.echo(json.dumps(dataclasses.asdict(result), indent=2))


if __name__ == "__main__":
    main()
