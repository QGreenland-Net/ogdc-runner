"""Tests for publishing recipe outputs to DataONE as a workflow step."""

from __future__ import annotations

import base64
import json
import pathlib
from collections.abc import Iterator
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner
from hera.workflows import Env, SecretEnv

from ogdc_runner import publish as ogdc_publish
from ogdc_runner.dataone import publish, publish_step
from ogdc_runner.exceptions import OgdcInvalidRecipeConfig
from ogdc_runner.models.recipe_config import (
    DataOneInput,
    DataOnePublishMode,
    DataOneRecipeOutput,
    RecipeConfig,
    RecipeInput,
    ShellWorkflow,
)
from ogdc_runner.service.orders import OrderId
from tests.unit.test_dataone_publish import CN, ROBYN, FakeMN

SOURCE = "resource_map_urn:uuid:eml-1"
RESOLVED = [
    {
        "identifier": "urn:uuid:csv-1",
        "url": "https://arcticdata.io/metacat/d1/mn/v2/object/urn%3Auuid%3Acsv-1",
        "filename": "tags.csv",
        "format_id": "text/csv",
        "size": 8,
        "entity_name": "tags.csv",
        "entity_description": "",
    }
]
NEW_OUTPUT = DataOneRecipeOutput(
    mode=DataOnePublishMode.NEW,
    title="Seal tags, Greenland subset",
    abstract="Reprojected to EPSG:3413.",
)


@pytest.fixture
def mock_resolve() -> Iterator[MagicMock]:
    with patch(
        "ogdc_runner.models.recipe_config.resolve_dataone_input",
        return_value=RESOLVED,
    ) as mock:
        yield mock


def _recipe_config(
    recipe_dir: pathlib.Path, output: DataOneRecipeOutput, n_inputs: int = 1
) -> RecipeConfig:
    (recipe_dir / "recipe.sh").write_text("ogr2ogr out.gpkg in.csv\n")
    return RecipeConfig(
        name="Test seal tags",
        input=RecipeInput(
            params=[DataOneInput(dataset_identifier=SOURCE) for _ in range(n_inputs)]
        ),
        output=output,
        workflow=ShellWorkflow.model_validate(
            {"sh_file": "recipe.sh"},
            context={"recipe_directory": recipe_dir},
        ),
        recipe_directory=recipe_dir,
    )


def _token(subject: str = ROBYN) -> str:
    claims = base64.urlsafe_b64encode(json.dumps({"userId": subject}).encode())
    return f"hdr.{claims.decode().rstrip('=')}.sig"


# --------------------------------------------------------------------------- #
# The Argo template
# --------------------------------------------------------------------------- #


@pytest.mark.usefixtures("mock_resolve")
def test_template_passes_config_and_inputs(tmp_path: pathlib.Path) -> None:
    template = ogdc_publish.make_publish_template(
        recipe_config=_recipe_config(tmp_path, NEW_OUTPUT)
    )

    assert template.command == [
        ".venv/bin/python",
        "-m",
        "ogdc_runner.dataone.publish_step",
    ]
    args: list[str] = template.args or []
    config = DataOneRecipeOutput.model_validate_json(args[args.index("--config") + 1])
    assert config == NEW_OUTPUT
    assert args[args.index("--source-dataset") + 1] == SOURCE
    # Provenance points at the exact file the recipe used, not the whole package
    assert args[args.index("--input-pid") + 1] == "urn:uuid:csv-1"

    assert isinstance(template.env, list)
    env = {e.name: e for e in template.env if isinstance(e, (Env, SecretEnv))}
    token = env["DATAONE_AUTH_TOKEN"]
    assert isinstance(token, SecretEnv)
    assert token.secret_name == "dataone-auth-token"
    assert token.secret_key == "token"
    # Defaults to the test Arctic Data Center, never production
    mn_url = env["DATAONE_MN_BASE_URL"]
    assert isinstance(mn_url, Env)
    assert mn_url.value == "https://test.arcticdata.io/metacat/d1/mn"


@pytest.mark.usefixtures("mock_resolve")
def test_template_rejects_two_sources_for_new_dataset(
    tmp_path: pathlib.Path,
) -> None:
    with pytest.raises(OgdcInvalidRecipeConfig, match="one source dataset"):
        ogdc_publish.make_publish_template(
            recipe_config=_recipe_config(tmp_path, NEW_OUTPUT, n_inputs=2)
        )


@pytest.mark.usefixtures("mock_resolve")
def test_dataone_output_is_never_already_published(tmp_path: pathlib.Path) -> None:
    config = _recipe_config(tmp_path, NEW_OUTPUT)
    with patch.object(ogdc_publish, "remove_existing_published_data") as remove:
        for overwrite in (False, True):
            assert not ogdc_publish.data_already_published(
                recipe_config=config,
                order_id=OrderId("order-1"),
                overwrite=overwrite,
            )
        # Published DataONE data are never deleted
        remove.assert_not_called()


# --------------------------------------------------------------------------- #
# The step itself
# --------------------------------------------------------------------------- #


def test_run_new_dataset_cites_source_and_exact_inputs(
    tmp_path: pathlib.Path,
) -> None:
    prod = FakeMN(node_id="urn:node:ARCTIC").seed_package()
    test = FakeMN()
    (tmp_path / "tags_epsg3413.gpkg").write_bytes(b"fake geopackage")

    r = publish_step.run(
        output=NEW_OUTPUT,
        files=publish_step.output_files(tmp_path),
        recipe_name="Test seal tags",
        source_dataset=SOURCE,
        input_pids=["urn:uuid:csv-1"],
        client=test,
        source_client=prod,
        rights_holder=ROBYN,
        cn_base_url=CN,
        source_view_url="https://arcticdata.io/view",
    )

    assert prod.calls == []
    assert [c[0] for c in test.calls] == ["create"] * 3
    assert list(r.new_data_pids) == ["tags_epsg3413.gpkg"]
    eml = test.objects[r.eml_pid]
    assert b"Produced by the ogdc-runner recipe 'Test seal tags'." in eml
    assert b"https://arcticdata.io/view/resource_map_urn:uuid:eml-1" in eml
    assert b"<organizationName>QGreenland-Net</organizationName>" in eml


def test_run_update_adds_a_version(tmp_path: pathlib.Path) -> None:
    mn = FakeMN().seed_package()
    (tmp_path / "out.csv").write_text("a\n1\n")

    r = publish_step.run(
        output=DataOneRecipeOutput(dataone_id=SOURCE),
        files=publish_step.output_files(tmp_path),
        recipe_name="Test seal tags",
        source_dataset=None,
        input_pids=[],
        client=mn,
        source_client=mn,
        rights_holder=ROBYN,
        cn_base_url=CN,
        source_view_url="https://arcticdata.io/view",
    )

    assert [c[0] for c in mn.calls] == ["create", "update", "update"]
    assert mn.sysmeta[r.resource_map_pid].obsoletes.value() == SOURCE


def test_output_files_requires_outputs(tmp_path: pathlib.Path) -> None:
    with pytest.raises(ValueError, match="No output files"):
        publish_step.output_files(tmp_path)


def test_main_runs_end_to_end(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The command the container runs: JSON config in, published PIDs out."""
    prod = FakeMN(node_id="urn:node:ARCTIC").seed_package()
    test = FakeMN()
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "tags_epsg3413.gpkg").write_bytes(b"fake geopackage")

    monkeypatch.setenv("DATAONE_AUTH_TOKEN", _token())
    monkeypatch.setenv("DATAONE_MN_BASE_URL", "https://test.example/mn")
    monkeypatch.setenv("DATAONE_CN_BASE_URL", CN)
    monkeypatch.setenv("DATAONE_SOURCE_MN_BASE_URL", "https://prod.example/mn")
    monkeypatch.setenv("DATAONE_SOURCE_VIEW_URL", "https://arcticdata.io/view")
    clients = {"https://test.example/mn": test, "https://prod.example/mn": prod}
    monkeypatch.setattr(publish, "make_client", lambda url, _token=None: clients[url])

    result = CliRunner().invoke(
        publish_step.main,
        [
            "--config",
            NEW_OUTPUT.model_dump_json(),
            "--recipe-name",
            "Test seal tags",
            "--input-dir",
            str(tmp_path),
            "--source-dataset",
            SOURCE,
            "--input-pid",
            "urn:uuid:csv-1",
        ],
    )

    assert result.exit_code == 0, result.output
    printed = json.loads(result.output)
    assert printed["resource_map_pid"] == f"resource_map_{printed['eml_pid']}"
    assert test.sysmeta[printed["eml_pid"]].rightsHolder.value() == ROBYN


def test_main_requires_token(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "x.csv").write_text("a\n")
    monkeypatch.delenv("DATAONE_AUTH_TOKEN", raising=False)
    result = CliRunner().invoke(
        publish_step.main,
        [
            "--config",
            NEW_OUTPUT.model_dump_json(),
            "--recipe-name",
            "r",
            "--input-dir",
            str(tmp_path),
        ],
    )
    assert result.exit_code != 0
    assert "DATAONE_AUTH_TOKEN" in str(result.exception)
