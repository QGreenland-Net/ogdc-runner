from __future__ import annotations

from pathlib import Path

import pytest
from hera.workflows import (
    Container,
    Steps,
    Workflow,
    models,
)

from ogdc_runner.argo import (
    ARGO_WORKFLOW_SERVICE,
    OGDC_WORKFLOW_PVC,
    submit_workflow,
    wait_for_workflow_completion,
)
from ogdc_runner.service.reconcile_published_outputs_cli import (
    list_existing_pvc_published_outputs,
)


def _make_test_publication_dirs(dirs_to_make: list[str]):
    mnt_path = "/mnt"
    full_path_dirs_to_make = [
        str(Path(mnt_path) / dir_to_make) for dir_to_make in dirs_to_make
    ]
    make_test_pub_dirs_name = "make-test-pub-dirs"
    with Workflow(
        generate_name=f"{make_test_pub_dirs_name}-",
        entrypoint="steps",
        workflows_service=ARGO_WORKFLOW_SERVICE,
    ) as w:
        check_dir_template = Container(
            name=make_test_pub_dirs_name,
            command=["sh", "-c"],
            args=[
                f"mkdir -p {' '.join(full_path_dirs_to_make)}",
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
    try:
        wait_for_workflow_completion(workflow_name)
    finally:
        # Cleanup this workflow, it is no longer needed
        ARGO_WORKFLOW_SERVICE.delete_workflow(workflow_name)


def _cleanup_test_publication_dirs(dirs_to_rm: list[str]):
    mnt_path = "/mnt"
    full_path_dirs_to_rm = [str(Path(mnt_path) / dir_to_rm) for dir_to_rm in dirs_to_rm]
    cleanup_test_pub_dirs_name = "cleanup-test-pub-dirs"
    with Workflow(
        generate_name=f"{cleanup_test_pub_dirs_name}-",
        entrypoint="steps",
        workflows_service=ARGO_WORKFLOW_SERVICE,
    ) as w:
        check_dir_template = Container(
            name=cleanup_test_pub_dirs_name,
            command=["sh", "-c"],
            args=[
                f"rmdir {' '.join(full_path_dirs_to_rm)}",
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
    try:
        wait_for_workflow_completion(workflow_name)
    finally:
        # Cleanup this workflow, it is no longer needed
        ARGO_WORKFLOW_SERVICE.delete_workflow(workflow_name)


@pytest.fixture
def test_pub_dirs():
    dirs_to_publish = ["recipe_1", "recipe_2"]
    dirs_to_exclude = ["test_output", "something_else", "not_a_recipe"]
    all_dirs = dirs_to_publish + dirs_to_exclude

    _make_test_publication_dirs(all_dirs)

    yield dirs_to_publish, dirs_to_exclude

    _cleanup_test_publication_dirs(all_dirs)


def test_list_existing_pvc_published_outputs(test_pub_dirs):
    dirs_to_keep, dirs_to_exclude = test_pub_dirs
    all_dirs = dirs_to_keep + dirs_to_exclude
    existing_output_dirs = list_existing_pvc_published_outputs()

    for expected_dir in all_dirs:
        assert expected_dir in existing_output_dirs
