from __future__ import annotations

import datetime as dt

import pytest

from ogdc_runner.service import reconcile_published_outputs_cli
from ogdc_runner.service.published_outputs import (
    PublishedOutput,
    get_published_output_record,
)
from ogdc_runner.service.reconcile_published_outputs_cli import (
    add_found_published_outputs,
    make_published_output_records,
    reconcile_published_outputs,
)


def test_make_published_output_records(
    mock_db_session,
    mock_init_db,  # noqa:ARG001
):
    """Test the `make_published_output_records` function"""
    # Create a mock `found` dict:
    mock_found_not_in_db = {
        "foo": dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
        "bar": dt.datetime(2026, 10, 31, tzinfo=dt.UTC),
        "baz": dt.datetime(2026, 11, 3, tzinfo=dt.UTC),
    }

    mock_found_already_in_db = {
        "already_in_db": dt.datetime(2026, 12, 20, tzinfo=dt.UTC),
        "already_in_db2": dt.datetime(2026, 12, 2, tzinfo=dt.UTC),
    }

    mock_found = {**mock_found_not_in_db, **mock_found_already_in_db}

    # Place `already_in_db` into the database
    for already_in_db_id, already_in_db_datetime in mock_found_already_in_db.items():
        mock_db_session.add(
            PublishedOutput(
                recipe_id=already_in_db_id,
                output_type="pvc",
                published_at=already_in_db_datetime,
            )
        )
    mock_db_session.commit()

    # Now use `make_published_output_records`
    records = make_published_output_records(
        session=mock_db_session,
        found=mock_found,
    )

    assert len(records) == len(mock_found_not_in_db)
    for record in records:
        assert record.recipe_id in mock_found_not_in_db


def test_add_found_published_output(
    mock_db_session,
    mock_init_db,  # noqa:ARG001
):
    """Test the `add_found_published_output` function"""
    mock_found = {
        "foo": dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
        "bar": dt.datetime(2026, 10, 31, tzinfo=dt.UTC),
        "baz": dt.datetime(2026, 11, 3, tzinfo=dt.UTC),
    }

    # First, dry-run:
    add_found_published_outputs(
        apply_to_db=False,
        found=mock_found,
    )

    for mock_recipe_id in mock_found:
        record = get_published_output_record(
            session=mock_db_session,
            recipe_id=mock_recipe_id,
            output_type="pvc",
        )
        assert record is None

    # Now, apply:
    add_found_published_outputs(
        apply_to_db=True,
        found=mock_found,
    )

    for mock_recipe_id in mock_found:
        record = get_published_output_record(
            session=mock_db_session,
            recipe_id=mock_recipe_id,
            output_type="pvc",
        )
        assert record
        assert record.recipe_id == mock_recipe_id


def test_reconcile_published_outputs(
    monkeypatch,
    mock_db_session,
    mock_init_db,  # noqa:ARG001
):
    """Test the `test_reconcile_published_outputs` function"""
    mock_found = {
        "foo": dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
        "bar": dt.datetime(2026, 10, 31, tzinfo=dt.UTC),
        "baz": dt.datetime(2026, 11, 3, tzinfo=dt.UTC),
    }

    def _mock_list_existing():
        return mock_found

    monkeypatch.setattr(
        reconcile_published_outputs_cli,
        "list_existing_pvc_published_outputs",
        _mock_list_existing,
    )

    # First, test that excluding all mock found results in an error:
    with pytest.raises(ValueError, match="PVC listing is empty"):
        reconcile_published_outputs(apply_to_db=False, exclude=tuple(mock_found.keys()))

    # Now assert that applying some of the mock found works as expected:
    reconcile_published_outputs(
        apply_to_db=True,
        exclude=("foo", "bar"),
    )

    record = get_published_output_record(
        session=mock_db_session,
        recipe_id="baz",
        output_type="pvc",
    )
    assert record
    assert record.recipe_id == "baz"

    # The excluded records should not be present:
    for excluded_id in ("foo", "bar"):
        assert (
            get_published_output_record(
                session=mock_db_session,
                recipe_id=excluded_id,
                output_type="pvc",
            )
            is None
        )
