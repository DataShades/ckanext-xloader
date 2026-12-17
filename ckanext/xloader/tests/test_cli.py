# encoding: utf-8
from unittest import mock

import pytest

from ckan.plugins import toolkit
from ckan.tests import factories, helpers

from ckanext.xloader.cli import xloader

SUBMIT = ["submit", "uploads-as-read-only-tables", "--dry-run"]

needs_table_designer = pytest.mark.skipif(
    not toolkit.check_ckan_version(min_version="2.11"),
    reason="read-only tables need Table Designer (CKAN 2.11+)",
)


def _table(resource, column_type):
    helpers.call_action(
        "datastore_create", resource_id=resource["id"], force=True,
        fields=[{"id": "x", "type": column_type}], records=[{"x": "7"}])


@needs_table_designer
@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
@pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
def test_submit_uploads_as_read_only_tables_takes_only_uploads_with_a_table_from_before(cli, create_with_upload):
    dataset = factories.Dataset()
    old = create_with_upload("x\n7\n", "old.csv", url="http://data", package_id=dataset["id"], format="CSV")
    _table(old, "text")
    old_ro = create_with_upload("x\n7\n", "old_ro.csv", url="http://data", package_id=dataset["id"], format="CSV")
    _table(old_ro, "text")
    helpers.call_action("resource_patch", id=old_ro["id"], url_type="tabledesigner-ro")
    read_only = create_with_upload("x\n7\n", "new.csv", url="http://data", package_id=dataset["id"], format="CSV")
    _table(read_only, "int")
    linked = factories.Resource(package_id=dataset["id"], url="http://example.com/linked.csv", format="CSV")
    _table(linked, "text")
    spreadsheet = create_with_upload("x\n7\n", "old.xlsx", url="http://data", package_id=dataset["id"], format="XLSX")
    _table(spreadsheet, "text")
    deleted_dataset = factories.Dataset()
    deleted = create_with_upload("x\n7\n", "deleted.csv", url="http://data", package_id=deleted_dataset["id"], format="CSV")
    _table(deleted, "text")
    helpers.call_action("package_delete", id=deleted_dataset["id"])

    result = cli.invoke(xloader, SUBMIT)

    assert result.exit_code == 0, result.output
    assert old["id"] in result.output
    assert old_ro["id"] in result.output
    assert read_only["id"] not in result.output
    assert linked["id"] not in result.output
    assert spreadsheet["id"] not in result.output
    assert deleted["id"] not in result.output


@needs_table_designer
@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
@pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
@pytest.mark.ckan_config("ckanext.xloader.api_token", "token")
@pytest.mark.ckan_config("ckanext.xloader.assume_task_stale_after", "0")
def test_submit_uploads_as_read_only_tables_asks_for_the_table_to_be_made_again(cli, create_with_upload):
    """The upload's own pending load counts as stale, so the command's submit is not skipped as a duplicate."""
    old = create_with_upload("x\n7\n", "old.csv", url="http://data", package_id=factories.Dataset()["id"], format="CSV")
    _table(old, "text")

    with mock.patch("ckanext.xloader.action.enqueue_job", return_value=mock.MagicMock(id=123)) as enqueue_job:
        result = cli.invoke(xloader, ["submit", "uploads-as-read-only-tables", "-y"])

    assert result.exit_code == 0, result.output
    metadata = enqueue_job.call_args[0][1][0]["metadata"]
    assert (metadata["resource_id"], metadata["make_table_again"]) == (old["id"], True)


@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "false")
def test_submit_uploads_as_read_only_tables_needs_the_setting(cli, create_with_upload):
    old = create_with_upload("x\n7\n", "old.csv", url="http://data", package_id=factories.Dataset()["id"], format="CSV")
    _table(old, "text")

    result = cli.invoke(xloader, ["submit", "uploads-as-read-only-tables"])

    assert result.exit_code == 1
    assert "Are you sure" not in result.output
    assert old["id"] not in result.output


@needs_table_designer
@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
@pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
def test_submit_uploads_as_read_only_tables_continues_after_a_resource_error(cli, create_with_upload):
    dataset = factories.Dataset()
    first = create_with_upload("x\n7\n", "first.csv", url="http://data", package_id=dataset["id"], format="CSV")
    second = create_with_upload("x\n7\n", "second.csv", url="http://data", package_id=dataset["id"], format="CSV")
    _table(first, "text")
    _table(second, "text")

    def fail_first(resource):
        if resource["id"] == first["id"]:
            raise RuntimeError("broken table")
        return True

    with mock.patch("ckanext.xloader.command.has_table_made_before_read_only_tables", side_effect=fail_first):
        result = cli.invoke(xloader, SUBMIT)

    assert result.exit_code == 1
    assert 'ERROR submitting resource "{}"'.format(first["id"]) in result.output
    assert "/resource/{}".format(second["id"]) in result.output


@needs_table_designer
@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
@pytest.mark.ckan_config("ckanext.xloader.api_token", "token")
@pytest.mark.parametrize("url_type", ["datastore", "tabledesigner"])
def test_submit_skips_dynamic_tables(cli, url_type):
    with mock.patch("ckanext.xloader.action.enqueue_job", return_value=mock.Mock(id="job")) as enqueue_job:
        dynamic = factories.Resource(format="CSV", url_type=url_type)

        result = cli.invoke(xloader, ["submit", dynamic["package_id"], "-y"])

    assert result.exit_code == 0, result.output
    assert "Skipping resource {}".format(dynamic["id"]) in result.output
    assert enqueue_job.call_count == 0
