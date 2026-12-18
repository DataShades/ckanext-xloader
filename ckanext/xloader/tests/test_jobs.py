# encoding: utf-8

import contextlib
import csv
import gzip
import io
import json
import logging
import os
import tempfile
import threading
import time
import zipfile

import pytest

from datetime import date, datetime
from decimal import Decimal

import pandas as pd
import psycopg2
import sqlalchemy as sa
from requests import Response

from ckan import model
from ckan.cli.cli import ckan
from ckan.plugins import toolkit
from ckan.tests import helpers, factories

from unittest import mock

from ckanext.datastore.backend.postgres import get_read_engine, get_write_engine
from ckanext.xloader import column_types, db, jobs, stata
from ckanext.xloader.validation_errors import ChunkErrorCollector, ValidationReportWriter, _format_row_errors
from ckanext.xloader.job_exceptions import JobError
from ckanext.xloader.progress import JobProgress


_TEST_FILE_CONTENT = "x, y\n1,2\n2,4\n3,6\n4,8\n5,10"
_TEST_LARGE_FILE_CONTENT = "\n1,2\n2,4\n3,6\n4,8\n5,10"

needs_table_designer = pytest.mark.skipif(
    not toolkit.check_ckan_version(min_version="2.11"),
    reason="read-only tables need Table Designer (CKAN 2.11+)",
)


def get_response(download_url, headers):
    """Mock jobs.get_response() method."""
    resp = Response()
    resp.raw = io.BytesIO(_TEST_FILE_CONTENT.encode())
    resp.headers = headers
    return resp


def response_with(content):
    """Mock jobs.get_response() method that returns this file content."""
    def get_content_response(download_url, headers):
        resp = Response()
        resp.raw = io.BytesIO(content)
        resp.headers = headers
        return resp
    return get_content_response


def load_now(data, content):
    """Load this file content in the test's process: the jobs worker loads only the plugins of the ini file."""
    with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
        jobs.xloader_data_into_datastore_(data, None, logging.getLogger(__name__))


def survey_dta(path, columns=("sex", "age", "born", "seen", "gdp")):
    """A Stata file with labels, a partly labelled column, a date, a time and missing values."""
    survey = pd.DataFrame({
        "sex": pd.array([1, 2, None, 1], dtype="Int8"),
        "age": pd.array([34, 99, 20, None], dtype="Int16"),
        "born": [datetime(1990, 1, 2), datetime(1985, 5, 6), pd.NaT, datetime(2000, 1, 1)],
        "seen": [datetime(2020, 1, 2, 8, 30), pd.NaT, datetime(2021, 1, 1), datetime(2022, 1, 1)],
        "gdp": [1.5, None, 3.25, 4.0],
    })
    survey[list(columns)].to_stata(
        path, write_index=False, version=118, convert_dates={"born": "td", "seen": "tc"},
        value_labels={"sex": {1: "Male", 2: "Female"}, "age": {99: "Don't know"}},
    )
    return path.read_bytes()


def stored_rows(resource_id, columns):
    """The rows of a resource's table as the database holds them, in the order they were loaded."""
    with get_read_engine().connect() as connection:
        return [tuple(row) for row in connection.execute(sa.text('SELECT {} FROM "{}" ORDER BY _id'.format(
            ", ".join('"{}"'.format(column) for column in columns), resource_id)))]


def wait_for_turn_or(ended):
    """Return once a load waits for the one that runs, or has ended without waiting."""
    waiting = sa.text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
    for _ in range(100):
        with get_write_engine().connect() as connection:
            if ended.is_set() or connection.execute(waiting).scalar():
                return
        time.sleep(0.1)


@contextlib.contextmanager
def saved_progress():
    """The progress snapshots saved while a job runs."""
    saved = []
    set_job_metadata = db.set_job_metadata

    def record(job_id, key, value):
        saved.append(dict(value))
        set_job_metadata(job_id, key, value)

    with mock.patch("ckanext.xloader.db.set_job_metadata", record):
        yield saved


def capture_report_plugin():
    """Return a mock IXloader plugin and the list of validation reports it receives."""
    captured = []

    def save_validation_report(resource_dict, report_path, error_count):
        raw = None
        rows = None
        if report_path is not None:
            with open(report_path, "rb") as report_file:
                raw = report_file.read()
            rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
        captured.append((resource_dict, error_count, raw, rows))

    return mock.Mock(**{"save_validation_report.side_effect": save_validation_report}), captured


def get_large_response(download_url, headers):
    """Mock jobs.get_response() method to fake a large file."""
    resp = Response()
    resp.raw = io.BytesIO(_TEST_FILE_CONTENT.encode())
    resp.headers = {'content-length': 2000000000}
    return resp


def get_large_data_response(download_url, headers):
    """Mock jobs.get_response() method."""
    resp = Response()
    f_content = _TEST_FILE_CONTENT + (_TEST_LARGE_FILE_CONTENT * 500000)
    resp.raw = io.BytesIO(f_content.encode())
    resp.headers = headers
    return resp


def _get_temp_files(dir='/tmp'):
    return [os.path.join(dir, f) for f in os.listdir(dir) if os.path.isfile(os.path.join(dir, f))]


@pytest.fixture
def apikey():
    sysadmin = factories.SysadminWithToken()
    return sysadmin["token"]


@pytest.fixture
def data(create_with_upload, apikey):
    dataset = factories.Dataset()
    resource = create_with_upload(
        _TEST_FILE_CONTENT,
        "multiplication_2.csv",
        url="http://data",
        package_id=dataset["id"]
    )
    callback_url = toolkit.url_for(
        "api.action", ver=3, logic_function="xloader_hook", qualified=True
    )
    return {
        'api_key': apikey,
        'job_type': 'xloader_to_datastore',
        'result_url': callback_url,
        'metadata': {
            'ignore_hash': True,
            'ckan_url': toolkit.config.get('ckan.site_url'),
            'resource_id': resource["id"],
            'set_url_type': False,
            'task_created': datetime.utcnow().isoformat(),
            'original_url': resource["url"],
        }
    }


@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckanext.xloader.job_timeout", 2)
@pytest.mark.ckan_config("ckanext.xloader.copy_chunk_size", 5120)
@pytest.mark.ckan_config("ckan.jobs.timeout", 2)
class TestXLoaderJobs(helpers.FunctionalRQTestBase):

    def test_derive_queue_name(self):
        assert jobs.get_default_queue_name() == "default0"
        assert jobs.get_default_queue_name("foo") == "default0"
        assert jobs.get_default_queue_name("meh") == "default1"

    def test_xloader_data_into_datastore(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
        assert "File hash: d44fa65eda3675e11710682fdb5f1648" in stdout
        assert "Fields: [{'id': 'x', 'type': 'text', 'strip_extra_white': True}, {'id': 'y', 'type': 'text', 'strip_extra_white': True}]" in stdout
        assert "Copying to database..." in stdout
        assert "Creating search index..." in stdout
        assert "Express Load completed" in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"]

    def test_xloader_data_into_datastore_saves_the_log(self, cli, data):
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        messages = [log["message"] for log in db.get_job(job.id)["logs"]]
        assert "Express Load completed" in messages

    # Set the ckanext.xloader.site_url in the config
    @pytest.mark.ckan_config("ckanext.xloader.site_url", 'http://xloader-site-url')
    def test_download_resource_data_with_ckanext_xloader_site_url(self, cli, data):

        data['metadata']['original_url'] = 'http://xloader-site-url/resource.csv'
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Express Load completed" in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"]

    @pytest.mark.ckan_config("ckanext.site_url", 'http://ckan-site-url')
    def test_download_resource_data_with_ckan_site_url(self, cli, data):
        data['metadata']['original_url'] = 'http://ckan-site-url/resource.csv'
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Express Load completed" in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"]

    @pytest.mark.ckan_config("ckanext.site_url", 'http://ckan-site-url')
    def test_download_resource_data_with_different_original_url(self, cli, data):
        data['metadata']['original_url'] = 'http://external-site-url/resource.csv'
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Express Load completed" in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"]

    @pytest.mark.ckan_config("ckanext.xloader.site_url", 'http://xloader-site-url')
    def test_callback_xloader_hook_with_ckanext_xloader_site_url(self, cli, data):
        data['result_url'] = 'http://xloader-site-url/api/3/action/xloader_hook'
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Express Load completed" in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"]

    @pytest.mark.ckan_config("ckanext.site_url", 'http://ckan-site-url')
    def test_callback_xloader_hook_with_ckan_site_url(self, cli, data):
        data['result_url'] = 'http://ckan-site-url/api/3/action/xloader_hook'
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Express Load completed" in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_uploaded_csv_becomes_read_only_with_its_column_types(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["url_type"] == "tabledesigner-ro"
        info = helpers.call_action("datastore_info", id=resource["id"])
        assert [(f["id"], f["type"]) for f in info["fields"]] == [("x", "int8"), ("y", "int8")]
        assert info["meta"]["count"] == 5

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_reloading_a_read_only_file_sends_the_api_token(self, cli, data):
        tokens = []

        def recording_response(download_url, headers):
            tokens.append(headers.get(toolkit.config["apitoken_header_name"]))
            return get_response(download_url, headers)

        for _ in range(2):
            self.enqueue(jobs.xloader_data_into_datastore, [data])
            with mock.patch("ckanext.xloader.jobs.get_response", recording_response):
                cli.invoke(ckan, ["jobs", "worker", "--burst"])

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["url_type"] == "tabledesigner-ro"
        assert tokens == [data["api_key"], data["api_key"]]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_read_only_file_on_another_site_gets_no_api_token(self, cli, data):
        resource = factories.Resource(
            url="http://example.com/multiplication.csv", url_type="tabledesigner-ro", format="CSV"
        )
        data["metadata"]["resource_id"] = resource["id"]
        data["metadata"]["original_url"] = resource["url"]
        tokens = []

        def recording_response(download_url, headers):
            tokens.append(headers.get(toolkit.config["apitoken_header_name"]))
            return get_response(download_url, headers)

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", recording_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert tokens == [None]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_identical_reupload_becomes_read_only_again(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, url_type="upload")

        data["metadata"]["ignore_hash"] = False
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert helpers.call_action("resource_show", id=resource_id)["url_type"] == "tabledesigner-ro"

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_linked_csv_keeps_its_url_type(self, cli, data):
        resource = factories.Resource(url="http://example.com/multiplication.csv", format="CSV")
        data["metadata"]["resource_id"] = resource["id"]
        data["metadata"]["original_url"] = resource["url"]

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        resource = helpers.call_action("resource_show", id=resource["id"])
        assert resource["url_type"] is None
        assert resource["datastore_active"]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_creates_a_read_only_table(self, cli, data, create_with_upload):
        with open(os.path.join(os.path.dirname(__file__), "samples", "stata_characteristics_118.dta"), "rb") as f:
            content = f.read()
        resource = create_with_upload(
            content, "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        resource = helpers.call_action("resource_show", id=resource["id"])
        assert resource["url_type"] == "tabledesigner-ro"
        assert resource["datastore_active"]
        assert resource["datastore_contains_all_records_of_source_file"]
        assert resource["description"].startswith("Source: household survey")
        info = helpers.call_action("datastore_info", id=resource["id"])
        assert [(f["id"], f["type"]) for f in info["fields"]] == [("sex", "int8"), ("gdp", "numeric")]
        assert info["meta"]["count"] == 2

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_rows_load_with_labels_dates_and_empty_values(self, cli, data, create_with_upload, tmp_path):
        content = survey_dta(tmp_path / "survey.dta")
        resource = create_with_upload(
            content, "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert stored_rows(resource["id"], ["sex", "age", "born", "seen", "gdp"]) == [
            ("Male", 34, date(1990, 1, 2), datetime(2020, 1, 2, 8, 30), Decimal("1.5")),
            ("Female", 99, date(1985, 5, 6), None, None),
            (None, 20, None, datetime(2021, 1, 1), Decimal("3.25")),
            ("Male", None, date(2000, 1, 1), datetime(2022, 1, 1), Decimal("4.0")),
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_one_column_loads_its_empty_values(self, cli, data, create_with_upload, tmp_path):
        path = tmp_path / "gdp.dta"
        pd.DataFrame({"gdp": [1.5, None]}).to_stata(path, write_index=False, version=118)
        content = path.read_bytes()
        resource = create_with_upload(
            content, "gdp.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert stored_rows(resource["id"], ["gdp"]) == [(Decimal("1.5"),), (None,)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_unreadable_file_stays_an_upload(self, cli, data, create_with_upload):
        content = b"not a Stata file"
        resource = create_with_upload(
            content, "broken.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert db.get_job(job.id)["status"] == "error"
        assert helpers.call_action("resource_show", id=resource["id"])["url_type"] == "upload"

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_refused_dta_columns_keep_the_resource_details(self, cli, data, create_with_upload, tmp_path):
        first, second = tmp_path / "first.dta", tmp_path / "second.dta"
        pd.DataFrame({"year": [2020]}).to_stata(first, write_index=False, version=118, data_label="Survey 2022")
        pd.DataFrame({"yr": [2021]}).to_stata(second, write_index=False, version=118, data_label="Survey 2023")
        resource = create_with_upload(
            first.read_bytes(), "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(first.read_bytes())):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(second.read_bytes())):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert "Missing from the file: year. Not in the table: yr." in db.get_job(job.id)["error"]["message"]
        assert helpers.call_action("resource_show", id=resource["id"])["name"] == "Survey 2022"
        assert stored_rows(resource["id"], ["year"]) == [(2020,)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_reupload_keeps_the_table_and_replaces_its_rows(self, cli, data, create_with_upload, tmp_path):
        content = survey_dta(tmp_path / "survey.dta")
        resource = create_with_upload(
            content, "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        fields = [{"id": f["id"], "type": f["type"]} for f in helpers.call_action(
            "datastore_info", id=resource["id"])["fields"]]
        fields[0]["info"] = {"label": "Sex of the respondent"}
        helpers.call_action("datastore_create", resource_id=resource["id"], force=True, fields=fields)

        reordered = survey_dta(tmp_path / "reordered.dta", columns=("gdp", "seen", "born", "age", "sex"))
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(reordered)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        labels = {f["id"]: f.get("info", {}).get("label") for f in helpers.call_action(
            "datastore_info", id=resource["id"])["fields"]}
        assert labels["sex"] == "Sex of the respondent"
        assert stored_rows(resource["id"], ["_id", "sex"]) == [(1, "Male"), (2, "Female"), (3, None), (4, "Male")]

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_table_made_before_read_only_tables_is_made_again_with_its_descriptions(self, data):
        resource_id = data["metadata"]["resource_id"]
        data["metadata"]["make_table_again"] = True
        helpers.call_action("datastore_create", resource_id=resource_id, force=True, records=[{"x": "7", "y": "8"}],
                            fields=[{"id": "x", "type": "text", "info": {"label": "Times", "notes": "The first factor"}},
                                    {"id": "y", "type": "text"}])

        load_now(data, _TEST_FILE_CONTENT.encode())

        fields = helpers.call_action("datastore_info", id=resource_id)["fields"]
        assert [(f["id"], f["type"]) for f in fields] == [("x", "int8"), ("y", "int8")]
        assert fields[0]["info"] == {"label": "Times", "notes": "The first factor"}
        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_table_made_before_read_only_tables_is_kept_when_the_job_does_not_ask(self, data):
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("datastore_create", resource_id=resource_id, force=True, records=[{"x": "7", "y": "8"}],
                            fields=[{"id": "x", "type": "text"}, {"id": "y", "type": "text"}])

        load_now(data, _TEST_FILE_CONTENT.encode())

        fields = helpers.call_action("datastore_info", id=resource_id)["fields"]
        assert [(f["id"], f["type"]) for f in fields] == [("x", "text"), ("y", "text")]
        assert stored_rows(resource_id, ["x", "y"])[0] == ("1", "2")

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    @pytest.mark.parametrize("content, problem", [
        (b"x,,y\n1,2,3\n", "Column 2 has values but no name in the header"),
        (b"_id,x,y\n1,2,3\n", "The file has column names the DataStore does not allow: _id."),
    ])
    def test_a_table_made_before_read_only_tables_stays_when_its_file_is_refused(self, data, content, problem):
        resource_id = data["metadata"]["resource_id"]
        data["metadata"]["make_table_again"] = True
        helpers.call_action("datastore_create", resource_id=resource_id, force=True, records=[{"x": "7", "y": "8"}],
                            fields=[{"id": "x", "type": "text", "info": {"label": "Times"}}, {"id": "y", "type": "text"}])

        with pytest.raises(JobError, match=problem):
            load_now(data, content)

        fields = helpers.call_action("datastore_info", id=resource_id)["fields"]
        assert [(f["id"], f["type"], f.get("info", {}).get("label")) for f in fields] == [("x", "text", "Times"), ("y", "text", None)]
        assert stored_rows(resource_id, ["x", "y"]) == [("7", "8")]
        assert helpers.call_action("resource_show", id=resource_id)["url_type"] == "upload"

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_linked_file_with_only_text_columns_keeps_its_table(self, data, tmp_path):
        """Only an uploaded file's table is made again: a link's text table is its read-only table."""
        first, second = tmp_path / "first.dta", tmp_path / "second.dta"
        pd.DataFrame({"country": ["BR"]}).to_stata(first, write_index=False, version=118)
        pd.DataFrame({"city": ["Lima"]}).to_stata(second, write_index=False, version=118)
        resource = factories.Resource(url="http://example.com/survey.dta", format="DTA")
        data["metadata"]["resource_id"] = resource["id"]
        data["metadata"]["original_url"] = resource["url"]
        data["metadata"]["make_table_again"] = True
        load_now(data, first.read_bytes())

        with pytest.raises(JobError, match="Missing from the file: country. Not in the table: city."):
            load_now(data, second.read_bytes())

        assert stored_rows(resource["id"], ["country"]) == [("BR",)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_file_with_other_columns_is_refused(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        resource_id = data["metadata"]["resource_id"]

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,z\n7,8\n")):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert "Missing from the file: y. Not in the table: z." in db.get_job(job.id)["error"]["message"]
        fields = helpers.call_action("datastore_info", id=resource_id)["fields"]
        assert [f["id"] for f in fields] == ["x", "y"]
        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_invalid_row_loads_valid_rows_and_writes_validation_report(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        resource_id = data["metadata"]["resource_id"]

        plugin, captured = capture_report_plugin()
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,y\n7,8\n9,ten\n")), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        job_info = db.get_job(job.id)
        assert job_info["status"] == "complete"
        assert stored_rows(resource_id, ["x", "y"]) == [(7, 8)]
        assert not helpers.call_action("resource_show", id=resource_id)["datastore_contains_all_records_of_source_file"]
        assert any("skipped 1 row (1 validation error)" in entry["message"] for entry in job_info["logs"])
        assert len(captured) == 1
        res_dict, error_count, raw, report_rows = captured[0]
        assert raw.startswith(b"\xef\xbb\xbf")
        assert (res_dict["id"], error_count) == (resource_id, 1)
        assert report_rows[0]["row"] == "3"
        assert report_rows[0]["column"] == "y"
        assert report_rows[0]["value"] == "ten"
        assert "bigint" in report_rows[0]["error"]

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_table_designer_validation_errors_are_collected_into_report(self, data):
        from ckanext.tabledesigner.datastore import create_table

        resource_id = data["metadata"]["resource_id"]
        create_table(resource_id, [
            {"id": "code", "type": "text", "tdtype": "text", "tdpkreq": "pk"},
            {"id": "sex", "type": "text", "tdtype": "choice", "tdchoices": ["Female", "Male"], "tdpkreq": ""},
            {"id": "age", "type": "int8", "tdtype": "integer", "tdpkreq": "req", "tdmaximum": "100"},
        ], {"ignore_auth": True})

        plugin, captured = capture_report_plugin()
        csv_bytes = (
            "code,sex,age\n"
            "A1,Female,25\n"
            "A2,Población,150\n"
            "A3,Male,\n"
            "A1,Male,40\n"
            "A4,Male,30\n"
        ).encode("utf-8-sig")
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["code", "sex", "age"]) == [("A1", "Female", 25), ("A4", "Male", 30)]
        assert len(captured) == 1
        _res_dict, error_count, _raw, rows = captured[0]
        assert error_count == 4
        assert rows == [
            {"row": "3", "column": "sex", "value": "Población", "error": 'Invalid choice: "Población"'},
            {"row": "3", "column": "age", "value": "150", "error": 'Above maximum: "100"'},
            {"row": "4", "column": "age", "value": "", "error": "Missing value"},
            {"row": "5", "column": "code", "value": "A1", "error": "Duplicate primary key"},
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_only_failing_chunk_uses_error_collector_and_preserves_row_numbers(self, data, monkeypatch):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)

        plugin, captured = capture_report_plugin()
        # Line 1: header, Line 2: 1,2, Line 3: blank, Line 4: 3,4, Line 5: 5,bad, Line 6: 7,8.
        # Only the chunk with line 5 should enter ChunkErrorCollector; line number must not shift after line 3.
        csv_bytes = b"x,y\n1,2\n\n3,4\n5,bad\n7,8\n"
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]), \
                mock.patch.object(ChunkErrorCollector, "insert_chunk", autospec=True, side_effect=ChunkErrorCollector.insert_chunk) as fallback:
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert fallback.call_count == 1
        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (3, 4), (7, 8)]
        assert captured[0][3] == [{
            "row": "5",
            "column": "y",
            "value": "bad",
            "error": 'invalid input syntax for type bigint: "bad"',
        }]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_whitespace_only_line_is_skipped_without_false_errors(self, data):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        plugin, captured = capture_report_plugin()

        # Line 1: header, Line 2: 1,2, Line 3: spaces only, Line 4: 3,bad.
        csv_bytes = b"x,y\n1,2\n   \n3,bad\n"
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2)]
        assert captured[0][3] == [{
            "row": "4",
            "column": "y",
            "value": "bad",
            "error": 'invalid input syntax for type bigint: "bad"',
        }]

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_duplicate_primary_key_across_two_chunks(self, data, monkeypatch):
        from ckanext.tabledesigner.datastore import create_table

        resource_id = data["metadata"]["resource_id"]
        create_table(resource_id, [
            {"id": "code", "type": "text", "tdtype": "text", "tdpkreq": "pk"},
            {"id": "val", "type": "int8", "tdtype": "integer", "tdpkreq": ""},
        ], {"ignore_auth": True})
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)

        plugin, captured = capture_report_plugin()
        # Chunk 1 (header + row 2): A1,10 (fast COPY). Chunk 2 (rows 3-4): A2,20 + A1,30 (duplicate of chunk 1).
        csv_bytes = b"code,val\nA1,10\nA2,20\nA1,30\nA3,40\n"
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]), \
                mock.patch.object(ChunkErrorCollector, "insert_chunk", autospec=True, side_effect=ChunkErrorCollector.insert_chunk) as fallback:
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert fallback.call_count == 1
        assert stored_rows(resource_id, ["code", "val"]) == [("A1", 10), ("A2", 20), ("A3", 40)]
        assert captured[0][3] == [
            {"row": "4", "column": "code", "value": "A1", "error": "Duplicate primary key"},
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_file_where_every_row_fails_completes_with_empty_table_and_report(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        resource_id = data["metadata"]["resource_id"]

        plugin, captured = capture_report_plugin()
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,y\n1,bad1\n2,bad2\n")), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert db.get_job(job.id)["status"] == "complete"
        assert stored_rows(resource_id, ["x", "y"]) == []
        assert not helpers.call_action("resource_show", id=resource_id)["datastore_contains_all_records_of_source_file"]
        assert [(r["row"], r["column"], r["value"]) for r in captured[0][3]] == [
            ("2", "y", "bad1"),
            ("3", "y", "bad2"),
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_multiline_cell_type_error_reports_column_and_value(self, data):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        plugin, captured = capture_report_plugin()

        csv_bytes = b'x,y\n1,"bad\nvalue"\n2,4\n'
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["x", "y"]) == [(2, 4)]
        assert captured[0][3] == [{
            "row": "2",
            "column": "y",
            "value": "bad\nvalue",
            "error": 'invalid input syntax for type bigint: "bad\nvalue"',
        }]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_clean_reupload_clears_previous_validation_report(self, data):
        resource_id = data["metadata"]["resource_id"]
        load_now(data, _TEST_FILE_CONTENT.encode())
        load_now(data, b"x,y\n1,2\n3,bad\n")
        assert helpers.call_action("resource_show", id=resource_id)["datastore_contains_all_records_of_source_file"] is False

        plugin, captured = capture_report_plugin()
        with mock.patch("ckanext.xloader.jobs.get_response", get_response), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert len(captured) == 1
        res_dict, error_count, raw, rows = captured[0]
        assert res_dict["id"] == resource_id
        assert (error_count, raw, rows) == (0, None, None)
        assert helpers.call_action("resource_show", id=resource_id)["datastore_contains_all_records_of_source_file"] is True

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_non_read_only_load_clears_previous_validation_report(self, data):
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, url_type="", format="CSV")
        plugin, captured = capture_report_plugin()

        with mock.patch("ckanext.xloader.jobs.get_response", get_response), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert len(captured) == 1
        res_dict, error_count, raw, rows = captured[0]
        assert res_dict["id"] == resource_id
        assert (error_count, raw, rows) == (0, None, None)

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_validation_report_plugin_error_does_not_abort_load(self, data):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        plugin = mock.Mock(**{"save_validation_report.side_effect": RuntimeError("S3 unavailable")})

        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,y\n7,8\n9,ten\n")), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["x", "y"]) == [(7, 8)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_multiple_failing_chunks_and_special_column_names(self, data, monkeypatch):
        resource_id = data["metadata"]["resource_id"]
        load_now(data, b"rate %,score\n1,10\n")
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)

        plugin, captured = capture_report_plugin()
        # Line 1: header, Line 2: 1,bad (chunk 1), Line 3: 2,20 + Line 4: 3,overflow (chunk 2)
        csv_bytes = b"rate %,score\n1,bad\n2,20\n3,99999999999999999999999\n"
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["rate %", "score"]) == [(2, 20)]
        assert [(r["row"], r["column"], r["value"]) for r in captured[0][3]] == [
            ("2", "score", "bad"),
            ("4", "score", "99999999999999999999999"),
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_new_file_with_bad_row_is_not_refused(self, data):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, url_type="upload")
        plugin = mock.Mock()

        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,y\n7,8\n9,ten\n")), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert not plugin.after_refused_upload.called
        assert plugin.save_validation_report.called
        assert stored_rows(resource_id, ["x", "y"]) == [(7, 8)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_mid_load_db_error_keeps_old_rows_and_notifies_refused_upload(self, data, monkeypatch):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, url_type="upload")
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)
        plugin = mock.Mock()

        # Chunk 1 loads cleanly via COPY; chunk 2 hits a raw psycopg2 error inside the fallback (e.g. NUL byte).
        csv_bytes = b"x,y\n7,8\n9,10\n11,bad\n"
        nul_error = psycopg2.DataError('invalid byte sequence for encoding "UTF8": 0x00')
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]), \
                mock.patch.object(ChunkErrorCollector, "insert_chunk", side_effect=nul_error):
            with pytest.raises(JobError, match="Error during the load into PostgreSQL"):
                jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]
        assert [call.args[0]["id"] for call in plugin.after_refused_upload.call_args_list] == [resource_id]
        assert not plugin.save_validation_report.called

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_db_outage_during_fallback_keeps_old_rows_without_refusing_upload(self, data, monkeypatch):
        load_now(data, _TEST_FILE_CONTENT.encode())
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, url_type="upload")
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)
        plugin = mock.Mock()

        csv_bytes = b"x,y\n7,8\n9,10\n11,bad\n"
        outage = psycopg2.OperationalError("server closed the connection unexpectedly")
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(csv_bytes)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]), \
                mock.patch.object(ChunkErrorCollector, "insert_chunk", side_effect=outage):
            with pytest.raises(psycopg2.OperationalError, match="server closed the connection"):
                jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]
        assert not plugin.after_refused_upload.called
        assert not plugin.save_validation_report.called

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_with_invalid_rows_loads_valid_rows_and_preserves_exact_values(self, data, create_with_upload, tmp_path):
        from ckanext.tabledesigner.datastore import create_table

        first, second = tmp_path / "first.dta", tmp_path / "second.dta"
        pd.DataFrame({
            "year": [2020],
            "share": [1.5],
            "day": [datetime(2020, 1, 2)],
        }).to_stata(first, write_index=False, version=118, convert_dates={"day": "td"})
        pd.DataFrame({
            "year": [2020, 2025, 2020],
            "share": [1.5, 2.5, 3.5],
            "day": [datetime(2020, 1, 2), datetime(2021, 6, 15), datetime(2020, 1, 2)],
        }).to_stata(second, write_index=False, version=118, convert_dates={"day": "td"}, data_label="Survey 2025")

        resource = create_with_upload(
            first.read_bytes(), "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]
        create_table(resource["id"], [
            {"id": "year", "type": "int8", "tdtype": "integer", "tdpkreq": "pk", "tdmaximum": "2022"},
            {"id": "share", "type": "numeric", "tdtype": "numeric", "tdpkreq": ""},
            {"id": "day", "type": "date", "tdtype": "date", "tdpkreq": "pk"},
        ], {"ignore_auth": True})

        plugin, captured = capture_report_plugin()
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(second.read_bytes())), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource["id"], ["year", "share", "day"]) == [(2020, Decimal("1.5"), date(2020, 1, 2))]
        assert len(captured) == 1
        res_dict, error_count, _raw, rows = captured[0]
        assert res_dict["name"] == "Survey 2025"
        assert error_count == 2
        assert rows == [
            {"row": "2", "column": "year", "value": "2025", "error": 'Above maximum: "2022"'},
            {"row": "3", "column": "year, day", "value": "2020, 2020-01-02", "error": "Duplicate primary key"},
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_multi_chunk_preserves_row_numbers(self, data, create_with_upload, tmp_path, monkeypatch):
        from ckanext.tabledesigner.datastore import create_table

        first, second = tmp_path / "first.dta", tmp_path / "second.dta"
        pd.DataFrame({"year": [2020]}).to_stata(first, write_index=False, version=118)
        pd.DataFrame({"year": [2020, 2030, 2021, 2040]}).to_stata(second, write_index=False, version=118)

        resource = create_with_upload(
            first.read_bytes(), "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]
        create_table(resource["id"], [
            {"id": "year", "type": "int8", "tdtype": "integer", "tdpkreq": "", "tdmaximum": "2022"},
        ], {"ignore_auth": True})
        monkeypatch.setattr(stata, "CHUNK_ROWS", 2)

        plugin, captured = capture_report_plugin()
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(second.read_bytes())), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(data, {}, logging.getLogger(__name__))

        assert stored_rows(resource["id"], ["year"]) == [(2020,), (2021,)]
        assert [(r["row"], r["column"], r["value"]) for r in captured[0][3]] == [
            ("2", "year", "2030"),
            ("4", "year", "2040"),
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    @pytest.mark.parametrize("url_type, content, error, reported", [
        ("upload", b"x,z\n7,8\n", "Missing from the file: y. Not in the table: z.", True),
        ("upload", b"x,x\n7,8\n", "The file repeats columns: x.", True),
        ("tabledesigner-ro", b"x,z\n7,8\n", "Missing from the file: y. Not in the table: z.", False),
    ], ids=["new file with other columns", "new file repeating a column",
            "reloaded file with other columns"])
    def test_a_refused_file_is_reported_only_when_it_is_new(self, cli, data, url_type, content, error, reported):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, url_type=url_type)
        plugin = mock.Mock()

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert error in db.get_job(job.id)["error"]["message"]
        reported_ids = [call.args[0]["id"] for call in plugin.after_refused_upload.call_args_list]
        assert reported_ids == ([resource_id] if reported else [])
        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_first_file_refused_before_its_table_exists_is_not_reported(self, cli, data):
        helpers.call_action("resource_patch", id=data["metadata"]["resource_id"], url_type="upload")
        plugin = mock.Mock()

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,x\n7,8\n")), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert "The file repeats columns: x." in db.get_job(job.id)["error"]["message"]
        assert not plugin.after_refused_upload.called

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_plugin_failing_on_a_refused_file_keeps_the_refusal_as_the_error(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        helpers.call_action("resource_patch", id=data["metadata"]["resource_id"], url_type="upload")
        plugin = mock.Mock(**{"after_refused_upload.side_effect": RuntimeError("The storage is down")})

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,z\n7,8\n")), \
                mock.patch.object(jobs, "PluginImplementations", return_value=[plugin]):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert "Missing from the file: y. Not in the table: z." in db.get_job(job.id)["error"]["message"]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_loaded_file_without_a_data_timestamp_clears_the_old_one(self, cli, data):
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action("resource_patch", id=resource_id, data_timestamp="2024-05-01T10:30:00")

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert not helpers.call_action("resource_show", id=resource_id).get("data_timestamp")

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_csv_rows_load_in_batches(self, cli, data, monkeypatch):
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        messages = [log["message"] for log in db.get_job(job.id)["logs"]]
        assert [m for m in messages if m.startswith("Loaded ") and m.endswith(" rows")] == [
            "Loaded 1 rows", "Loaded 3 rows", "Loaded 5 rows"
        ]
        assert stored_rows(data["metadata"]["resource_id"], ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_read_only_csv_load_records_progress(self, cli, data):
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert db.get_job(job.id)["metadata"]["progress"] == {
            "phase": "complete",
            "file_hash": mock.ANY,
            "percent": 100,
            "rows_loaded": 5,
            "rows_skipped": 0,
            "rows_total": None,
            "errors_count": 0,
            "first_errors": [],
            "validation": True,
        }

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_progress_is_saved_after_each_chunk(self, cli, data, monkeypatch):
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with saved_progress() as saved, mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        loading = [progress for progress in saved if progress["phase"] == "loading"]
        assert [progress["rows_loaded"] for progress in loading] == [0, 1, 3, 5]
        assert [progress["percent"] for progress in loading] == [0, 99, 99, 99]
        assert db.get_job(job.id)["metadata"]["progress"]["phase"] == "complete"

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_progress_saves_errors_after_the_first_chunk(self, cli, data, monkeypatch):
        monkeypatch.setattr(column_types, "CHUNK_ROWS", 2)
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        rows = b"x,y\n1,bad1\n2,4\n3,6\n"
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with saved_progress() as saved, mock.patch("ckanext.xloader.jobs.get_response", response_with(rows)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        loading = [progress for progress in saved if progress["phase"] == "loading"]
        assert loading[1]["rows_loaded"] == 0
        assert loading[1]["errors_count"] == 1
        assert loading[1]["first_errors"][0]["row"] == 2
        assert loading[1]["first_errors"][0]["column"] == "y"
        assert db.get_job(job.id)["metadata"]["progress"]["phase"] == "complete"

    def test_standard_load_progress_has_no_percentage(self, cli, data):
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        progress = db.get_job(job.id)["metadata"]["progress"]
        assert progress["phase"] == "complete"
        assert progress["percent"] is None
        assert progress["validation"] is False

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_progress_keeps_the_first_three_validation_errors(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        rows = b"x,y\n" + b"".join(f"{index},bad{index}\n".encode() for index in range(1, 8))
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(rows)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        progress = db.get_job(job.id)["metadata"]["progress"]
        assert progress["phase"] == "complete"
        assert progress["percent"] == 100
        assert progress["rows_loaded"] == 0
        assert progress["rows_skipped"] == 7
        assert progress["errors_count"] == 7
        assert [(error["row"], error["column"]) for error in progress["first_errors"]] == [
            (2, "y"),
            (3, "y"),
            (4, "y"),
        ]
        assert all(set(error) == {"row", "column", "error"} for error in progress["first_errors"])

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_job_that_finds_the_same_file_keeps_the_last_result(self, cli, data, create_with_upload):
        def load(resource_id, content):
            data["metadata"].update(resource_id=resource_id, ignore_hash=False)
            job = self.enqueue(jobs.xloader_data_into_datastore, [data])
            with mock.patch("ckanext.xloader.jobs.get_response", response_with(content)):
                cli.invoke(ckan, ["jobs", "worker", "--burst"])
            return db.get_job(job.id)

        resource_id = data["metadata"]["resource_id"]
        other = create_with_upload("x\n7\n", "other.csv", url="http://data", package_id=factories.Dataset()["id"])
        load(resource_id, b"x,y\n1,2\n2,4\n")
        loaded = load(resource_id, b"x,y\n1,2\n2,bad\n3,6\n")["metadata"]["progress"]
        load(other["id"], b"x\n7\n")

        again = load(resource_id, b"x,y\n1,2\n2,bad\n3,6\n")

        assert any("hasn't changed" in log["message"] for log in again["logs"])
        assert (loaded["phase"], loaded["rows_loaded"], loaded["errors_count"]) == ("complete", 2, 1)
        assert again["metadata"]["progress"] == loaded

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    @pytest.mark.parametrize("has_table", [False, True])
    def test_the_file_of_a_newer_load_stays_in_the_table(self, data, has_table):
        """Two workers: the newer load starts while the older one has read its file and not yet saved the rows."""
        if has_table:
            load_now(data, b"x,y\n0,0\n")
        files = {"older": b"x,y\n1,2\n2,4\n", "newer": b"x,y\n5,6\n"}
        newer_progress = JobProgress(None)
        shown_while_waiting = []
        older_has_read = threading.Event()
        newer_ended = threading.Event()
        check_columns = jobs._check_columns

        def load(progress):
            try:
                jobs.xloader_data_into_datastore_(data, None, logging.getLogger(__name__), progress=progress)
            finally:
                model.Session.remove()

        def load_newer():
            try:
                load(newer_progress)
            finally:
                newer_ended.set()

        def pause_older(*args):
            if threading.current_thread().name == "older":
                older_has_read.set()
                wait_for_turn_or(newer_ended)
                shown_while_waiting.append(dict(newer_progress.data))
            check_columns(*args)

        def get_content(download_url, headers):
            return response_with(files[threading.current_thread().name])(download_url, headers)

        with mock.patch("ckanext.xloader.jobs.get_response", get_content), \
                mock.patch("ckanext.xloader.jobs._check_columns", pause_older):
            older = threading.Thread(target=load, args=(JobProgress(None),), name="older")
            newer = threading.Thread(target=load_newer, name="newer")
            older.start()
            assert older_has_read.wait(20)
            newer.start()
            older.join(30)
            newer.join(30)

        assert stored_rows(data["metadata"]["resource_id"], ["x", "y"]) == [(5, 6)]
        assert shown_while_waiting == [{}]

    def test_a_job_does_not_keep_the_result_of_another_file(self, cli, data):
        """The command line loads a file without a job, so no progress is saved for it."""
        replaced, current = b"x,y\n1,2\n2,4\n", b"x,y\n5,6\n"
        data["metadata"]["ignore_hash"] = False
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(replaced)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        load_now(data, current)

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(current)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        again = db.get_job(job.id)
        assert any("hasn't changed" in log["message"] for log in again["logs"])
        assert "progress" not in again["metadata"]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_progress_truncates_a_long_invalid_value(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        bad = "9" * 5000
        rows = f"x,y\n1,2\n2,{bad}\n3,6\n".encode()
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(rows)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        progress = db.get_job(job.id)["metadata"]["progress"]
        assert progress["phase"] == "complete"
        assert progress["rows_loaded"] == 2
        assert progress["errors_count"] == 1
        error = progress["first_errors"][0]
        assert set(error) == {"row", "column", "error"}
        assert error["row"] == 3
        assert error["column"] == "y"
        assert len(error["error"]) == 200
        assert bad not in error["error"]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_a_failed_progress_save_does_not_stop_the_load(self, cli, data):
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch(
                "ckanext.xloader.db.set_job_metadata",
                side_effect=sa.exc.OperationalError("SELECT 1", {}, Exception("jobs db down"))), \
                mock.patch("ckanext.xloader.progress.log.warning") as warning, \
                mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert warning.called
        assert db.get_job(job.id)["status"] == "complete"
        assert stored_rows(data["metadata"]["resource_id"], ["x", "y"]) == [
            (1, 2), (2, 4), (3, 6), (4, 8), (5, 10)
        ]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    @pytest.mark.parametrize("suffix", ["gz", "zip"])
    def test_read_only_compressed_csv_loads_and_records_progress(self, cli, data, create_with_upload, suffix):
        content = b"x,y\n1,2\n2,4\n"
        if suffix == "gz":
            compressed = gzip.compress(content)
        else:
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, "w") as archive:
                archive.writestr("data.csv", content)
            compressed = buffer.getvalue()
        resource = create_with_upload(
            compressed, f"data.csv.{suffix}", url="http://data",
            package_id=factories.Dataset()["id"], format="CSV",
        )
        data["metadata"]["resource_id"] = resource["id"]
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(compressed)):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert stored_rows(resource["id"], ["x", "y"]) == [(1, 2), (2, 4)]
        progress = db.get_job(job.id)["metadata"]["progress"]
        assert progress["phase"] == "complete"
        assert progress["rows_loaded"] == 2

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_retry_saves_the_new_job_id_on_the_task(self, cli, data):
        first = self.enqueue(jobs.xloader_data_into_datastore, [data])
        helpers.call_action(
            "task_status_update",
            context={},
            entity_id=data["metadata"]["resource_id"],
            entity_type="resource",
            task_type="xloader",
            key="xloader",
            value=json.dumps({"job_id": first.id, "submitted": "2026-12-01 10:00:00"}),
            error="{}",
            state="pending",
        )
        retried = []
        enqueue_job = jobs.enqueue_job

        def record_enqueue(*args, **kwargs):
            job = enqueue_job(*args, **kwargs)
            retried.append(job.id)
            return job

        downloads = []
        saved = []

        def fail_then_load(*args, **kwargs):
            downloads.append(1)
            if len(downloads) == 1:
                raise jobs.XLoaderTimeoutError('Connection timed out after 30s')
            tmp_file = tempfile.NamedTemporaryFile(mode='w+', delete=False, suffix='.csv')
            tmp_file.write(_TEST_FILE_CONTENT)
            tmp_file.flush()
            return (tmp_file, 'd44fa65eda3675e11710682fdb5f1648')

        def deliver(result_url, api_key, job_dict):
            toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict))
            task = helpers.call_action(
                "task_status_show",
                context={"ignore_auth": True},
                entity_id=data["metadata"]["resource_id"],
                task_type="xloader",
                key="xloader",
            )
            saved.append((task["state"], json.loads(task["value"])["job_id"]))
            return True

        with mock.patch("ckanext.xloader.jobs.enqueue_job", record_enqueue), \
                mock.patch("ckanext.xloader.jobs._download_resource_data", fail_then_load), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", deliver):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert len(retried) == 1
        assert retried[0] != first.id
        assert saved[:3] == [("running", first.id), ("pending", retried[0]), ("running", retried[0])]
        assert saved[-1] == ("complete", retried[0])
        status = helpers.call_action("xloader_status", resource_id=data["metadata"]["resource_id"])
        assert status["submitted"] == "2026-12-01 10:00:00"
        assert db.get_job(retried[0])["metadata"]["progress"]["phase"] == "complete"

    def test_a_file_replaced_before_its_load_starts_is_loaded_once(self, cli, data):
        """A second load would find the same file, stop, and hide the result of the first one."""
        task = {"entity_id": data["metadata"]["resource_id"], "task_type": "xloader", "key": "xloader"}
        # submitted for an earlier file
        data["metadata"]["task_created"] = "2000-01-01T00:00:00"
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        helpers.call_action(
            "task_status_update", entity_type="resource", value=json.dumps({"job_id": job.id}), error="{}",
            state="pending", **task)

        def deliver(result_url, api_key, job_dict):
            toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict))
            return True

        with mock.patch("ckanext.xloader.jobs.get_response", get_response), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", deliver), \
                mock.patch("ckanext.xloader.utils.get_xloader_user_apitoken", return_value="token"), \
                mock.patch("ckanext.xloader.action.enqueue_job", return_value=mock.Mock(id="extra")) as enqueue_mock:
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        enqueue_mock.assert_not_called()
        current = helpers.call_action("task_status_show", **task)
        assert current["state"] == "complete"
        assert json.loads(current["value"]) == {"job_id": job.id}

    def test_a_load_keeps_the_date_of_a_file_replaced_meanwhile(self, cli, data):
        resource_id = data["metadata"]["resource_id"]

        def replace_file_while_loading(download_url, headers):
            helpers.call_action("resource_patch", id=resource_id, last_modified="2100-01-01T00:00:00")
            return get_response(download_url, headers)

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", replace_file_while_loading), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", return_value=True), \
                mock.patch("ckanext.xloader.utils.get_xloader_user_apitoken", return_value="token"), \
                mock.patch("ckanext.xloader.action.enqueue_job", return_value=mock.Mock(id="newer")):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        resource = helpers.call_action("resource_show", id=resource_id)
        assert resource["datastore_active"]
        assert resource["last_modified"] == "2100-01-01T00:00:00"

    def test_a_replaced_file_stops_the_retries_of_the_older_load(self, cli, data):
        """A retry would run after the newer load and hide its result."""
        task = {
            "entity_id": data["metadata"]["resource_id"],
            "entity_type": "resource",
            "task_type": "xloader",
            "key": "xloader",
            "error": "{}",
        }
        older = self.enqueue(jobs.xloader_data_into_datastore, [data])

        def replace_file_then_fail(*args, **kwargs):
            helpers.call_action(
                "task_status_update", value=json.dumps({"job_id": "newer"}), state="pending", **task)
            raise jobs.XLoaderTimeoutError('Connection timed out after 30s')

        with mock.patch("ckanext.xloader.jobs._download_resource_data", replace_file_then_fail), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", return_value=True), \
                mock.patch("ckanext.xloader.jobs.enqueue_job") as enqueue_mock:
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        enqueue_mock.assert_not_called()
        assert db.get_job(older.id)["status"] == "error"

    @pytest.mark.parametrize("fails", [False, True])
    def test_a_file_replaced_during_a_load_keeps_its_own_waiting_job(self, cli, data, fails):
        """The old file's result isn't shown for the new one, and the new file isn't queued twice."""
        task = {
            "entity_id": data["metadata"]["resource_id"],
            "entity_type": "resource",
            "task_type": "xloader",
            "key": "xloader",
            "error": "{}",
            "state": "pending",
        }
        # the file is newer than the first job
        data["metadata"]["task_created"] = "2000-01-01T00:00:00"
        first = self.enqueue(jobs.xloader_data_into_datastore, [data])
        helpers.call_action("task_status_update", value=json.dumps({"job_id": first.id}), **task)

        def replace_file_while_loading(download_url, headers):
            current = helpers.call_action(
                "task_status_show", entity_id=task["entity_id"], task_type="xloader", key="xloader")
            assert current["state"] == "running"
            helpers.call_action(
                "task_status_update", id=current["id"], value=json.dumps({"job_id": "newer"}), **task)
            if fails:
                raise JobError("Bad file")
            return get_response(download_url, headers)

        def deliver(result_url, api_key, job_dict):
            toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict))
            return True

        with mock.patch("ckanext.xloader.jobs.get_response", replace_file_while_loading), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", deliver), \
                mock.patch("ckanext.xloader.utils.get_xloader_user_apitoken", return_value="token"), \
                mock.patch("ckanext.xloader.action.enqueue_job", return_value=mock.Mock(id="extra")) as enqueue_mock:
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert db.get_job(first.id)["status"] == ("error" if fails else "complete")
        current = helpers.call_action(
            "task_status_show", entity_id=task["entity_id"], task_type="xloader", key="xloader")
        assert current["state"] == "pending"
        assert json.loads(current["value"]) == {"job_id": "newer"}
        enqueue_mock.assert_not_called()

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_dta_progress_uses_header_rows_and_counts_failed_rows(
        self, cli, data, create_with_upload, tmp_path, monkeypatch
    ):
        from ckanext.tabledesigner.datastore import create_table

        monkeypatch.setattr(stata, "CHUNK_ROWS", 2)
        first, second = tmp_path / "first.dta", tmp_path / "second.dta"
        pd.DataFrame({"year": [2020]}).to_stata(first, write_index=False, version=118)
        pd.DataFrame({"year": [2020, 2030, 2021, 2040]}).to_stata(second, write_index=False, version=118)
        resource = create_with_upload(
            first.read_bytes(), "survey.dta", url="http://data", package_id=factories.Dataset()["id"], format="DTA"
        )
        data["metadata"]["resource_id"] = resource["id"]
        create_table(resource["id"], [
            {"id": "year", "type": "int8", "tdtype": "integer", "tdpkreq": "", "tdmaximum": "2022"},
        ], {"ignore_auth": True})

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with saved_progress() as saved, \
                mock.patch("ckanext.xloader.jobs.get_response", response_with(second.read_bytes())):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        loading = [progress for progress in saved if progress["phase"] == "loading"]
        assert [progress["percent"] for progress in loading] == [0, 50, 99]
        progress = db.get_job(job.id)["metadata"]["progress"]
        assert progress["phase"] == "complete"
        assert progress["percent"] == 100
        assert progress["rows_total"] == 4
        assert progress["rows_loaded"] == 2
        assert progress["errors_count"] == 2

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_superseded_ignore_hash_job_skips_reload_and_keeps_report(self, data):
        resource_id = data["metadata"]["resource_id"]
        helpers.call_action(
            "task_status_update",
            entity_id=resource_id,
            entity_type="resource",
            task_type="xloader",
            key="xloader",
            value=json.dumps({"job_id": "newer"}),
            error="{}",
            state="complete",
        )
        data["metadata"]["ignore_hash"] = True
        plugin, captured = capture_report_plugin()

        with mock.patch("ckanext.xloader.jobs.get_response") as download, \
                mock.patch("ckanext.xloader.jobs.PluginImplementations", return_value=[plugin]):
            jobs.xloader_data_into_datastore_(
                data, {"job_id": "older", "metadata": data["metadata"]}, logging.getLogger(__name__)
            )

        download.assert_not_called()
        assert captured == []

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_job_marks_complete_before_releasing_take_turn(self, cli, data):
        real_take_turn = jobs.loader.take_turn
        seen_before_release = {}
        job = self.enqueue(jobs.xloader_data_into_datastore, [data])

        @contextlib.contextmanager
        def check_before_release(resource_id):
            with real_take_turn(resource_id):
                yield
                record = db.get_job(job.id)
                seen_before_release["status"] = record["status"]
                seen_before_release["phase"] = record["metadata"]["progress"]["phase"]

        with mock.patch("ckanext.xloader.jobs.loader.take_turn", check_before_release), \
                mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert seen_before_release == {"status": "complete", "phase": "complete"}

    def test_retry_aborts_when_hook_callback_fails(self, cli, data):
        first = self.enqueue(jobs.xloader_data_into_datastore, [data])
        task_key = {"entity_id": data["metadata"]["resource_id"], "task_type": "xloader", "key": "xloader"}
        helpers.call_action(
            "task_status_update",
            entity_type="resource",
            value=json.dumps({"job_id": first.id, "submitted": "2026-12-01 10:00:00"}),
            error="{}",
            state="pending",
            **task_key
        )
        callbacks = []

        def fail_pending_hook(result_url, api_key, job_dict):
            callbacks.append((job_dict.get("status"), job_dict.get("job_id"), job_dict.get("previous_job_id")))
            if job_dict.get("status") == "pending":
                return False
            toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict))
            return True

        with mock.patch(
            "ckanext.xloader.jobs._download_resource_data",
            side_effect=jobs.XLoaderTimeoutError("Connection timed out after 30s"),
        ), mock.patch("ckanext.xloader.jobs.callback_xloader_hook", fail_pending_hook), \
                mock.patch("ckanext.xloader.jobs.enqueue_job") as enqueue_mock:
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        enqueue_mock.assert_not_called()
        assert db.get_job(first.id)["status"] == "error"
        assert callbacks[-1] == ("error", first.id, None)
        task_status = helpers.call_action("task_status_show", **task_key)
        assert task_status["state"] == "error"
        assert json.loads(task_status["value"])["job_id"] == first.id

    def test_retry_marks_task_errored_when_enqueue_raises(self, cli, data):
        first = self.enqueue(jobs.xloader_data_into_datastore, [data])
        task_key = {"entity_id": data["metadata"]["resource_id"], "task_type": "xloader", "key": "xloader"}
        helpers.call_action(
            "task_status_update",
            entity_type="resource",
            value=json.dumps({"job_id": first.id, "submitted": "2026-12-01 10:00:00"}),
            error="{}",
            state="pending",
            **task_key
        )

        def deliver(result_url, api_key, job_dict):
            return bool(toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict)))

        with mock.patch(
            "ckanext.xloader.jobs._download_resource_data",
            side_effect=jobs.XLoaderTimeoutError("Connection timed out after 30s"),
        ), mock.patch("ckanext.xloader.jobs.callback_xloader_hook", deliver), \
                mock.patch("ckanext.xloader.jobs.enqueue_job", side_effect=RuntimeError("redis down")):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert db.get_job(first.id)["status"] == "error"
        task_status = helpers.call_action("task_status_show", **task_key)
        assert task_status["state"] == "error"
        assert task_status["error"] == "redis down"
        assert json.loads(task_status["value"]) == {
            "job_id": first.id,
            "submitted": "2026-12-01 10:00:00",
        }

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_retry_enqueue_failure_keeps_progress_and_first_errors(
        self, cli, data, create_with_upload
    ):
        from psycopg2 import errors as pg_errors
        from ckanext.tabledesigner.datastore import create_table

        resource = create_with_upload(
            b"year\n2020\n2030\n2021\n2022\n",
            "survey.csv",
            url="http://data",
            package_id=factories.Dataset()["id"],
            format="CSV",
        )
        create_table(resource["id"], [
            {"id": "year", "type": "int8", "tdtype": "integer", "tdpkreq": "", "tdmaximum": "2022"},
        ], {"ignore_auth": True})
        data["metadata"]["resource_id"] = resource["id"]
        first = self.enqueue(jobs.xloader_data_into_datastore, [data])
        helpers.call_action(
            "task_status_update",
            entity_type="resource",
            entity_id=resource["id"],
            task_type="xloader",
            key="xloader",
            value=json.dumps({"job_id": first.id, "submitted": "2026-12-01 10:00:00"}),
            error="{}",
            state="pending",
        )

        def fail_after_first_error(resource_id, chunks, logger, on_error=None, on_progress=None):
            if on_error:
                on_error({"row": 3, "column": "year", "value": "2030", "error": "Above maximum: 2022"})
            if on_progress:
                on_progress(1, 1, 1)
            raise pg_errors.DeadlockDetected("deadlock detected")

        def deliver(result_url, api_key, job_dict):
            return bool(toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict)))

        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"year\n2020\n2030\n2021\n2022\n")), \
                mock.patch("ckanext.xloader.jobs.loader.replace_rows", fail_after_first_error), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", deliver), \
                mock.patch("ckanext.xloader.jobs.enqueue_job", side_effect=RuntimeError("redis down")):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        status = helpers.call_action("xloader_status", resource_id=resource["id"])
        assert status["status"] == "error"
        assert status["job_id"] == first.id
        assert status["error"] == "redis down"
        progress = status["task_info"]["metadata"]["progress"]
        assert progress["errors_count"] == 1
        assert progress["first_errors"][0]["row"] == 3
        assert progress["first_errors"][0]["column"] == "year"

    def test_superseded_job_does_not_retry_after_separate_session_submit(self, cli, data):
        from ckan import model
        from ckanext.xloader import action as xloader_action

        resource_id = data["metadata"]["resource_id"]
        older = self.enqueue(jobs.xloader_data_into_datastore, [data])
        xloader_action._save_pending_task(model, resource_id, older.id, "2026-12-01 10:00:00")

        def submit_newer_in_separate_session_then_timeout(*args, **kwargs):
            # Simulates a separate web process submitting a newer job while older holds a cached TaskStatus.
            xloader_action._save_pending_task(model, resource_id, "newer", "2026-12-02 10:00:00")
            raise jobs.XLoaderTimeoutError("Connection timed out after 30s")

        def deliver(result_url, api_key, job_dict):
            return bool(toolkit.get_action("xloader_hook")({"ignore_auth": True}, dict(job_dict)))

        with mock.patch("ckanext.xloader.jobs._download_resource_data", submit_newer_in_separate_session_then_timeout), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", deliver), \
                mock.patch("ckanext.xloader.jobs.enqueue_job") as enqueue_mock:
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        enqueue_mock.assert_not_called()
        assert db.get_job(older.id)["status"] == "error"
        task_status = helpers.call_action(
            "task_status_show", entity_id=resource_id, task_type="xloader", key="xloader"
        )
        assert task_status["state"] == "pending"
        assert json.loads(task_status["value"])["job_id"] == "newer"

    def test_callback_xloader_hook_returns_false_when_hook_rejects_stale_job(self):
        fake_response = mock.MagicMock(status_code=200)
        fake_response.json.return_value = {"success": True, "result": False}
        with mock.patch("ckanext.xloader.jobs.requests.post", return_value=fake_response):
            assert jobs.callback_xloader_hook(
                "http://test.ckan.net/api/3/action/xloader_hook",
                "token",
                {"status": "pending", "job_id": "retry-1"},
            ) is False

        fake_response.json.return_value = {"success": True, "result": True}
        with mock.patch("ckanext.xloader.jobs.requests.post", return_value=fake_response):
            assert jobs.callback_xloader_hook(
                "http://test.ckan.net/api/3/action/xloader_hook",
                "token",
                {"status": "pending", "job_id": "retry-1"},
            ) is True

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_replacing_file_while_analyzing_keeps_upload_url_type_for_newer_file(
        self, cli, data, create_with_upload
    ):
        from ckanext.tabledesigner.datastore import create_table

        resource = create_with_upload(
            b"year\n2020\n", "first.csv", url="http://data", package_id=factories.Dataset()["id"], format="CSV"
        )
        helpers.call_action("resource_patch", id=resource["id"], last_modified="2026-12-01T10:00:00")
        create_table(resource["id"], [
            {"id": "year", "type": "int8", "tdtype": "integer", "tdpkreq": ""},
        ], {"ignore_auth": True})
        data["metadata"]["resource_id"] = resource["id"]

        def replace_with_newer_upload(download_url, headers):
            helpers.call_action(
                "resource_patch",
                id=resource["id"],
                url_type="upload",
                last_modified="2026-12-02T10:00:00",
            )
            return response_with(b"year\n2020\n")(download_url, headers)

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", replace_with_newer_upload), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", return_value=True):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        updated = helpers.call_action("resource_show", id=resource["id"])
        assert updated["url_type"] == "upload"
        assert updated["last_modified"] == "2026-12-02T10:00:00"

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_replacing_file_during_first_load_leaves_newer_file_for_its_own_load(
        self, cli, data, create_with_upload
    ):
        resource = create_with_upload(
            b"a,b\n1,2\n", "first.csv", url="http://data", package_id=factories.Dataset()["id"], format="CSV"
        )
        helpers.call_action("resource_patch", id=resource["id"], last_modified="2026-12-01T10:00:00")
        data["metadata"]["resource_id"] = resource["id"]

        def replace_with_different_columns(download_url, headers):
            helpers.call_action(
                "resource_patch",
                id=resource["id"],
                url_type="upload",
                last_modified="2026-12-02T10:00:00",
            )
            return response_with(b"a,b\n1,2\n")(download_url, headers)

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", replace_with_different_columns), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", return_value=True):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        after_first = helpers.call_action("resource_show", id=resource["id"])
        assert after_first["url_type"] == "upload"
        assert not after_first.get("datastore_active")
        assert jobs._table_fields(resource["id"]) is None

        # The newer upload now creates the table with its own columns and becomes tabledesigner-ro.
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,y\n10,20\n")), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", return_value=True):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        after_second = helpers.call_action("resource_show", id=resource["id"])
        assert after_second["url_type"] == "tabledesigner-ro"
        assert after_second["datastore_active"] is True
        info = helpers.call_action("datastore_info", id=resource["id"])
        assert [(f["id"], f["type"]) for f in info["fields"]] == [("x", "int8"), ("y", "int8")]

    def test_set_read_only_if_current_rolls_back_session_when_update_raises(self, create_with_upload):
        from ckan import model

        resource = create_with_upload(
            b"a\n1\n", "first.csv", url="http://data", package_id=factories.Dataset()["id"], format="CSV"
        )
        helpers.call_action("resource_patch", id=resource["id"], last_modified="2026-12-01T10:00:00")
        resource = helpers.call_action("resource_show", id=resource["id"])

        with mock.patch("ckanext.xloader.jobs.update_resource", side_effect=RuntimeError("patch failed")), \
                mock.patch.object(model.Session, "rollback", wraps=model.Session.rollback) as rollback:
            with pytest.raises(RuntimeError, match="patch failed"):
                jobs._set_read_only_if_current(resource, {"url_type": "tabledesigner-ro"})

        assert rollback.called

    def test_xloader_ignore_hash(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Express Load completed" in stdout

        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Copying to database..." in stdout
            assert "Express Load completed" in stdout

        data["metadata"]["ignore_hash"] = False
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Ignoring resource - the file hash hasn't changed" in stdout

    def test_data_too_big_error_if_content_length_bigger_than_config(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_large_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Data too large to load into Datastore:" in stdout

    @pytest.mark.ckan_config("ckanext.xloader.max_excerpt_lines", 1)
    def test_data_max_excerpt_lines_config(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_large_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Loading excerpt of ~1 lines to DataStore." in stdout

        resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
        assert resource["datastore_contains_all_records_of_source_file"] is False

    def test_data_with_rq_job_timeout(self, cli, data):
        file_suffix = 'multiplication_2.csv'
        self.enqueue(jobs.xloader_data_into_datastore, [data], rq_kwargs=dict(timeout=2))
        with mock.patch("ckanext.xloader.jobs.get_response", get_large_data_response):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output
            assert "Job timed out after" in stdout
            for f in _get_temp_files():
                # make sure that the tmp file has been closed/deleted in job timeout exception handling
                assert file_suffix not in f

    @pytest.mark.parametrize("error_type,should_retry", [
        # Retryable errors from RETRYABLE_ERRORS
        ("DeadlockDetected", True),
        ("LockNotAvailable", True),
        ("ObjectInUse", True),
        ("XLoaderTimeoutError", True),
        # Retryable HTTP errors (status codes from is_retryable_error)
        ("HTTPError_408", True),
        ("HTTPError_429", True),
        ("HTTPError_502", True),
        ("HTTPError_503", True),
        ("HTTPError_504", True),
        ("HTTPError_507", True),
        ("HTTPError_522", True),
        ("HTTPError_524", True),
        # Non-retryable HTTP errors
        ("HTTPError_400", False),
        ("HTTPError_404", False),
        ("HTTPError_403", False),
        ("HTTPError_500", False),
        # Other non-retryable errors (not in RETRYABLE_ERRORS)
        ("ValueError", False),
        ("TypeError", False),
    ])
    def test_retry_behavior(self, cli, data, error_type, should_retry):
        """Test retry behavior for different error types."""

        def create_mock_error(error_type):
            if error_type == "DeadlockDetected":
                from psycopg2 import errors
                return errors.DeadlockDetected()
            elif error_type == "LockNotAvailable":
                from psycopg2 import errors
                return errors.LockNotAvailable()
            elif error_type == "ObjectInUse":
                from psycopg2 import errors
                return errors.ObjectInUse()
            elif error_type == "XLoaderTimeoutError":
                return jobs.XLoaderTimeoutError('Connection timed out after 30s')
            elif error_type.startswith("HTTPError_"):
                status_code = int(error_type.split("_")[1])
                return jobs.HTTPError("HTTP Error", status_code=status_code, request_url="test", response=None)
            elif error_type == "ValueError":
                return ValueError("Test error")
            elif error_type == "TypeError":
                return TypeError("Test error")

        def mock_download_with_error(*args, **kwargs):
            if not hasattr(mock_download_with_error, 'call_count'):
                mock_download_with_error.call_count = 0
            mock_download_with_error.call_count += 1

            if mock_download_with_error.call_count == 1:
                # First call - raise the test error
                raise create_mock_error(error_type)
            elif should_retry:
                # Second call - return successful response only if retryable
                import tempfile
                tmp_file = tempfile.NamedTemporaryFile(mode='w+', delete=False, suffix='.csv')
                tmp_file.write(_TEST_FILE_CONTENT)
                tmp_file.flush()
                return (tmp_file, 'd44fa65eda3675e11710682fdb5f1648')
            else:
                # Non-retryable errors should not get a second chance
                raise create_mock_error(error_type)

        self.enqueue(jobs.xloader_data_into_datastore, [data])

        with mock.patch("ckanext.xloader.jobs._download_resource_data", mock_download_with_error), \
                mock.patch("ckanext.xloader.jobs.callback_xloader_hook", return_value=True):
            stdout = cli.invoke(ckan, ["jobs", "worker", "--burst"]).output

            if should_retry:
                # Check that retry was attempted
                assert "Job failed due to temporary error" in stdout
                assert "retrying" in stdout
                assert "Express Load completed" in stdout
                # Verify resource was successfully loaded after retry
                resource = helpers.call_action("resource_show", id=data["metadata"]["resource_id"])
                assert resource["datastore_contains_all_records_of_source_file"]
            else:
                # Check that job failed without retry - should have error messages
                assert "xloader error:" in stdout or "error" in stdout.lower()
                assert "Express Load completed" not in stdout


@pytest.mark.usefixtures("clean_db")
class TestSetResourceMetadata(object):
    def test_simple(self):
        resource = factories.Resource()

        jobs.set_resource_metadata(
            {
                "datastore_contains_all_records_of_source_file": True,
                "datastore_active": True,
                "ckan_url": "http://www.ckan.org/",
                "resource_id": resource["id"],
            }
        )

        resource = helpers.call_action("resource_show", id=resource["id"])
        assert resource["datastore_contains_all_records_of_source_file"]
        assert resource["datastore_active"]
        assert resource["ckan_url"] == "http://www.ckan.org/"


class TestValidationErrorFormatting(object):
    def test_format_row_errors_branches(self):
        col_types = {"label": "text", "age": "bigint", "code": "text"}

        assert _format_row_errors(
            3, {"code": "A", "age": "150"}, "P0001", 'TAB-DELIMITED\tcode\tBad code\tage\tAbove maximum: "100"', col_types, []
        ) == [
            {"row": 3, "column": "code", "value": "A", "error": "Bad code"},
            {"row": 3, "column": "age", "value": "150", "error": 'Above maximum: "100"'},
        ]

        assert _format_row_errors(
            4, {"code": "A", "age": "10"}, "23505", "duplicate key value violates unique constraint", col_types, ["code"]
        ) == [{"row": 4, "column": "code", "value": "A", "error": "Duplicate primary key"}]

        assert _format_row_errors(
            4, {"code": "A", "age": "10"}, "23505", "duplicate key value", col_types, []
        ) == [{"row": 4, "column": "", "value": "", "error": "duplicate key value"}]

        # Prefers non-text column when both text and bigint carry the same invalid string.
        assert _format_row_errors(
            5, {"label": "oops", "age": "oops"}, "22P02", 'invalid input syntax for type bigint: "oops"', col_types, []
        ) == [{"row": 5, "column": "age", "value": "oops", "error": 'invalid input syntax for type bigint: "oops"'}]

        # Matches Postgres `value "..."` syntax (e.g. out-of-range numeric) and unknown SQLSTATE fallback.
        assert _format_row_errors(
            6, {"age": "999999999999999999999"}, "22003", 'value "999999999999999999999" is out of range for type bigint', col_types, []
        ) == [{"row": 6, "column": "age", "value": "999999999999999999999", "error": 'value "999999999999999999999" is out of range for type bigint'}]

        assert _format_row_errors(
            7, {"age": "1"}, "23514", "new row violates check constraint", col_types, []
        ) == [{"row": 7, "column": "", "value": "", "error": "new row violates check constraint"}]

    def test_report_writer_escapes_excel_formulas_and_cleans_up_on_error(self):
        with ValidationReportWriter() as writer:
            writer.write({"row": 2, "column": "note", "value": "=SUM(A1:A2)", "error": "Bad"})
            writer.write({"row": 3, "column": "note", "value": "+cmd|' /C calc'!A0", "error": "Bad"})
            writer.write({"row": 4, "column": "note", "value": "@foo", "error": "Bad"})
            writer.write({"row": 5, "column": "age", "value": "-5", "error": 'Below minimum: "0"'})
            writer.write({"row": 6, "column": "share", "value": "-12.5", "error": 'Below minimum: "0"'})
            path = writer.finish()
            with open(path, encoding="utf-8-sig", newline="") as report:
                rows = list(csv.DictReader(report))

        assert not os.path.exists(path)
        assert [row["value"] for row in rows] == ["'=SUM(A1:A2)", "'+cmd|' /C calc'!A0", "'@foo", "-5", "-12.5"]

        leaked_path = None
        with pytest.raises(RuntimeError, match="boom"):
            with ValidationReportWriter() as writer:
                writer.write({"row": 2, "column": "x", "value": "bad", "error": "err"})
                leaked_path = writer.path
                assert os.path.exists(leaked_path)
                raise RuntimeError("boom")
        assert leaked_path is not None
        assert not os.path.exists(leaked_path)
