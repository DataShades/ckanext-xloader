# encoding: utf-8

import pytest
import io
import logging
import os

from datetime import date, datetime
from decimal import Decimal

import pandas as pd
import sqlalchemy as sa
from requests import Response

from ckan.cli.cli import ckan
from ckan.plugins import toolkit
from ckan.tests import helpers, factories

from unittest import mock

from ckanext.datastore.backend.postgres import get_read_engine
from ckanext.xloader import column_types, db, jobs
from ckanext.xloader.job_exceptions import JobError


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
    def test_refused_dta_rows_keep_the_resource_details(self, cli, data, create_with_upload, tmp_path):
        first, second = tmp_path / "first.dta", tmp_path / "second.dta"
        pd.DataFrame({"year": [2020]}).to_stata(first, write_index=False, version=118, data_label="Survey 2022")
        pd.DataFrame({"year": ["unknown"]}).to_stata(second, write_index=False, version=118, data_label="Survey 2023")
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

        assert "Could not load rows 1 to 1" in db.get_job(job.id)["error"]["message"]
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
    def test_refused_row_keeps_the_old_rows(self, cli, data):
        self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", get_response):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])
        resource_id = data["metadata"]["resource_id"]

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"x,y\n7,8\n9,ten\n")):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert "Could not load rows 1 to 2" in db.get_job(job.id)["error"]["message"]
        assert stored_rows(resource_id, ["x", "y"]) == [(1, 2), (2, 4), (3, 6), (4, 8), (5, 10)]

    @needs_table_designer
    @pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    def test_row_breaking_a_table_designer_rule_is_refused_with_the_problem(self, cli, data):
        from ckanext.tabledesigner.datastore import create_table

        resource_id = data["metadata"]["resource_id"]
        create_table(resource_id, [
            {"id": "name", "type": "text", "tdtype": "text", "tdpkreq": ""},
            {"id": "sex", "type": "text", "tdtype": "choice", "tdchoices": ["Female", "Male"], "tdpkreq": ""},
        ], {"ignore_auth": True})
        helpers.call_action("datastore_upsert", resource_id=resource_id, method="insert", force=True,
                            records=[{"name": "Ana", "sex": "Female"}])

        job = self.enqueue(jobs.xloader_data_into_datastore, [data])
        with mock.patch("ckanext.xloader.jobs.get_response", response_with(b"name,sex\nBo,Male\nCy,Other\n")):
            cli.invoke(ckan, ["jobs", "worker", "--burst"])

        assert 'Could not load rows 1 to 2: sex: Invalid choice: "Other"' in db.get_job(job.id)["error"]["message"]
        assert stored_rows(resource_id, ["name", "sex"]) == [("Ana", "Female")]

    @needs_table_designer
    @pytest.mark.ckan_config("ckanext.xloader.uploads_as_read_only_tables", "true")
    @pytest.mark.parametrize("url_type, content, error, reported", [
        ("upload", b"x,z\n7,8\n", "Missing from the file: y. Not in the table: z.", True),
        ("upload", b"x,x\n7,8\n", "The file repeats columns: x.", True),
        ("upload", b"x,y\n7,8\n9,ten\n", "Could not load rows 1 to 2", True),
        ("tabledesigner-ro", b"x,y\n7,8\n9,ten\n", "Could not load rows 1 to 2", False),
    ], ids=["new file with other columns", "new file repeating a column", "new file with a bad row",
            "reloaded file with a bad row"])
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

        with mock.patch("ckanext.xloader.jobs._download_resource_data", mock_download_with_error):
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
