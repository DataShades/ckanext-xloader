# encoding: utf-8

import datetime
import io
import os
import struct

import pandas as pd
import pyreadstat
import pytest

from ckanext.xloader import stata

SAMPLES = os.path.join(os.path.dirname(__file__), "samples")
CHARACTERISTICS = [
    ("_dta", "source", "INE Peru"),
    ("sex", "note1", "Coded by enumerator"),
    ("gdp", "units", "percent"),
]


@pytest.fixture
def survey(tmp_path):
    path = str(tmp_path / "survey.dta")
    frame = pd.DataFrame({
        "country": ["PER", "ECU"],
        "sex": [1, 2],
        "answer": [1, 9],
        "gdp": [1.5, 2.25],
        "year": pd.array([2020, 2021], dtype="int16"),
        "day": [datetime.datetime(2020, 1, 1), datetime.datetime(2021, 6, 1)],
        "moment": [datetime.datetime(2020, 1, 1, 8), datetime.datetime(2021, 6, 1, 9)],
    })
    frame.to_stata(
        path,
        write_index=False,
        version=118,
        data_label="Household survey 2022",
        variable_labels={"country": "Country code", "sex": "Sex of respondent"},
        value_labels={"sex": {1: "Male", 2: "Female"}, "answer": {1: "Yes", 8: "Missing", 9: "Missing"}},
        convert_dates={"day": "td", "moment": "tc"},
        time_stamp=datetime.datetime(2024, 5, 1, 10, 30),
    )
    return path


def test_dta_file_fields_and_details(survey):
    dta = stata.DtaFile(survey)

    assert dta.fields() == [
        {"id": "country", "type": "text", "tdtype": "text", "info": {"label": "Country code"}},
        {
            "id": "sex",
            "type": "text",
            "tdtype": "choice",
            "tdchoices": ["Male", "Female"],
            "info": {"label": "Sex of respondent"},
        },
        {"id": "answer", "type": "text", "tdtype": "choice", "tdchoices": ["Yes", "Missing"]},
        {"id": "gdp", "type": "numeric", "tdtype": "numeric"},
        {"id": "year", "type": "int8", "tdtype": "integer"},
        {"id": "day", "type": "date", "tdtype": "date"},
        {"id": "moment", "type": "timestamp", "tdtype": "timestamp"},
    ]
    assert dta.details == {"name": "Household survey 2022", "data_timestamp": "2024-05-01T10:30:00"}


def test_left_aligned_date_formats(tmp_path):
    path = str(tmp_path / "dates.dta")
    formats = {"day": "%-td", "moment": "%-tc", "old_day": "%-d"}
    pyreadstat.write_dta(pd.DataFrame({name: [21000.0] for name in formats}), path, variable_format=formats)

    types = [field["type"] for field in stata.DtaFile(path).fields()]

    assert types == ["date", "timestamp", "date"]


@pytest.mark.parametrize("release", ["118", "115"])
def test_read_characteristics(release):
    path = os.path.join(SAMPLES, "stata_characteristics_{}.dta".format(release))

    assert stata.read_characteristics(path) == CHARACTERISTICS


def test_old_file_skips_records_that_are_not_characteristics(tmp_path):
    data = open(os.path.join(SAMPLES, "stata_characteristics_115.dta"), "rb").read()
    first = data.index(b"_dta") - 5
    unknown = b"\x02" + struct.pack("<i", 4) + b"junk"
    path = tmp_path / "unknown.dta"
    path.write_bytes(data[:first] + unknown + data[first:])

    assert stata.read_characteristics(str(path)) == CHARACTERISTICS


def test_description_has_notes_and_characteristics():
    path = os.path.join(SAMPLES, "stata_characteristics_118.dta")

    assert stata.DtaFile(path).details["description"] == (
        "Source: household survey\n\n"
        "- _dta[source]: INE Peru\n"
        "- sex[note1]: Coded by enumerator\n"
        "- gdp[units]: percent"
    )


def test_unreadable_characteristics_leave_the_notes(monkeypatch):
    def unreadable(filepath):
        raise struct.error("unpack requires a buffer of 4 bytes")

    monkeypatch.setattr(stata, "read_characteristics", unreadable)
    dta = stata.DtaFile(os.path.join(SAMPLES, "stata_characteristics_118.dta"))

    assert dta.details["description"] == "Source: household survey"
    assert dta.columns == ["sex", "gdp"]


def rows_as_csv(path, fields):
    """The rows of a .dta file as they are sent to the database."""
    text = io.StringIO()
    for chunk in stata.DtaFile(path).rows(fields):
        chunk.to_csv(text, header=False, index=False)
    return text.getvalue()


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_only_columns_whose_values_all_have_a_label_are_choices(tmp_path, monkeypatch, chunk_rows):
    monkeypatch.setattr(stata, "CHUNK_ROWS", chunk_rows)
    path = str(tmp_path / "survey.dta")
    pd.DataFrame({"age": [-99, 25, -98], "sex": [1, 2, 1]}).to_stata(
        path,
        write_index=False,
        version=118,
        variable_labels={"age": "Age in years"},
        value_labels={"age": {-99: "Refused", -98: "Don't know"}, "sex": {1: "Male", 2: "Female"}},
    )
    fields = stata.DtaFile(path).fields()

    assert fields == [
        {
            "id": "age",
            "type": "int8",
            "tdtype": "integer",
            "info": {"label": "Age in years", "notes": "-99 = Refused; -98 = Don't know"},
        },
        {"id": "sex", "type": "text", "tdtype": "choice", "tdchoices": ["Male", "Female"]},
    ]
    assert rows_as_csv(path, fields) == "-99,Male\n25,Female\n-98,Male\n"


@pytest.mark.parametrize("display_format", ["%td", "%tc"])
def test_date_columns_whose_values_all_have_a_label_store_their_labels(tmp_path, display_format):
    path = str(tmp_path / "survey.dta")
    pyreadstat.write_dta(
        pd.DataFrame({"stage": [0.0, 1.0]}),
        path,
        variable_format={"stage": display_format},
        variable_value_labels={"stage": {0: "Start", 1: "Next"}},
    )
    fields = stata.DtaFile(path).fields()

    assert fields == [{"id": "stage", "type": "text", "tdtype": "choice", "tdchoices": ["Start", "Next"]}]
    assert rows_as_csv(path, fields) == "Start\nNext\n"


def test_labels_of_extended_missing_values_show_their_stata_code(tmp_path):
    path = str(tmp_path / "survey.dta")
    pyreadstat.write_dta(
        pd.DataFrame({"age": [25.0, -99.0, None]}),
        path,
        missing_user_values={"age": ["a"]},
        variable_value_labels={"age": {-99: "Refused", "a": "Not asked"}},
    )

    assert stata.DtaFile(path).fields()[0]["info"] == {"notes": "-99 = Refused; .a = Not asked"}


def test_whole_decimal_codes_are_written_as_whole_numbers(tmp_path):
    path = str(tmp_path / "codes.dta")
    pyreadstat.write_dta(
        pd.DataFrame({"code": [34.0, None, 2.0], "share": [1.5, 2.0, None]}),
        path,
        variable_value_labels={"code": {2.0: "Two"}},
    )
    fields = [{"id": "code", "type": "text"}, {"id": "share", "type": "numeric"}]

    assert rows_as_csv(path, fields) == "34,1.5\n,2.0\nTwo,\n"


def test_dates_past_the_years_pandas_supports_are_read(tmp_path):
    path = str(tmp_path / "far.dta")
    last_day = (datetime.date(9999, 12, 31) - datetime.date(1960, 1, 1)).days
    pyreadstat.write_dta(
        pd.DataFrame({"day": [float(last_day)], "moment": [last_day * 86400000.0 + 86399000.0]}),
        path,
        variable_format={"day": "%td", "moment": "%tc"},
    )
    fields = [{"id": "day", "type": "date"}, {"id": "moment", "type": "timestamp"}]

    assert rows_as_csv(path, fields) == "9999-12-31,9999-12-31 23:59:59\n"
