# encoding: utf-8

import datetime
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


def test_read_metadata(survey):
    metadata = stata.read_metadata(survey)

    assert metadata["fields"] == [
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
    assert metadata["name"] == "Household survey 2022"
    assert metadata["data_timestamp"] == "2024-05-01T10:30:00"
    assert metadata["description"] is None


def test_left_aligned_date_formats(tmp_path):
    path = str(tmp_path / "dates.dta")
    formats = {"day": "%-td", "moment": "%-tc", "old_day": "%-d"}
    pyreadstat.write_dta(pd.DataFrame({name: [21000.0] for name in formats}), path, variable_format=formats)

    types = [field["type"] for field in stata.read_metadata(path)["fields"]]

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

    assert stata.read_metadata(path)["description"] == (
        "Source: household survey\n\n"
        "- _dta[source]: INE Peru\n"
        "- sex[note1]: Coded by enumerator\n"
        "- gdp[units]: percent"
    )


def test_unreadable_characteristics_leave_the_notes(monkeypatch):
    def unreadable(filepath):
        raise struct.error("unpack requires a buffer of 4 bytes")

    monkeypatch.setattr(stata, "read_characteristics", unreadable)
    metadata = stata.read_metadata(os.path.join(SAMPLES, "stata_characteristics_118.dta"))

    assert metadata["description"] == "Source: household survey"
    assert [field["id"] for field in metadata["fields"]] == ["sex", "gdp"]
