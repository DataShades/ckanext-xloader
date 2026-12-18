import uuid

import pytest

from ckan.plugins import toolkit

from ckanext.xloader import db
from ckanext.xloader.progress import JobProgress


def _job():
    db.init(toolkit.config)
    job_id = "progress-test-" + uuid.uuid4().hex
    db.add_pending_job(job_id, "xloader_to_datastore", "key")
    return job_id


def _progress(job_id):
    return db.get_job(job_id)["metadata"]["progress"]


@pytest.mark.usefixtures("with_plugins")
def test_progress_never_reaches_100_before_complete():
    job_id = _job()
    progress = JobProgress(job_id)

    progress.loading(total_bytes=100)
    progress.bytes_read(50)
    assert _progress(job_id)["percent"] == 0

    progress.rows(3, 1, 2)
    saved = _progress(job_id)
    assert saved["percent"] == 50
    assert saved["rows_loaded"] == 3
    assert saved["errors_count"] == 2

    progress.bytes_read(100)
    assert _progress(job_id)["percent"] == 50

    progress.rows(5, 1, 2)
    assert _progress(job_id)["percent"] == 99

    progress.complete()
    assert _progress(job_id)["phase"] == "complete"
    assert _progress(job_id)["percent"] == 100


@pytest.mark.usefixtures("with_plugins")
def test_progress_truncates_non_ascii_errors_within_byte_limits():
    import json

    job_id = _job()
    progress = JobProgress(job_id)
    progress.loading(total_bytes=100, validation=True)

    for row in range(2, 6):
        progress.error({
            "row": row,
            "column": "😀" * 50,
            "error": "información pública 😀 " * 30,
        })
    progress.rows(0, 4, 4)

    saved = _progress(job_id)
    assert len(saved["first_errors"]) == 3
    for item in saved["first_errors"]:
        assert len(item["column"]) <= 64
        assert len(item["column"].encode("utf-8")) <= 128
        assert len(item["error"]) <= 200
        assert len(item["error"].encode("utf-8")) <= 400
    assert len(json.dumps(saved, ensure_ascii=False).encode("utf-8")) < 2000


@pytest.mark.usefixtures("with_plugins")
def test_progress_truncates_json_escaped_control_chars_within_btree_limit():
    import json

    job_id = _job()
    progress = JobProgress(job_id)
    progress.loading(total_bytes=100, validation=True)

    for row in range(2, 6):
        progress.error({
            "row": row,
            "column": "\x01" * 64,
            "error": "\x01" * 200,
        })
    progress.rows(0, 4, 4)

    saved = _progress(job_id)
    assert len(saved["first_errors"]) == 3
    for item in saved["first_errors"]:
        assert len(json.dumps(item["column"], ensure_ascii=False).encode("utf-8")) - 2 <= 128
        assert len(json.dumps(item["error"], ensure_ascii=False).encode("utf-8")) - 2 <= 400
    assert len(json.dumps(saved, ensure_ascii=False).encode("utf-8")) < 2000
