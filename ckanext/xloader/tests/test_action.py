import json
import threading

import pytest
from ckan import model
from ckan.plugins import toolkit
try:
    from unittest import mock
except ImportError:
    import mock

from ckan.plugins.toolkit import NotAuthorized
from ckan.tests import helpers, factories

from ckanext.xloader import action
from ckanext.xloader.utils import get_xloader_user_apitoken


def test_get_queued_resource_ids_uses_job_payload():
    resource_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    jobs = [
        mock.MagicMock(
            args=[
                {
                    "job_type": "xloader_to_datastore",
                    "metadata": {"resource_id": resource_id},
                }
            ],
            description="ckanext.xloader.jobs.xloader_data_into_datastore({...",
        ),
        mock.MagicMock(args=[{"job_type": "test_job"}]),
        mock.MagicMock(
            args=[
                {
                    "job_type": "xloader_to_datastore",
                    "metadata": {},
                }
            ]
        ),
        mock.MagicMock(args=[]),
    ]

    with mock.patch(
        "ckanext.xloader.action.get_queue"
    ) as get_queue_mock:
        get_queue_mock.return_value.get_jobs.return_value = jobs

        assert action._get_queued_resource_ids() == [resource_id]


@pytest.mark.skipif(
    not toolkit.check_ckan_version(min_version="2.11"),
    reason="dynamic tables need Table Designer (CKAN 2.11+)",
)
@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckan.plugins", "xloader datastore tabledesigner")
@pytest.mark.ckan_config("ckanext.xloader.api_token", "test-token")
@pytest.mark.parametrize("url_type", ["datastore", "tabledesigner"])
def test_dynamic_table_is_never_submitted(url_type):
    # its data changes through the DataStore, so there is no file to load
    user = factories.User()
    with mock.patch(
        "ckanext.xloader.action.enqueue_job",
        return_value=mock.MagicMock(id=123),
    ) as enqueue_mock:
        res = factories.Resource(
            user=user, format="csv", url_type=url_type, last_modified="2100-01-01T00:00:00")
        assert enqueue_mock.call_count == 0

        # a job from before finishes, and last_modified is later than its start
        helpers.call_action(
            "task_status_update",
            context={},
            entity_id=res["id"],
            entity_type="resource",
            task_type="xloader",
            key="xloader",
            value="{}",
            error="{}",
            state="pending",
        )
        helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"], "task_created": "2026-01-01T00:00:00"},
            status="complete",
        )
        assert enqueue_mock.call_count == 0


@pytest.mark.usefixtures("clean_db", "with_plugins")
@pytest.mark.ckan_config("ckan.plugins", "datastore xloader")
class TestAction(object):

    def test_submit(self):
        # checks that xloader_submit enqueues the resource (to be xloadered)
        user = factories.User()
        # normally creating a resource causes xloader_submit to be called,
        # but we avoid that by setting an invalid format
        res = factories.Resource(user=user, format="aaa")
        # mock the enqueue
        with mock.patch(
            "ckanext.xloader.action.enqueue_job",
            return_value=mock.MagicMock(id=123),
        ) as enqueue_mock:
            helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"]),
                resource_id=res["id"],
            )
            assert 1 == enqueue_mock.call_count
            assert enqueue_mock.call_args[1].get('queue') == 'default{}'.format(ord(res['package_id'][0]) % 2)

    def test_submit_nonexistent_resource(self):
        user = factories.User()
        with mock.patch(
            "ckanext.xloader.action.enqueue_job",
            return_value=mock.MagicMock(id=123),
        ) as enqueue_mock:
            assert helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"]),
                resource_id="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            ) is False
            assert enqueue_mock.call_count == 0

    def test_submit_to_custom_queue_without_auth(self):
        # check that xloader_submit doesn't allow regular users to change queues
        user = factories.User()
        with pytest.raises(NotAuthorized):
            helpers.call_auth(
                "xloader_submit",
                context=dict(user=user["name"], model=None),
                queue='foo',
            )

    def test_submit_to_custom_queue_as_sysadmin(self):
        # check that xloader_submit allows sysadmins to change queues
        user = factories.Sysadmin()
        assert helpers.call_auth(
            "xloader_submit",
            context=dict(user=user["name"], model=None),
            queue='foo',
        ) is True

    def test_duplicated_submits(self):
        def submit(res, user):
            return helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"]),
                resource_id=res["id"],
            )

        user = factories.User()

        with mock.patch(
            "ckanext.xloader.action.enqueue_job",
            return_value=mock.MagicMock(id=123),
        ) as enqueue_mock:
            enqueue_mock.reset_mock()
            # creating the resource causes it to be queued
            res = factories.Resource(user=user, format="csv")
            assert 1 == enqueue_mock.call_count
            # a second request to queue it will be stopped, because of the
            # existing task for this resource - shown by task_status_show
            submit(res, user)
            assert 1 == enqueue_mock.call_count

    def test_xloader_hook(self):
        # Check the task_status is stored correctly after a xloader job.
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task_status = helpers.call_action(
            "task_status_update",
            context={},
            entity_id=res["id"],
            entity_type="resource",
            task_type="xloader",
            key="xloader",
            value="{}",
            error="{}",
            state="pending",
        )

        helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="complete",
        )

        task_status = helpers.call_action(
            "task_status_show",
            context={},
            entity_id=res["id"],
            task_type="xloader",
            key="xloader",
        )
        assert task_status["state"] == "complete"

    @pytest.mark.parametrize("status", ["complete", "error"])
    @pytest.mark.parametrize("newer_state", ["pending", "running", "complete"])
    def test_xloader_hook_ignores_the_end_of_an_older_job(self, newer_state, status):
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        helpers.call_action(
            "task_status_update",
            entity_type="resource",
            value=json.dumps({"job_id": "newer"}),
            error="{}",
            state=newer_state,
            **task
        )

        helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status=status,
            error="Bad file" if status == "error" else None,
            job_id="older",
        )

        task_status = helpers.call_action("task_status_show", **task)
        assert task_status["state"] == newer_state
        assert task_status["error"] == "{}"
        assert json.loads(task_status["value"]) == {"job_id": "newer"}

    def test_a_file_replaced_while_the_views_are_created_keeps_its_waiting_job(self):
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}

        def submit(job_id, state):
            helpers.call_action(
                "task_status_update", entity_type="resource", value=json.dumps({"job_id": job_id}), error="{}",
                state=state, **task)

        def replace_file(context, data_dict):
            submit("newer", "pending")

        submit("older", "running")
        # looked up once, so that CKAN's actions are loaded before one is replaced
        toolkit.get_action("resource_create_default_resource_views")
        with mock.patch.dict("ckan.logic._actions", resource_create_default_resource_views=replace_file):
            helpers.call_action(
                "xloader_hook",
                context=dict(user=user["name"]),
                metadata={"resource_id": res["id"]},
                status="complete",
                job_id="older",
            )

        task_status = helpers.call_action("task_status_show", **task)
        assert task_status["state"] == "pending"
        assert json.loads(task_status["value"]) == {"job_id": "newer"}

    @pytest.mark.parametrize("newer_state", ["running", "complete"])
    def test_an_older_job_does_not_load_the_file_of_the_newer_one_again(self, newer_state):
        user = factories.User()
        res = factories.Resource(user=user, format="csv", last_modified="2026-01-02T00:00:00")
        helpers.call_action(
            "task_status_update",
            entity_id=res["id"],
            entity_type="resource",
            task_type="xloader",
            key="xloader",
            value=json.dumps({"job_id": "newer"}),
            error="{}",
            state=newer_state,
        )

        with mock.patch("ckanext.xloader.utils.get_xloader_user_apitoken", return_value="token"), \
                mock.patch("ckanext.xloader.action.enqueue_job", return_value=mock.Mock(id="again")) as enqueue_mock:
            helpers.call_action(
                "xloader_hook",
                context=dict(user=user["name"]),
                metadata={"resource_id": res["id"]},
                status="complete",
                job_id="older",
                last_modified="2026-01-01T00:00:00",
            )

        assert not enqueue_mock.called

    @pytest.mark.parametrize("newer_state", ["pending", "running", "complete"])
    @pytest.mark.parametrize(
        ("status", "job_id", "previous_job_id"),
        [
            ("running", "older", None),
            ("pending", "older-retry", "older"),
            ("pending", "older-retry", None),
        ],
    )
    def test_xloader_hook_ignores_older_running_and_retry_pending(self, newer_state, status, job_id, previous_job_id):
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        helpers.call_action(
            "task_status_update",
            entity_type="resource",
            value=json.dumps({"job_id": "newer"}),
            error="{}",
            state=newer_state,
            **task
        )

        payload = {
            "metadata": {"resource_id": res["id"]},
            "status": status,
            "job_id": job_id,
        }
        if previous_job_id is not None:
            payload["previous_job_id"] = previous_job_id

        helpers.call_action("xloader_hook", context=dict(user=user["name"]), **payload)

        task_status = helpers.call_action("task_status_show", **task)
        assert task_status["state"] == newer_state
        assert json.loads(task_status["value"]) == {"job_id": "newer"}

    def test_xloader_hook_accepts_retry_from_current_job(self):
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        helpers.call_action(
            "task_status_update",
            entity_type="resource",
            value=json.dumps({"job_id": "current", "submitted": "2026-12-01 10:00:00"}),
            error="{}",
            state="running",
            **task
        )

        helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="pending",
            job_id="retry-1",
            previous_job_id="current",
        )

        task_status = helpers.call_action("task_status_show", **task)
        assert task_status["state"] == "pending"
        assert json.loads(task_status["value"]) == {
            "job_id": "retry-1",
            "submitted": "2026-12-01 10:00:00",
        }

    @pytest.mark.ckan_config("ckanext.xloader.api_token", "token")
    def test_submit_records_pending_before_enqueue_and_keeps_fast_running(self):
        user = factories.User()
        res = factories.Resource(user=user, format="aaa")
        task_key = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        seen_before_enqueue = {}

        def fast_worker_enqueue(fn, args, **kwargs):
            job_id = kwargs["rq_kwargs"]["job_id"]
            current = helpers.call_action("task_status_show", **task_key)
            seen_before_enqueue["state"] = current["state"]
            seen_before_enqueue["value"] = json.loads(current["value"])
            helpers.call_action(
                "xloader_hook",
                context=dict(user=user["name"]),
                metadata={"resource_id": res["id"]},
                status="running",
                job_id=job_id,
            )
            return mock.MagicMock(id=job_id)

        with mock.patch("ckanext.xloader.action.enqueue_job", side_effect=fast_worker_enqueue):
            assert helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"]),
                resource_id=res["id"],
            ) is True

        assert seen_before_enqueue["state"] == "pending"
        assert seen_before_enqueue["value"]["job_id"]
        after = helpers.call_action("task_status_show", **task_key)
        assert after["state"] == "running"
        assert json.loads(after["value"])["job_id"] == seen_before_enqueue["value"]["job_id"]

    @pytest.mark.ckan_config("ckanext.xloader.api_token", "token")
    def test_submit_resets_task_when_enqueue_fails(self):
        user = factories.User()
        res = factories.Resource(user=user, format="aaa")
        task_key = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        action._save_pending_task(model, res["id"], "older", "2026-12-01 10:00:00")
        helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="running",
            job_id="older",
        )

        with mock.patch("ckanext.xloader.action.enqueue_job", side_effect=RuntimeError("redis down")):
            assert helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"]),
                resource_id=res["id"],
            ) is False

        after = helpers.call_action("task_status_show", **task_key)
        assert after["state"] == "submitting"
        failed_job_id = json.loads(after["value"])["job_id"]
        assert failed_job_id and failed_job_id != "older"

        # The superseded older job cannot overwrite the failed submit's task status.
        assert helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="complete",
            job_id="older",
        ) is False
        still = helpers.call_action("task_status_show", **task_key)
        assert still["state"] == "submitting"
        assert json.loads(still["value"])["job_id"] == failed_job_id

    @pytest.mark.ckan_config("ckanext.xloader.api_token", "token")
    def test_submit_failed_enqueue_does_not_reset_newer_job(self):
        user = factories.User()
        res = factories.Resource(user=user, format="aaa")
        task_key = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}

        def replace_then_fail(*args, **kwargs):
            action._save_pending_task(model, res["id"], "newer", "2026-12-02 10:00:00")
            raise RuntimeError("redis down")

        with mock.patch("ckanext.xloader.action.enqueue_job", side_effect=replace_then_fail):
            assert helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"]),
                resource_id=res["id"],
            ) is False

        after = helpers.call_action("task_status_show", **task_key)
        assert after["state"] == "pending"
        assert json.loads(after["value"]) == {
            "job_id": "newer",
            "submitted": "2026-12-02 10:00:00",
        }

    def test_xloader_hook_row_lock_prevents_stale_overwrite_of_newer_submit(self):
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task_key = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        action._save_pending_task(model, res["id"], "older", "2026-12-01 10:00:00")
        helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="running",
            job_id="older",
        )

        hook_locked = threading.Event()
        submit_done = threading.Event()
        submit_errors = []
        raced_past_lock = []
        real_loads = json.loads

        def concurrent_submit():
            try:
                hook_locked.wait(timeout=5)
                action._save_pending_task(model, res["id"], "newer", "2026-12-02 10:00:00")
            except Exception as exc:
                submit_errors.append(exc)
            finally:
                submit_done.set()

        def pause_while_locked(raw):
            parsed = real_loads(raw)
            if not hook_locked.is_set() and parsed.get("job_id") == "older":
                hook_locked.set()
                # Wait briefly so a concurrent submit would overtake if the row were not locked.
                raced_past_lock.append(submit_done.wait(timeout=0.2))
            return parsed

        worker = threading.Thread(target=concurrent_submit)
        worker.start()
        try:
            with mock.patch("ckanext.xloader.action.json.loads", side_effect=pause_while_locked):
                helpers.call_action(
                    "xloader_hook",
                    context=dict(user=user["name"]),
                    metadata={"resource_id": res["id"]},
                    status="complete",
                    job_id="older",
                )
        finally:
            hook_locked.set()
            worker.join(timeout=5)

        assert not submit_errors
        assert raced_past_lock == [False]
        after = helpers.call_action("task_status_show", **task_key)
        assert after["state"] == "pending"
        assert json.loads(after["value"]) == {
            "job_id": "newer",
            "submitted": "2026-12-02 10:00:00",
        }

    def test_xloader_hook_returns_false_for_stale_and_rolls_back_failed_retry_error(self):
        user = factories.User()
        res = factories.Resource(user=user, format="csv")
        task_key = {"entity_id": res["id"], "task_type": "xloader", "key": "xloader"}
        action._save_pending_task(model, res["id"], "retry-1", "2026-12-01 10:00:00")

        # An unrelated older job is rejected with False.
        accepted = helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="pending",
            job_id="older-retry",
            previous_job_id="older",
        )
        assert accepted is False

        # Rolling back from retry-1 to job-1 on error succeeds and preserves submitted.
        rolled_back = helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="error",
            error="redis down",
            job_id="job-1",
            previous_job_id="retry-1",
        )
        assert rolled_back is True
        after = helpers.call_action("task_status_show", **task_key)
        assert after["state"] == "error"
        assert after["error"] == "redis down"
        assert json.loads(after["value"]) == {
            "job_id": "job-1",
            "submitted": "2026-12-01 10:00:00",
        }

        # Once a newer submit takes over, a stale retry rollback is ignored.
        action._save_pending_task(model, res["id"], "job-2", "2026-12-02 10:00:00")
        stale_rollback = helpers.call_action(
            "xloader_hook",
            context=dict(user=user["name"]),
            metadata={"resource_id": res["id"]},
            status="error",
            error="redis down",
            job_id="job-1",
            previous_job_id="retry-1",
        )
        assert stale_rollback is False
        current = helpers.call_action("task_status_show", **task_key)
        assert current["state"] == "pending"
        assert json.loads(current["value"])["job_id"] == "job-2"

    def test_status(self):

        # Trigger an xloader job
        res = factories.Resource(format="CSV")

        status = helpers.call_action(
            "xloader_status",
            resource_id=res["id"],
        )

        assert status["status"] == "pending"

    def test_xloader_user_api_token_from_config(self):
        sysadmin = factories.SysadminWithToken()
        apikey = sysadmin["token"]
        with mock.patch.dict(toolkit.config, {'ckanext.xloader.api_token': apikey}):
            api_token = get_xloader_user_apitoken()
            assert api_token == apikey

    @pytest.mark.ckan_config("ckanext.xloader.api_token", "NOT_SET")
    def test_xloader_user_api_token_from_config_should_throw_exceptio_when_not_set(self):

        hasNotThrownException = True
        try:
            get_xloader_user_apitoken()
        except Exception:
            hasNotThrownException = False

        assert not hasNotThrownException

    @pytest.mark.ckan_config("ckanext.xloader.api_token", "random-api-token")
    def test_xloader_user_api_token(self):
        api_token = get_xloader_user_apitoken()

        assert api_token == "random-api-token"

    @pytest.mark.ckan_config("ckanext.xloader.api_token", "token")
    def test_submit_ignores_make_table_again_for_non_sysadmin(self):
        user = factories.User()
        org = factories.Organization(users=[{"name": user["name"], "capacity": "editor"}])
        dataset = factories.Dataset(owner_org=org["id"], user=user)
        res = factories.Resource(package_id=dataset["id"], user=user, format="aaa")
        with mock.patch(
            "ckanext.xloader.action.enqueue_job",
            return_value=mock.MagicMock(id=123),
        ) as enqueue_mock:
            helpers.call_action(
                "xloader_submit",
                context=dict(user=user["name"], ignore_auth=False),
                resource_id=res["id"],
                make_table_again=True,
            )
            assert enqueue_mock.call_args[0][1][0]["metadata"]["make_table_again"] is False
