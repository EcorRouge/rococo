"""
MongoDbRepository targeted writes against a real MongoDB.

Run with MONGODB_HOST, MONGODB_PORT and MONGODB_DATABASE set; skipped otherwise.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from threading import Barrier
from typing import List, Optional
from unittest.mock import patch
from uuid import uuid4

import pytest
from pymongo.collection import Collection
from pymongo.errors import OperationFailure

from conftest import MockMessageAdapter, get_mongodb_config
from rococo.data.mongodb import MongoDBAdapter
from rococo.models import VersionedModel
from rococo.repositories.mongodb import MongoDbRepository

COLLECTION = "targeted_webhooks"
AUDIT = f"{COLLECTION}_audit"


class Kind(Enum):
    basic = "basic"
    full = "full"


@dataclass(kw_only=True)
class Hook(VersionedModel):
    name: str = "Watch"
    secret: Optional[dict] = None
    enabled: Optional[bool] = True
    tags: Optional[List] = field(default_factory=list)
    kind: Optional[Kind] = Kind.basic
    last_run: Optional[str] = None
    token: Optional[str] = field(default=None, metadata={"alias": "apiToken"})


SECRET = {"url": "https://example.com/?key=url-secret", "header": "ciphertext"}


@pytest.fixture
def make_repository():
    config = get_mongodb_config()
    if not config:
        pytest.skip("MongoDB configuration not available.")
    adapters = []

    def make(user_id=None):
        adapter = MongoDBAdapter(mongo_uri=config["uri"], mongo_database=config["database"])
        adapters.append(adapter)
        return MongoDbRepository(adapter, Hook, MockMessageAdapter(), "queue", user_id=user_id)

    database = make().adapter.client[config["database"]]
    database[COLLECTION].drop()
    database[AUDIT].drop()
    yield make
    database[COLLECTION].drop()
    database[AUDIT].drop()
    for adapter in adapters:
        adapter.client.close()


@pytest.fixture
def repository(make_repository):
    return make_repository()


def _create(repository, **values):
    return repository.create(Hook(**values), COLLECTION)


def _read(repository, saved):
    return repository.get_one(COLLECTION, "_id_", {"entity_id": saved.entity_id})


def _documents(repository, saved, collection=COLLECTION, **query):
    database = repository.adapter.client[repository.adapter.db_name]
    return list(database[collection].find({"entity_id": saved.entity_id, **query}))


def _live(repository, saved):
    (document,) = _documents(repository, saved, latest=True)
    return document


def test_update_fields_writes_a_new_version_and_keeps_the_previous(make_repository):
    user_id = uuid4()
    repository = make_repository(user_id)
    saved = _create(make_repository(), tags=["a"], secret=SECRET)

    updated = repository.update_fields(
        saved.entity_id, COLLECTION, {"name": "$name", "secret": {"url": "$x"}, "kind": Kind.full})

    stored = _read(repository, saved)
    assert (stored.name, stored.secret, stored.kind, stored.tags) == ("$name", {"url": "$x"}, Kind.full, ["a"])
    assert updated.version == stored.version != saved.version
    assert stored.previous_version == updated.previous_version == saved.version
    assert stored.changed_by_id.replace("-", "") == user_id.hex
    assert stored.changed_on > saved.changed_on

    (in_collection,) = _documents(repository, saved, latest=False)
    (in_audit,) = _documents(repository, saved, AUDIT)
    assert in_collection == {**in_audit, "latest": False}
    assert (in_audit["version"], in_audit["name"], in_audit["secret"]) == (saved.version, "Watch", SECRET)


def test_history_has_the_shape_save_leaves(repository):
    by_save, by_update = _create(repository), _create(repository)
    by_save.name = "After"
    repository.save(by_save, COLLECTION)
    repository.update_fields(by_update.entity_id, COLLECTION, {"name": "After"})

    def shape(saved):
        return [
            sorted((document["latest"], sorted(document)) for document in _documents(repository, saved, name))
            for name in (COLLECTION, AUDIT)
        ]

    assert shape(by_save) == shape(by_update)


def test_a_later_save_keeps_the_history_of_update_fields(repository):
    saved = _create(repository)
    updated = repository.update_fields(saved.entity_id, COLLECTION, {"name": "Second"})

    updated.name = "Third"
    repository.save(updated, COLLECTION)

    assert sorted(d["name"] for d in _documents(repository, saved, AUDIT)) == ["Second", "Watch"]
    assert len(_documents(repository, saved, latest=False)) == 2


def test_excluded_fields_are_left_out_of_history_only(repository):
    saved = _create(repository, secret=SECRET, token="alias-secret")

    updated = repository.update_fields(
        saved.entity_id, COLLECTION, {"name": "After"}, exclude_from_history=["secret", "token"])

    assert (updated.secret, updated.token) == (SECRET, "alias-secret")
    history = _documents(repository, saved, latest=False) + _documents(repository, saved, AUDIT)
    assert len(history) == 2
    assert not any("secret" in document or "apiToken" in document for document in history)


def test_without_an_audit_table_history_stays_in_the_collection(repository):
    repository.use_audit_table = False
    saved = _create(repository)

    repository.update_fields(saved.entity_id, COLLECTION, {"name": "After"})

    assert len(_documents(repository, saved, latest=False)) == 1
    assert _documents(repository, saved, AUDIT) == []


def test_concurrent_updates_keep_each_others_fields_and_history(make_repository):
    saved = _create(make_repository())
    changes = [{"name": "After"}, {"tags": ["b"]}, {"secret": SECRET}, {"last_run": "now"},
               {"enabled": False}, {"token": "t"}]
    repositories = [make_repository() for _ in changes]
    start = Barrier(len(changes))

    def write(repository, fields):
        start.wait()
        return repository.update_fields(saved.entity_id, COLLECTION, fields)

    with ThreadPoolExecutor(len(changes)) as pool:
        results = list(pool.map(write, repositories, changes))

    assert all(results)
    stored = _read(repositories[0], saved)
    assert (stored.name, stored.tags, stored.secret, stored.last_run, stored.enabled, stored.token) == (
        "After", ["b"], SECRET, "now", False, "t")
    documents = _documents(repositories[0], saved)
    assert len(documents) == len(changes) + 1
    # One unbroken chain: every version but the first replaced a different one
    assert {d["previous_version"] for d in documents} >= {d["version"] for d in documents if not d["latest"]}


def test_concurrent_compare_and_set_has_one_winner(make_repository):
    saved = _create(make_repository(), secret=SECRET)
    repositories = [make_repository() for _ in range(6)]
    start = Barrier(len(repositories))

    def write(number):
        start.wait()
        return repositories[number].update_fields_if_unchanged(
            saved.entity_id, COLLECTION, {"secret": {"writer": number}}, expected={"secret": SECRET})

    with ThreadPoolExecutor(len(repositories)) as pool:
        results = list(pool.map(write, range(len(repositories))))

    assert results.count(True) == 1
    assert _read(repositories[0], saved).secret == {"writer": results.index(True)}


def test_compare_and_set_writes_in_place_and_records_the_user(make_repository):
    user_id = uuid4().hex
    saved = _create(make_repository(), secret=SECRET)
    repository = make_repository(user_id)

    assert repository.update_fields_if_unchanged(
        saved.entity_id, COLLECTION, {"secret": None, "enabled": False},
        expected={"secret": SECRET, "enabled": True, "version": saved.version})

    stored = _read(repository, saved)
    assert (stored.secret, stored.enabled, stored.changed_by_id.replace("-", "")) == (None, False, user_id)
    assert stored.version == saved.version and stored.changed_on > saved.changed_on
    assert len(_documents(repository, saved)) == 1
    assert _documents(repository, saved, AUDIT) == []


@pytest.mark.parametrize("expected", [
    {"name": "Other"},
    {"secret": {"header": SECRET["header"], "url": SECRET["url"]}},
    {"secret": None},
    {"tags": "a"},
    {"enabled": 1},
    {"name": "Watch", "enabled": False},
], ids=["value", "key-order", "none", "array-element", "type", "one-of-two"])
def test_compare_and_set_refuses_a_value_that_differs(repository, expected):
    saved = _create(repository, secret=SECRET, tags=["a"])

    assert not repository.update_fields_if_unchanged(saved.entity_id, COLLECTION, {"name": "After"}, expected)

    assert _read(repository, saved).name == "Watch"


def test_compare_and_set_takes_a_missing_field_as_its_default(repository):
    saved = _create(repository)
    repository.adapter.client[repository.adapter.db_name][COLLECTION].update_one(
        {"entity_id": saved.entity_id}, {"$unset": {"secret": "", "enabled": "", "tags": "", "kind": ""}})

    assert not repository.update_fields_if_unchanged(
        saved.entity_id, COLLECTION, {"name": "After"}, expected={"enabled": False})
    loaded = _read(repository, saved)
    assert repository.update_fields_if_unchanged(
        saved.entity_id, COLLECTION, {"name": "After"},
        expected={"secret": loaded.secret, "enabled": loaded.enabled, "tags": loaded.tags, "kind": loaded.kind})


def test_in_place_write_leaves_version_and_user(make_repository):
    author = uuid4().hex
    saved = _create(make_repository(author), tags=[["Date"], {"key": "Date"}, {"key": "Text"}])
    repository = make_repository(uuid4().hex)

    assert repository.update_fields_in_place(
        saved.entity_id, COLLECTION, {"last_run": "now"}, pull={"tags": {"key": "Date"}})

    stored = _read(repository, saved)
    assert (stored.last_run, stored.tags) == ("now", [["Date"], {"key": "Text"}])
    assert (stored.version, stored.changed_by_id, stored.changed_on) == (
        saved.version, author, _live(repository, saved)["changed_on"])
    assert abs((stored.changed_on - saved.changed_on).total_seconds()) < 0.001
    assert len(_documents(repository, saved)) == 1


def test_pull_leaves_a_field_that_is_not_a_list(repository):
    saved = _create(repository, tags=None)

    assert repository.update_fields_in_place(
        saved.entity_id, COLLECTION, {"last_run": "now"}, pull={"tags": {"key": "Date"}})

    assert _read(repository, saved).tags is None


def test_a_deleted_record_is_not_written(repository):
    saved = _create(repository, secret=SECRET)
    deleted = repository.update_fields(
        saved.entity_id, COLLECTION, {"active": False, "secret": None}, exclude_from_history=["secret"])
    assert deleted.active is False
    before = _documents(repository, saved), _documents(repository, saved, AUDIT)
    entity = saved.entity_id

    assert repository.update_fields(entity, COLLECTION, {"name": "After"}) is None
    assert not repository.update_fields_if_unchanged(entity, COLLECTION, {"name": "After"}, {"name": "Watch"})
    assert not repository.update_fields_in_place(entity, COLLECTION, {"last_run": "now"}, pull={"tags": {}})

    assert (_documents(repository, saved), _documents(repository, saved, AUDIT)) == before


@pytest.mark.parametrize("failing", [(AUDIT,), (COLLECTION,), (AUDIT, COLLECTION)])
def test_a_failed_history_insert_does_not_fail_the_update(repository, failing):
    saved = _create(repository, secret=SECRET)
    insert_one = Collection.insert_one

    def refuse(collection, document, *args, **kwargs):
        if collection.name in failing:
            raise OperationFailure(f"refused: {SECRET['url']}")
        return insert_one(collection, document, *args, **kwargs)

    with patch.object(Collection, "insert_one", autospec=True, side_effect=refuse), \
            patch.object(repository.logger, "error") as log_error:
        updated = repository.update_fields(saved.entity_id, COLLECTION, {"name": "After"})

    assert updated.name == _read(repository, saved).name == "After"
    history = len(_documents(repository, saved, latest=False)) + len(_documents(repository, saved, AUDIT))
    assert history == 2 - len(failing)
    assert log_error.call_count == len(failing)
    for call in log_error.call_args_list:
        message = call.args[0] % call.args[1:]
        assert saved.entity_id in message and "OperationFailure" in message and "url-secret" not in message
        assert not call.kwargs


def test_the_returned_record_can_be_read_back_after_a_datetime_write(repository):
    saved = _create(repository)
    moment = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)

    repository.update_fields_in_place(saved.entity_id, COLLECTION, {"last_run": moment.isoformat()})

    assert repository.update_fields_if_unchanged(
        saved.entity_id, COLLECTION, {"name": "After"}, {"changed_on": _read(repository, saved).changed_on})
