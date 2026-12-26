"""`GcsFileIO.delete_many`: many deletes per request, and an answer for every file.

Runs the real google-cloud-storage client over a stand-in HTTP session, because the
per-file statuses come out of that library's parsing of the batch response.
"""

import os
import re
import sys

import pytest
import requests
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

sys.path.insert(1, os.path.join(sys.path[0], ".."))

from opteryx_catalog import clients
from opteryx_catalog.iops.base import _ByteBudgetLRU
from opteryx_catalog.iops.gcs import GcsFileIO


class _BatchSession:
    """Answers each batch request, one status per file named in it."""

    is_mtls = False

    def __init__(self, statuses=None, failing_requests=()):
        self.statuses = statuses or {}
        self.failing_requests = failing_requests
        self.requests = []

    def request(self, method, url, data=None, headers=None, timeout=None, **_):
        assert method == "POST" and "/batch/" in url
        names = re.findall(r"^DELETE \S*/b/bucket/o/(\S+?)(?:\?\S*)? HTTP", data, re.MULTILINE)
        self.requests.append(names)
        response = requests.Response()
        if len(self.requests) - 1 in self.failing_requests:
            response.status_code = 403
            response._content = b"{}"
            response.request = requests.Request(method, url).prepare()
            return response
        response.status_code = 200
        response.headers["content-type"] = "multipart/mixed; boundary=b"
        parts = "".join(
            "--b\r\nContent-Type: application/http\r\n\r\n"
            f"HTTP/1.1 {self.statuses.get(name, 204)} X\r\nContent-Length: 0\r\n\r\n\r\n"
            for name in names
        )
        response._content = f"{parts}--b--".encode()
        return response


def _delete_many(monkeypatch, session, locations):
    client = storage.Client(project="p", credentials=AnonymousCredentials(), _http=session)
    monkeypatch.setattr(clients, "shared_storage_client", lambda: client)
    file_io = object.__new__(GcsFileIO)
    file_io._read_cache = _ByteBudgetLRU()
    file_io._read_cache.put(locations[0], b"stale")
    failures = file_io.delete_many(locations)
    assert locations[0] not in file_io._read_cache
    return failures


def _paths(count):
    return [f"gs://bucket/f{i}" for i in range(count)]


@pytest.mark.parametrize(
    "count, sizes", [(1, [1]), (100, [100]), (101, [100, 1]), (250, [100, 100, 50])]
)
def test_every_file_is_sent_once_in_batches_of_a_hundred(monkeypatch, count, sizes):
    session = _BatchSession()

    assert _delete_many(monkeypatch, session, _paths(count)) == {}
    assert [len(names) for names in session.requests] == sizes
    assert [n for names in session.requests for n in names] == [f"f{i}" for i in range(count)]


def test_each_failure_is_reported_against_its_own_file(monkeypatch):
    session = _BatchSession({"f3": 503, "f7": 404, "f105": 403})

    assert _delete_many(monkeypatch, session, _paths(110)) == {
        "gs://bucket/f3": "status 503",
        "gs://bucket/f105": "status 403",
    }, "404 is already gone, which is what a delete wants"


def test_a_refused_batch_fails_only_its_own_files_and_the_rest_still_go(monkeypatch):
    session = _BatchSession(failing_requests=(0,))

    failures = _delete_many(monkeypatch, session, _paths(150))

    assert list(failures) == _paths(100)
    assert len(session.requests) == 2


def test_object_names_with_slashes_and_spaces_reach_storage_quoted(monkeypatch):
    session = _BatchSession()

    assert _delete_many(monkeypatch, session, ["gs://bucket/ws/data/a b.parquet"]) == {}
    assert session.requests == [["ws%2Fdata%2Fa%20b.parquet"]]
