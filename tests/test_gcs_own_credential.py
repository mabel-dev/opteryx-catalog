"""`GcsFileIO(credentials)`: every request is made with them, and none as the process."""

from __future__ import annotations

import threading

import google.auth
import pytest
import requests
from google.oauth2.credentials import Credentials

from opteryx_catalog import clients
from opteryx_catalog.iops import gcs

PATH = "gs://lake/t/data.parquet"


def _write(io):
    stream = io.new_output(PATH).create()
    stream.write(b"x")
    stream.close()


@pytest.fixture
def sent(monkeypatch):
    """The method and Authorization header of every request; the process has no credentials to use."""

    def no_process_identity(*_, **__):
        raise AssertionError("used the process's own identity")

    monkeypatch.delenv("STORAGE_EMULATOR_HOST", raising=False)
    monkeypatch.setattr(google.auth, "default", no_process_identity)
    monkeypatch.setattr(clients, "shared_storage_client", no_process_identity)
    headers = []

    def request(self, method, url, **kwargs):
        given = {k.lower(): v for k, v in (kwargs.get("headers") or {}).items()}
        headers.append((method, given.get("authorization")))
        response = requests.Response()
        response.status_code = 200
        response.headers["content-type"] = "application/json"
        response._content = b'{"done": true}'
        if "/batch/" in url:
            response.headers["content-type"] = "multipart/mixed; boundary=b"
            response._content = (
                b"--b\r\nContent-Type: application/http\r\n\r\n"
                b"HTTP/1.1 204 X\r\nContent-Length: 0\r\n\r\n\r\n--b--"
            )
        elif method.upper() == "DELETE":
            response.status_code = 204
        response.request = requests.Request(method, url).prepare()
        return response

    monkeypatch.setattr(requests.Session, "request", request)
    yield headers
    # Google's client looks buckets up on a thread, which must not outlive the stand-in.
    for thread in threading.enumerate():
        if "_fetch_background" in thread.name:
            thread.join()


@pytest.mark.parametrize(
    "use",
    [
        lambda io: io.new_input(PATH).open(),
        _write,
        lambda io: io.exists(PATH),
        lambda io: io.delete(PATH),
        lambda io: io.delete_many([PATH]),
        lambda io: io.copy(PATH, PATH + ".copy"),
        lambda io: io.list_files_or_raise("gs://lake/t/"),
        lambda io: io.list_files_with_stats("gs://lake/t/"),
    ],
    ids=["read", "write", "exists", "delete", "delete_many", "copy", "list", "stats"],
)
def test_every_request_carries_the_given_credential(sent, use):
    use(gcs.GcsFileIO(Credentials("workspace-a")))
    assert {token for _, token in sent} == {"Bearer workspace-a"}


def test_two_credentials_do_not_mix(sent):
    a, b = (gcs.GcsFileIO(Credentials(name)) for name in ("workspace-a", "workspace-b"))
    for io in (a, b, a):
        io.exists(PATH)
        io.delete_many([PATH])
    # GETs are the client's bucket lookups, on a thread, so in no fixed order.
    direct = [token for method, token in sent if method != "GET"]
    assert direct == [f"Bearer workspace-{w}" for w in "aabbaa"]
