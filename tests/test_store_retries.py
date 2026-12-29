"""botocore must not repeat a request on its own.

A conditional write that took effect but got an error answer would be sent again,
get 412 from its own first attempt, and look like a lost race. No network: a hook
answers every request with HTTP 500 before it is sent.
"""

from __future__ import annotations

import botocore.awsrequest
import pytest
from botocore.exceptions import ClientError

from s3lsm.config import EngineConfig
from s3lsm.store import ObjectStore


class _EmptyBody:
    def read(self, *args, **kwargs) -> bytes:
        return b""

    def stream(self, *args, **kwargs):
        return iter(())


@pytest.mark.parametrize("call", ["put_if_match", "put_if_absent", "get"])
def test_a_failed_request_is_sent_once(call: str) -> None:
    store = ObjectStore(EngineConfig(bucket="b", endpoint_url="http://127.0.0.1:1"))
    sent: list[str] = []

    def answer_500(request, **_):
        sent.append(request.method)
        return botocore.awsrequest.AWSResponse(request.url, 500, {}, _EmptyBody())

    store._client.meta.events.register("before-send.s3", answer_500)
    with pytest.raises(ClientError):
        if call == "put_if_match":
            store.put_if_match("k", b"x", '"abc"')
        elif call == "put_if_absent":
            store.put_if_absent("k", b"x")
        else:
            store.get("k")
    assert len(sent) == 1
