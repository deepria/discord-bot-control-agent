import os
import time

from fastapi.testclient import TestClient

os.environ.setdefault("RIO_AGENT_TOKEN", "test-token")

import app as module  # noqa: E402


def test_apply_waits_for_startup_revision_without_duplicate_restart(monkeypatch):
    client = TestClient(module.app)
    monkeypatch.setattr(module, "require_console_admin", lambda _actor: None)
    monkeypatch.setattr(module, "append_operation", lambda _record: None)
    restarts = []
    requests = set()
    monkeypatch.setattr(module, "restart_for_settings", lambda: not restarts.append(True))

    def call(action, **kwargs):
        if action == "begin":
            request = kwargs["request_id"]
            new = request not in requests
            requests.add(request)
            return {"started": new, "snapshot": {"operation": {"state": "applying"}}}
        if action == "status":
            return {"operation": {"state": "applied", "request_id": next(iter(requests)), "deadline": time.time()}}
        return {"saved_revision": "a" * 32, "operation": {"state": "applying"}}

    monkeypatch.setattr(module, "startup_settings_call", call)
    payload = {
        "actor_id": "123",
        "revision": "a" * 32,
        "request_id": "54d2608b-e9bc-4c2b-9292-2b572bd67702",
    }
    headers = {"Authorization": f"Bearer {module.TOKEN}"}
    for _ in range(2):
        response = client.post("/settings/startup/apply", headers=headers, json=payload)
        assert response.status_code == 202
        assert response.json()["operation"]["state"] == "applying"
    assert restarts == [True]


def test_startup_keys_are_not_echoed_on_invalid_request():
    client = TestClient(module.app)
    response = client.put(
        "/settings/startup", headers={"Authorization": f"Bearer {module.TOKEN}"},
        json={"credentials": {"invalid-provider": "example-secret"}},
    )
    assert response.status_code == 422
    assert "example-secret" not in response.text
