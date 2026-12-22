import json
from types import SimpleNamespace

import pytest

from web import _shared as sh
from web import auth as auth_web


class FakeMCP:
    def __init__(self):
        self.routes = {}

    def custom_route(self, path, methods):
        def decorator(handler):
            for method in methods:
                self.routes[(method, path)] = handler
            return handler

        return decorator


class DummyRequest:
    def __init__(
        self,
        *,
        method="GET",
        body=None,
        headers=None,
        cookies=None,
        client_host="203.0.113.42",
    ):
        self.method = method
        self._body = {} if body is None else body
        self.headers = headers or {}
        self.cookies = cookies or {}
        self.client = SimpleNamespace(host=client_host)
        self.url = SimpleNamespace(scheme="https")

    async def json(self):
        return self._body


@pytest.fixture(autouse=True)
def reset_recovery_and_login_state(tmp_path, monkeypatch):
    monkeypatch.setitem(sh.config, "buckets_dir", str(tmp_path))
    monkeypatch.delenv("OMBRE_DASHBOARD_PASSWORD", raising=False)
    monkeypatch.delenv("OMBRE_SETUP_TOKEN", raising=False)
    monkeypatch.delenv("OMBRE_RECOVERY_TOKEN", raising=False)
    sh._sessions.clear()
    sh._login_failures.clear()
    sh._login_locked_until.clear()
    sh._login_source_lru.clear()
    sh._login_global_attempts.clear()
    auth_web._clear_recovery_sessions()
    yield
    sh._sessions.clear()
    sh._login_failures.clear()
    sh._login_locked_until.clear()
    sh._login_source_lru.clear()
    sh._login_global_attempts.clear()
    auth_web._clear_recovery_sessions()


def _extract_cookie_value(resp, cookie_name: str) -> str:
    header = resp.headers.get("set-cookie", "")
    for part in header.split(";"):
        part = part.strip()
        if part.startswith(cookie_name + "="):
            return part.split("=", 1)[1]
    return ""


@pytest.mark.asyncio
async def test_recovery_question_rejects_anonymous_public_requests(tmp_path):
    (tmp_path / ".dashboard_auth.json").write_text(
        json.dumps(
            {
                "password_hash": sh._hash_secret("secret-pass"),
                "security_question": "测试找回问题",
                "security_answer_hash": sh._hash_secret("测试答案"),
            }
        ),
        encoding="utf-8",
    )
    mcp = FakeMCP()
    auth_web.register(mcp)

    get_resp = await mcp.routes[("GET", "/auth/recovery-question")](
        DummyRequest(method="GET", client_host="203.0.113.50")
    )
    assert get_resp.status_code == 401
    assert "测试找回问题" not in get_resp.body.decode("utf-8")

    post_resp = await mcp.routes[("POST", "/auth/recovery-question")](
        DummyRequest(method="POST", client_host="203.0.113.50")
    )
    assert post_resp.status_code == 401


@pytest.mark.asyncio
async def test_recovery_session_allows_question_read_and_caps_wrong_answers(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("OMBRE_RECOVERY_TOKEN", "recovery-boot-secret")
    (tmp_path / ".dashboard_auth.json").write_text(
        json.dumps(
            {
                "password_hash": sh._hash_secret("old-secret-pass"),
                "security_question": "受保护的找回问题",
                "security_answer_hash": sh._hash_secret("正确答案"),
            }
        ),
        encoding="utf-8",
    )
    mcp = FakeMCP()
    auth_web.register(mcp)

    # Enter recovery step and acquire recovery session cookie
    init_resp = await mcp.routes[("POST", "/auth/recovery-question")](
        DummyRequest(
            method="POST",
            headers={"X-Ombre-Recovery-Token": "recovery-boot-secret"},
            client_host="203.0.113.60",
        )
    )
    assert init_resp.status_code == 200
    rec_cookie = _extract_cookie_value(init_resp, "ombre_recovery")
    assert rec_cookie

    # With recovery session, reading the recovery question succeeds
    q_resp = await mcp.routes[("GET", "/auth/recovery-question")](
        DummyRequest(
            method="GET",
            cookies={"ombre_recovery": rec_cookie},
            client_host="203.0.113.60",
        )
    )
    assert q_resp.status_code == 200
    assert json.loads(q_resp.body)["question"] == "受保护的找回问题"

    # Wrong answers on /auth/recover are limited: after threshold, both the
    # recovery session is burned AND client rate limit locks out with 429.
    for idx in range(auth_web._RECOVERY_MAX_SESSION_FAILURES):
        fail_resp = await mcp.routes[("POST", "/auth/recover")](
            DummyRequest(
                method="POST",
                body={"answer": f"wrong-{idx}", "new_password": "new-valid-password"},
                cookies={"ombre_recovery": rec_cookie},
                client_host=f"198.51.100.{idx + 1}",
            )
        )
        assert fail_resp.status_code == 401

    # Even from a fresh IP, the exhausted recovery session can no longer read the question
    burned_resp = await mcp.routes[("GET", "/auth/recovery-question")](
        DummyRequest(
            method="GET",
            cookies={"ombre_recovery": rec_cookie},
            client_host="198.51.100.250",
        )
    )
    assert burned_resp.status_code == 401

    # And repeated wrong answers from a single IP hit 429 lockout
    for _ in range(sh._LOGIN_MAX_FAILURES):
        await mcp.routes[("POST", "/auth/recover")](
            DummyRequest(
                method="POST",
                body={"answer": "wrong", "new_password": "new-valid-password"},
                client_host="203.0.113.99",
            )
        )
    locked_resp = await mcp.routes[("POST", "/auth/recover")](
        DummyRequest(
            method="POST",
            body={"answer": "wrong", "new_password": "new-valid-password"},
            client_host="203.0.113.99",
        )
    )
    assert locked_resp.status_code == 429
