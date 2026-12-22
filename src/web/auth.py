"""
========================================
web/auth.py — Dashboard 鉴权相关 HTTP 路由
========================================

承载 /auth/* 这一组 cookie 会话鉴权接口（状态/首启设密/登录/登出/改密/安全问题急救）。
真正的会话/密码逻辑在 web/_shared.py，本文件只做 HTTP 入口与参数校验。

对外暴露：register(mcp) —— server.py 启动装配时调用，把下列路由挂到主 mcp 实例。
========================================
"""

import asyncio
from collections import OrderedDict
import ipaddress
import os
import secrets
import threading
import time

from starlette.requests import Request
from starlette.responses import Response

from . import _shared as sh

_MAX_PASSWORD_CHARS = 1024
_MAX_SECURITY_QUESTION_CHARS = 500
_MAX_SECURITY_ANSWER_CHARS = 1024
_PASSWORD_WORK_MAX_CONCURRENCY = 2
_RECOVERY_COOKIE_NAME = "ombre_recovery"
_RECOVERY_SESSION_TTL_SECONDS = 600
_RECOVERY_MAX_ACTIVE_SESSIONS = 64
_RECOVERY_MAX_SESSION_FAILURES = 5

_recovery_sessions: OrderedDict[str, dict] = OrderedDict()
_recovery_session_lock = threading.RLock()


class _CrossLoopSemaphore:
    """Small async context manager backed by a process-wide thread semaphore.

    FastMCP can serve requests from more than one event loop.  An
    ``asyncio.Semaphore`` binds contended waiters to one loop and therefore is
    not a process-wide KDF ceiling.  Non-blocking polling keeps acquisition off
    the executor, so queued login attempts cannot occupy every worker thread
    while the PBKDF2 jobs holding the slots wait behind them.
    """

    def __init__(self, value: int):
        self._semaphore = threading.BoundedSemaphore(value)

    async def __aenter__(self):
        while not self._semaphore.acquire(blocking=False):
            await asyncio.sleep(0.01)
        return self

    async def __aexit__(self, _exc_type, _exc, _tb):
        self._semaphore.release()


_setup_lock = _CrossLoopSemaphore(1)
_password_work_semaphore = _CrossLoopSemaphore(_PASSWORD_WORK_MAX_CONCURRENCY)


async def _await_password_worker(func, *args, **kwargs):
    worker = asyncio.create_task(asyncio.to_thread(func, *args, **kwargs))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        # A task may receive more than one cancellation while the executor
        # thread is still running. Keep shielding until it truly finishes;
        # otherwise each repeated disconnect could release another slot.
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                continue
        try:
            worker.result()
        except BaseException:
            pass
        raise


async def _run_password_work(func, *args, **kwargs):
    """Run a password KDF off-loop while enforcing one process-wide ceiling.

    ``asyncio.to_thread`` alone keeps the event loop responsive but its default
    executor can create many simultaneous PBKDF2 jobs. The semaphore bounds CPU
    pressure and remains held until a cancelled worker thread really stops.
    """
    async with _password_work_semaphore:
        return await _await_password_worker(func, *args, **kwargs)


async def _run_public_password_verification(request, verifier, secret):
    """Recheck per-source lockout after waiting for a global KDF slot."""
    async with _password_work_semaphore:
        retry = sh._login_retry_after(request)
        if retry:
            return False, retry
        verified = await _await_password_worker(verifier, secret)
        return verified, 0


def _json_object(body) -> dict | None:
    return body if isinstance(body, dict) else None


def _is_explicit_loopback_host(host: object) -> bool:
    """Accept only unambiguous loopback names and address literals."""
    value = str(host or "").strip().lower()
    if value in ("localhost", "localhost."):
        return True
    if not value or "%" in value:
        return False
    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        # This deliberately rejects DNS aliases and legacy numeric IPv4 forms
        # such as 127.1, 2130706433, or 0177.0.0.1. Browsers can interpret
        # those differently from Python, which would reopen DNS rebinding.
        return False


def _loopback_host_authority(authority: object) -> bool:
    """Validate a Host header as a loopback literal/name with optional port."""
    value = str(authority or "").strip()
    if not value or any(char.isspace() or char == "\\" for char in value):
        return False

    if value.startswith("["):
        close = value.find("]")
        if close <= 1:
            return False
        host = value[1:close]
        suffix = value[close + 1 :]
        if suffix and not suffix.startswith(":"):
            return False
        port_text = suffix[1:] if suffix else None
    else:
        if "[" in value or "]" in value or value.count(":") > 1:
            return False
        if ":" in value:
            host, port_text = value.rsplit(":", 1)
        else:
            host, port_text = value, None

    if port_text is not None:
        if (
            not port_text
            or not port_text.isascii()
            or not port_text.isdecimal()
        ):
            return False
        port = int(port_text)
        if not 1 <= port <= 65535:
            return False
    return _is_explicit_loopback_host(host)


def _request_has_one_loopback_host(request: Request) -> bool:
    headers = request.headers
    getlist = getattr(headers, "getlist", None)
    if callable(getlist):
        values = list(getlist("host"))
    else:
        value = headers.get("Host")
        if value is None:
            value = headers.get("host")
        values = [] if value is None else [value]
    return len(values) == 1 and _loopback_host_authority(values[0])


def _setup_request_allowed(request: Request) -> bool:
    """Allow password bootstrap locally, or remotely with an explicit secret."""
    configured_token = os.environ.get("OMBRE_SETUP_TOKEN", "").strip()
    supplied_token = request.headers.get("X-Ombre-Setup-Token", "").strip()
    if configured_token and supplied_token and sh._constant_time_text_equal(
        configured_token, supplied_token
    ):
        return True
    # Forwarding headers mean the browser is not the direct loopback peer.
    # Treat them conservatively even if the reverse proxy itself is local.
    if any(
        request.headers.get(name)
        for name in (
            "Forwarded",
            "X-Forwarded-For",
            "X-Forwarded-Host",
            "X-Forwarded-Proto",
        )
    ):
        return False
    client = getattr(request, "client", None)
    host = str(getattr(client, "host", "") or "").strip()
    return _is_explicit_loopback_host(host) and _request_has_one_loopback_host(
        request
    )


def _prune_recovery_sessions_locked(now: float) -> None:
    generation = sh._credential_generation_snapshot()
    for tok, meta in list(_recovery_sessions.items()):
        if (
            meta.get("expires", 0.0) <= now
            or meta.get("generation") != generation
            or meta.get("failures", 0) >= _RECOVERY_MAX_SESSION_FAILURES
        ):
            _recovery_sessions.pop(tok, None)


def _clear_recovery_sessions() -> None:
    with _recovery_session_lock:
        _recovery_sessions.clear()


def _issue_recovery_session() -> str:
    now = time.time()
    generation = sh._credential_generation_snapshot()
    with _recovery_session_lock:
        _prune_recovery_sessions_locked(now)
        while len(_recovery_sessions) >= _RECOVERY_MAX_ACTIVE_SESSIONS:
            _recovery_sessions.popitem(last=False)
        session_id = secrets.token_urlsafe(32)
        _recovery_sessions[session_id] = {
            "expires": now + _RECOVERY_SESSION_TTL_SECONDS,
            "generation": generation,
            "failures": 0,
        }
        return session_id


def _extract_recovery_session_id(request: Request) -> str:
    cookies = getattr(request, "cookies", None) or {}
    cookie_val = str(cookies.get(_RECOVERY_COOKIE_NAME, "") or "").strip()
    if cookie_val:
        return cookie_val
    headers = getattr(request, "headers", None) or {}
    header_val = str(headers.get("X-Ombre-Recovery-Session", "") or "").strip()
    if header_val:
        return header_val
    auth = str(headers.get("Authorization", "") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return ""


def _recovery_initiation_allowed(request: Request) -> tuple[bool, bool]:
    """Check whether caller may enter recovery and receive a recovery session.

    Returns ``(allowed, supplied_bad_secret)``.
    """
    if sh._is_authenticated(request):
        return True, False

    headers = getattr(request, "headers", None) or {}
    supplied_rec = str(headers.get("X-Ombre-Recovery-Token", "") or "").strip()
    supplied_setup = str(headers.get("X-Ombre-Setup-Token", "") or "").strip()
    configured_rec = os.environ.get("OMBRE_RECOVERY_TOKEN", "").strip()
    configured_setup = os.environ.get("OMBRE_SETUP_TOKEN", "").strip()

    if supplied_rec:
        target = configured_rec or configured_setup
        if target and sh._constant_time_text_equal(target, supplied_rec):
            return True, False
        return False, True

    if supplied_setup:
        if configured_setup and sh._constant_time_text_equal(
            configured_setup, supplied_setup
        ):
            return True, False
        return False, True

    return _setup_request_allowed(request), False


def _has_valid_recovery_session(request: Request) -> tuple[bool, bool]:
    """Check whether caller holds an active recovery session.

    Returns ``(valid, supplied_invalid_session)``.
    """
    if sh._is_authenticated(request):
        return True, False

    session_id = _extract_recovery_session_id(request)
    if not session_id:
        return False, False

    now = time.time()
    with _recovery_session_lock:
        _prune_recovery_sessions_locked(now)
        meta = _recovery_sessions.get(session_id)
        if meta is None:
            return False, True
        _recovery_sessions.move_to_end(session_id)
        return True, False


def _record_recovery_session_failure(request: Request) -> None:
    session_id = _extract_recovery_session_id(request)
    if not session_id:
        return
    with _recovery_session_lock:
        meta = _recovery_sessions.get(session_id)
        if meta is None:
            return
        failures = int(meta.get("failures", 0)) + 1
        meta["failures"] = failures
        if failures >= _RECOVERY_MAX_SESSION_FAILURES:
            _recovery_sessions.pop(session_id, None)


def _revoke_mcp_grants() -> None:
    # Delayed import avoids an auth<->oauth module initialization cycle.
    from .oauth import revoke_all_mcp_grants

    revoke_all_mcp_grants()


def _commit_password_rotation(
    proof: sh.CredentialProof,
    password_hash: str,
) -> str | None:
    """Commit one password rotation in a crash-safe, stale-proof-safe order.

    Persisted sessions are revoked first, then OAuth grants, and only then is
    the new password published.  Therefore an OAuth persistence failure can
    never leave a new password paired with old access/refresh grants.  The
    credential guard also prevents code/token issuance from entering between
    these file commits.
    """
    with sh._credential_state_guard():
        if not sh._credential_proof_matches_locked(proof):
            return None
        sh._revoke_all_sessions()
        _revoke_mcp_grants()
        committed = sh._save_prehashed_password(
            password_hash,
            keep_qa=True,
            advance_generation=False,
        )
        if not committed:  # pragma: no cover - guard makes this unreachable
            raise sh.CredentialChangedError("credential changed during rotation")
        return sh._create_session()


def _persistence_failure_response(action: str, error: Exception) -> Response:
    """Return an explicit fail-closed result without leaking private details."""
    from starlette.responses import JSONResponse

    sh.logger.error("[auth] %s could not be committed: %s", action, error)
    return JSONResponse(
        {"error": "安全状态无法持久化，请检查存储后重试"},
        status_code=503,
        headers={"Retry-After": "5", "Cache-Control": "no-store"},
    )


def register(mcp) -> None:
    """把 /auth/* 路由注册到传入的 FastMCP 实例。"""

    @mcp.custom_route("/auth/status", methods=["GET"])
    async def auth_status(request: Request) -> Response:
        """Return auth state (authenticated, setup_needed)."""
        from starlette.responses import JSONResponse
        return JSONResponse(
            {
                "authenticated": sh._is_authenticated(request),
                "setup_needed": sh._is_setup_needed(),
            },
            headers={"Cache-Control": "no-store"},
        )

    @mcp.custom_route("/auth/setup", methods=["POST"])
    async def auth_setup_endpoint(request: Request) -> Response:
        """Initial password setup (only when no password is configured)."""
        from starlette.responses import JSONResponse
        if not sh._is_setup_needed():
            return JSONResponse({"error": "Already configured"}, status_code=400)
        if not _setup_request_allowed(request):
            return JSONResponse(
                {
                    "error": (
                        "Initial password setup is local-only. Set "
                        "OMBRE_DASHBOARD_PASSWORD before public deployment, or "
                        "supply X-Ombre-Setup-Token matching OMBRE_SETUP_TOKEN."
                    )
                },
                status_code=403,
            )
        retry = sh._login_retry_after(request)
        if retry:
            return JSONResponse(
                {"error": f"尝试过于频繁，请 {retry} 秒后再试"},
                status_code=429,
                headers={"Retry-After": str(retry)},
            )
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)
        body = _json_object(body)
        if body is None:
            return JSONResponse({"error": "JSON body must be an object"}, status_code=400)
        password = body.get("password", "")
        if not isinstance(password, str):
            return JSONResponse({"error": "password must be a string"}, status_code=400)
        password = password.strip()
        if not 6 <= len(password) <= _MAX_PASSWORD_CHARS:
            return JSONResponse({"error": "密码长度必须在 6-1024 位之间"}, status_code=400)
        # Two public first-run requests can both pass the optimistic check
        # above while either one is awaiting/parsing its body.  Recheck and
        # initialize under one process-wide lock so exactly one password and
        # one administrator session can win the bootstrap race.
        async with _setup_lock:
            if not sh._is_setup_needed():
                return JSONResponse({"error": "Already configured"}, status_code=400)
            try:
                sh._revoke_all_sessions()
                _revoke_mcp_grants()
                await _run_password_work(sh._save_password_hash, password)
                token = sh._create_session()
            except Exception as e:
                return _persistence_failure_response("initial setup", e)
        resp = JSONResponse({"ok": True})
        sh._set_session_cookie(resp, token, request)
        return resp

    @mcp.custom_route("/auth/login", methods=["POST"])
    async def auth_login(request: Request) -> Response:
        """Login with password."""
        from starlette.responses import JSONResponse
        retry = sh._login_retry_after(request)
        if retry:
            return JSONResponse(
                {"error": f"尝试过于频繁，请 {retry} 秒后再试"},
                status_code=429,
                headers={"Retry-After": str(retry)},
            )
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)
        body = _json_object(body)
        if body is None:
            sh._record_login_failure(request)
            return JSONResponse({"error": "JSON body must be an object"}, status_code=400)
        password = body.get("password", "")
        if not isinstance(password, str) or len(password) > _MAX_PASSWORD_CHARS:
            sh._record_login_failure(request)
            return JSONResponse({"error": "密码格式无效"}, status_code=400)
        global_retry = sh._reserve_global_login_attempt()
        if global_retry:
            return JSONResponse(
                {"error": f"登录服务繁忙，请 {global_retry} 秒后重试"},
                status_code=429,
                headers={"Retry-After": str(global_retry)},
            )
        verified, queued_retry = await _run_public_password_verification(
            request, sh._verify_password_for_rotation, password
        )
        if queued_retry:
            return JSONResponse(
                {"error": f"尝试过于频繁，请 {queued_retry} 秒后再试"},
                status_code=429,
                headers={"Retry-After": str(queued_retry)},
            )
        if verified:
            sh._record_login_success(request)
            try:
                token = sh._create_session_for_credential(verified)
            except Exception as e:
                return _persistence_failure_response("login session", e)
            if token is None:
                return JSONResponse(
                    {"error": "密码已变更，请重新登录"},
                    status_code=409,
                    headers={"Cache-Control": "no-store"},
                )
            resp = JSONResponse({"ok": True})
            sh._set_session_cookie(resp, token, request)
            return resp
        sh._record_login_failure(request)
        return JSONResponse({"error": "密码错误"}, status_code=401)

    @mcp.custom_route("/auth/logout", methods=["POST"])
    async def auth_logout(request: Request) -> Response:
        """Invalidate session."""
        from starlette.responses import JSONResponse
        token = request.cookies.get("ombre_session")
        if token:
            try:
                sh._revoke_session(token)
            except Exception as e:
                return _persistence_failure_response("logout", e)
        resp = JSONResponse({"ok": True})
        resp.delete_cookie("ombre_session")
        return resp

    @mcp.custom_route("/auth/change-password", methods=["POST"])
    async def auth_change_password(request: Request) -> Response:
        """Change dashboard password (requires current password)."""
        from starlette.responses import JSONResponse
        err = sh._require_auth(request)
        if err:
            return err
        if os.environ.get("OMBRE_DASHBOARD_PASSWORD", ""):
            return JSONResponse({"error": "当前使用环境变量密码，请直接修改 OMBRE_DASHBOARD_PASSWORD"}, status_code=400)
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)
        body = _json_object(body)
        if body is None:
            return JSONResponse({"error": "JSON body must be an object"}, status_code=400)
        current = body.get("current", "")
        new_pwd = body.get("new", "")
        if not isinstance(current, str) or not isinstance(new_pwd, str):
            return JSONResponse({"error": "密码格式无效"}, status_code=400)
        new_pwd = new_pwd.strip()
        if len(current) > _MAX_PASSWORD_CHARS:
            return JSONResponse({"error": "当前密码格式无效"}, status_code=400)
        proof = await _run_password_work(
            sh._verify_password_for_rotation, current
        )
        if proof is None:
            return JSONResponse({"error": "当前密码错误"}, status_code=401)
        if not 6 <= len(new_pwd) <= _MAX_PASSWORD_CHARS:
            return JSONResponse({"error": "新密码长度必须在 6-1024 位之间"}, status_code=400)
        try:
            password_hash = await _run_password_work(sh._hash_secret, new_pwd)
            token = _commit_password_rotation(proof, password_hash)
        except Exception as e:
            return _persistence_failure_response("password change", e)
        if token is None:
            return JSONResponse(
                {"error": "凭据已变更，请重试"},
                status_code=409,
                headers={"Cache-Control": "no-store"},
            )
        resp = JSONResponse({"ok": True})
        sh._set_session_cookie(resp, token, request)
        return resp

    @mcp.custom_route("/auth/recovery-question", methods=["GET", "POST"])
    async def auth_recovery_question(request: Request) -> Response:
        """Issue a short-lived recovery session (POST) or read question within one (GET)."""
        from starlette.responses import JSONResponse

        retry = sh._login_retry_after(request)
        if retry:
            return JSONResponse(
                {"error": f"尝试过于频繁，请 {retry} 秒后再试"},
                status_code=429,
                headers={"Retry-After": str(retry), "Cache-Control": "no-store"},
            )

        method = str(getattr(request, "method", "GET") or "GET").upper()
        if method == "POST":
            allowed, bad_secret = _recovery_initiation_allowed(request)
            if not allowed:
                if bad_secret:
                    sh._record_login_failure(request)
                return JSONResponse(
                    {"error": "Unauthorized"},
                    status_code=401,
                    headers={"Cache-Control": "no-store"},
                )
            session_id = _issue_recovery_session()
            resp = JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})
            resp.set_cookie(
                _RECOVERY_COOKIE_NAME,
                session_id,
                httponly=True,
                samesite="lax",
                secure=sh._is_https_request(request),
                max_age=_RECOVERY_SESSION_TTL_SECONDS,
                path="/auth",
            )
            return resp

        valid, supplied_invalid = _has_valid_recovery_session(request)
        if not valid:
            if supplied_invalid:
                sh._record_login_failure(request)
            return JSONResponse(
                {"error": "Unauthorized"},
                status_code=401,
                headers={"Cache-Control": "no-store"},
            )
        q = sh._load_auth_data().get("security_question", "")
        return JSONResponse(
            {"question": q or None},
            headers={"Cache-Control": "no-store"},
        )

    @mcp.custom_route("/auth/recover", methods=["POST"])
    async def auth_recover(request: Request) -> Response:
        """Reset password via security question answer."""
        from starlette.responses import JSONResponse
        if os.environ.get("OMBRE_DASHBOARD_PASSWORD", ""):
            return JSONResponse({"error": "当前使用环境变量密码，无法通过安全问题重置"}, status_code=400)
        if not sh._load_auth_data().get("security_answer_hash"):
            return JSONResponse({"error": "未设置安全问题，无法使用急救模式"}, status_code=400)
        retry = sh._login_retry_after(request)
        if retry:
            return JSONResponse(
                {"error": f"尝试过于频繁，请 {retry} 秒后再试"},
                status_code=429,
                headers={"Retry-After": str(retry)},
            )
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)
        body = _json_object(body)
        if body is None:
            _record_recovery_session_failure(request)
            sh._record_login_failure(request)
            return JSONResponse({"error": "JSON body must be an object"}, status_code=400)
        answer = body.get("answer", "")
        new_pwd = body.get("new_password", "")
        if not isinstance(answer, str) or not isinstance(new_pwd, str):
            _record_recovery_session_failure(request)
            sh._record_login_failure(request)
            return JSONResponse({"error": "恢复参数格式无效"}, status_code=400)
        new_pwd = new_pwd.strip()
        if len(answer) > _MAX_SECURITY_ANSWER_CHARS:
            _record_recovery_session_failure(request)
            sh._record_login_failure(request)
            return JSONResponse({"error": "答案格式无效"}, status_code=400)
        global_retry = sh._reserve_global_login_attempt()
        if global_retry:
            return JSONResponse(
                {"error": f"登录服务繁忙，请 {global_retry} 秒后重试"},
                status_code=429,
                headers={"Retry-After": str(global_retry)},
            )
        verified, queued_retry = await _run_public_password_verification(
            request, sh._verify_security_answer_for_rotation, answer
        )
        if queued_retry:
            return JSONResponse(
                {"error": f"尝试过于频繁，请 {queued_retry} 秒后再试"},
                status_code=429,
                headers={"Retry-After": str(queued_retry)},
            )
        if not verified:
            _record_recovery_session_failure(request)
            sh._record_login_failure(request)
            return JSONResponse({"error": "答案不正确"}, status_code=401)
        if not 6 <= len(new_pwd) <= _MAX_PASSWORD_CHARS:
            return JSONResponse({"error": "新密码长度必须在 6-1024 位之间"}, status_code=400)
        try:
            password_hash = await _run_password_work(sh._hash_secret, new_pwd)
            token = _commit_password_rotation(verified, password_hash)
        except Exception as e:
            return _persistence_failure_response("password recovery", e)
        if token is None:
            return JSONResponse(
                {"error": "恢复凭据已变更，请重试"},
                status_code=409,
                headers={"Cache-Control": "no-store"},
            )
        _clear_recovery_sessions()
        sh._record_login_success(request)
        resp = JSONResponse({"ok": True})
        sh._set_session_cookie(resp, token, request)
        resp.delete_cookie(_RECOVERY_COOKIE_NAME, path="/auth")
        return resp

    @mcp.custom_route("/auth/security-question", methods=["POST"])
    async def auth_set_security_question(request: Request) -> Response:
        """Set or update the security question (requires login)."""
        from starlette.responses import JSONResponse
        err = sh._require_auth(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)
        body = _json_object(body)
        if body is None:
            return JSONResponse({"error": "JSON body must be an object"}, status_code=400)
        question = body.get("question", "")
        answer = body.get("answer", "")
        if not isinstance(question, str) or not isinstance(answer, str):
            return JSONResponse({"error": "问题和答案必须是字符串"}, status_code=400)
        question = question.strip()
        answer = answer.strip()
        if not question or not answer:
            return JSONResponse({"error": "问题和答案不能为空"}, status_code=400)
        if (
            len(question) > _MAX_SECURITY_QUESTION_CHARS
            or len(answer) > _MAX_SECURITY_ANSWER_CHARS
        ):
            return JSONResponse({"error": "问题或答案过长"}, status_code=400)
        generation = sh._authenticated_credential_generation(request)
        if generation is None:
            return JSONResponse({"error": "Unauthorized"}, status_code=401)
        try:
            saved = await _run_password_work(
                sh._save_security_qa,
                question,
                answer,
                expected_generation=generation,
            )
        except Exception as e:
            return _persistence_failure_response("security question update", e)
        if not saved:
            return JSONResponse(
                {"error": "凭据已变更，请重试"},
                status_code=409,
                headers={"Cache-Control": "no-store"},
            )
        return JSONResponse({"ok": True})
