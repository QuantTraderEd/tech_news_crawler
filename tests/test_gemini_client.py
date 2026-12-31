import json
import logging
import datetime as dt
from unittest.mock import MagicMock

import httpx2
import pytest
from google import genai
from google.auth import exceptions as auth_exceptions
from google.genai import types, errors

from src.services import gemini_client
from src.services.gemini_config import GeminiConfigError

DUMMY_API_KEY = "dummy-gemini-client-unit-test-key-0123456789"


class StepClock:
    """시간 한도·쿨다운·백오프 테스트용 결정적 모노토닉 시계. sleep 호출 시 시계를 함께 전진시킬 수 있다."""

    def __init__(self, current: float = 0.0):
        self.current = current
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.current

    def advance(self, seconds: float) -> None:
        self.current += seconds

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.current += seconds


def _ok_body(text: str, finish_reason: str = "STOP", **candidate_fields) -> dict:
    candidate = {
        "content": {"role": "model", "parts": [{"text": text}]},
        "finishReason": finish_reason,
    }
    candidate.update(candidate_fields)
    return {"candidates": [candidate]}


def _error_body(code: int, status: str, message: str, details: list | None = None) -> dict:
    body: dict = {"error": {"code": code, "message": message, "status": status}}
    if details is not None:
        body["error"]["details"] = details
    return body


def _http(status: int, body, *, headers: dict | None = None):
    if isinstance(body, str):
        return lambda: httpx2.Response(status, text=body, headers=headers)
    return lambda: httpx2.Response(status, json=body, headers=headers)


class FakeGeminiServer:
    """httpx2.MockTransport 핸들러. 요청을 기록하고 정해 둔 응답·예외를 차례로 돌려준다."""

    def __init__(self):
        self.items: list = []
        self.requests: list[httpx2.Request] = []

    def respond(self, *items) -> None:
        self.items = list(items)

    def handler(self, request: httpx2.Request):
        self.requests.append(request)
        item = self.items.pop(0) if len(self.items) > 1 else self.items[0]
        if isinstance(item, BaseException):
            raise item
        return item()


def _make_sdk_client(server: FakeGeminiServer, *, client_retry_attempts: int | None = None) -> genai.Client:
    http_opts_kwargs: dict = {"client_args": {"transport": httpx2.MockTransport(server.handler)}}
    if client_retry_attempts is not None:
        http_opts_kwargs["retry_options"] = types.HttpRetryOptions(
            attempts=client_retry_attempts,
            initial_delay=0.01,
            max_delay=0.02,
            http_status_codes=[429, 500, 503],
        )
    return genai.Client(
        api_key=DUMMY_API_KEY,
        vertexai=False,
        http_options=types.HttpOptions(**http_opts_kwargs),
    )


def _ok_response(text: str) -> types.GenerateContentResponse:
    return types.GenerateContentResponse(
        candidates=[
            types.Candidate(
                content=types.Content(role="model", parts=[types.Part(text=text)]),
                finish_reason=types.FinishReason.STOP,
            )
        ]
    )


@pytest.fixture
def clean_genai_env(monkeypatch):
    for name in (
        "GOOGLE_GENAI_HTTP_CLIENT",
        "GOOGLE_GENAI_USE_VERTEXAI",
        "GOOGLE_GENAI_CLIENT_MODE",
        "GOOGLE_GEMINI_BASE_URL",
        "GOOGLE_GENAI_API_VERSION",
    ):
        monkeypatch.delenv(name, raising=False)


# ============================================================
# 1. RetryInfo · Retry-After · 메시지 대기 시간 파싱
# ============================================================

@pytest.mark.parametrize(
    "retry_delay, expected",
    [
        ("28s", 28.0),
        ("28.123456789s", pytest.approx(28.123456789)),
        ("500ms", 0.5),
        ("1m30s", 90.0),
        ("1h2m3.5s", 3723.5),
        ("2m", 120.0),
        ({"seconds": 15, "nanos": 500_000_000}, 15.5),
        (12, 12.0),
        (12.5, 12.5),
    ],
    ids=["28s", "fractional_s", "ms", "1m30s", "hms", "2m", "dict_duration", "int", "float"],
)
def test_parse_retry_delay_from_retry_info(retry_delay, expected):
    """google.rpc.RetryInfo 의 다양한 Duration 형식을 초 단위로 정확히 파싱한다."""
    exc = errors.ClientError(
        429,
        _error_body(
            429,
            "RESOURCE_EXHAUSTED",
            "quota exceeded",
            [{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": retry_delay}],
        ),
    )
    assert gemini_client.parse_retry_delay_seconds(exc) == expected


def test_parse_retry_delay_from_retry_after_header_seconds_and_http_date():
    """RetryInfo 가 없으면 Retry-After 헤더(초 숫자·RFC 7231 HTTP 날짜)를 파싱한다."""
    resp_sec = httpx2.Response(429, headers={"Retry-After": "33"})
    exc_sec = errors.ClientError(429, _error_body(429, "RESOURCE_EXHAUSTED", "quota"), resp_sec)
    assert gemini_client.parse_retry_delay_seconds(exc_sec) == 33.0

    now_utc = dt.datetime(2026, 12, 31, 9, 0, 0, tzinfo=dt.timezone.utc)
    resp_date = httpx2.Response(429, headers={"retry-after": "Thu, 31 Dec 2026 09:00:45 GMT"})
    exc_date = errors.ClientError(429, _error_body(429, "RESOURCE_EXHAUSTED", "quota"), resp_date)
    assert gemini_client.parse_retry_delay_seconds(exc_date, now_utc=now_utc) == 45.0

    # RetryInfo 가 헤더보다 우선한다
    resp_both = httpx2.Response(429, headers={"Retry-After": "99"})
    exc_both = errors.ClientError(
        429,
        _error_body(
            429,
            "RESOURCE_EXHAUSTED",
            "Please retry in 50s.",
            [{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "17s"}],
        ),
        resp_both,
    )
    assert gemini_client.parse_retry_delay_seconds(exc_both) == 17.0


@pytest.mark.parametrize(
    "message, expected",
    [
        ("Quota exceeded. Please retry in 28.5s.", 28.5),
        ("Please retry in 750ms.", 0.75),
        ("No retry hint here", None),
        ("Please retry in 0s.", None),
    ],
    ids=["seconds", "milliseconds", "missing", "zero"],
)
def test_parse_retry_delay_from_message_fallback(message, expected):
    """RetryInfo 와 Retry-After 가 없으면 메시지 텍스트의 'retry in ...' 패턴으로 폴백한다."""
    exc = errors.ClientError(429, _error_body(429, "RESOURCE_EXHAUSTED", message))
    assert gemini_client.parse_retry_delay_seconds(exc) == expected


@pytest.mark.parametrize(
    "bad_delay",
    ["0s", "-5s", "abc", "", None, True, float("inf"), float("nan"), {"seconds": 0, "nanos": 0}],
)
def test_parse_retry_delay_rejects_invalid_values(bad_delay):
    """0 이하·NaN·무한대·불리언·깨진 문자열은 무시하고 None 을 반환한다."""
    exc = errors.ClientError(
        429,
        _error_body(
            429,
            "RESOURCE_EXHAUSTED",
            "quota",
            [{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": bad_delay}],
        ),
    )
    assert gemini_client.parse_retry_delay_seconds(exc) is None


# ============================================================
# 2. 오류 분류기 (config / fatal / retryable / non_retryable)
# ============================================================

@pytest.mark.parametrize(
    "exc, expected_reason",
    [
        (errors.ClientError(401, _error_body(401, "UNAUTHENTICATED", "invalid credentials")), gemini_client.REASON_AUTH_ERROR),
        (errors.ClientError(403, _error_body(403, "PERMISSION_DENIED", "billing disabled")), gemini_client.REASON_PERMISSION_OR_BILLING),
        (errors.ClientError(404, _error_body(404, "NOT_FOUND", "models/old-model not found")), gemini_client.REASON_MODEL_NOT_FOUND),
        (
            errors.ClientError(
                400,
                _error_body(
                    400,
                    "INVALID_ARGUMENT",
                    "API key not valid. Please pass a valid API key.",
                    [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "API_KEY_INVALID"}],
                ),
            ),
            gemini_client.REASON_INVALID_API_KEY,
        ),
        (
            errors.ClientError(
                400,
                _error_body(400, "INVALID_ARGUMENT", "API key not valid."),
            ),
            gemini_client.REASON_INVALID_API_KEY,
        ),
        (
            errors.ClientError(
                429,
                _error_body(
                    429,
                    "RESOURCE_EXHAUSTED",
                    "Daily limit reached.",
                    [
                        {
                            "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                            "violations": [{"quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier"}],
                        },
                        {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "20s"},
                    ],
                ),
            ),
            gemini_client.REASON_DAILY_QUOTA_EXHAUSTED,
        ),
        (
            errors.ClientError(
                429,
                _error_body(
                    429,
                    "RESOURCE_EXHAUSTED",
                    "Quota exceeded for metric: x, limit: 0, model: gemini-3.5-flash-lite",
                ),
            ),
            gemini_client.REASON_DAILY_QUOTA_EXHAUSTED,
        ),
        (
            errors.ClientError(
                429,
                _error_body(
                    429,
                    "RESOURCE_EXHAUSTED",
                    "Too many requests",
                    [{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "120s"}],
                ),
            ),
            gemini_client.REASON_LONG_RETRY_DELAY,
        ),
    ],
    ids=[
        "401",
        "403",
        "404",
        "400_error_info_invalid_key",
        "400_msg_invalid_key",
        "429_per_day",
        "429_limit_zero",
        "429_long_retry_delay",
    ],
)
def test_classify_error_fatal(exc, expected_reason):
    result = gemini_client.classify_error(exc)
    assert result.kind == "fatal"
    assert result.reason_code == expected_reason


@pytest.mark.parametrize(
    "exc",
    [
        errors.ClientError(
            429,
            _error_body(
                429,
                "RESOURCE_EXHAUSTED",
                "RPM exceeded",
                [
                    {
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [{"quotaId": "GenerateRequestsPerMinutePerProjectPerModel-FreeTier"}],
                    },
                    {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "28s"},
                ],
            ),
        ),
        errors.ClientError(408, _error_body(408, "REQUEST_TIMEOUT", "timeout")),
        errors.ServerError(500, _error_body(500, "INTERNAL", "internal")),
        errors.ServerError(502, _error_body(502, "BAD_GATEWAY", "bad gateway")),
        errors.ServerError(503, _error_body(503, "UNAVAILABLE", "overloaded")),
        errors.ServerError(504, _error_body(504, "DEADLINE_EXCEEDED", "deadline")),
        errors.ServerError(529, _error_body(529, "OVERLOADED", "overloaded")),
        httpx2.ReadTimeout("read timed out"),
        httpx2.ConnectTimeout("connect timed out"),
        httpx2.ConnectError("connection refused"),
        httpx2.ReadError("connection reset"),
        httpx2.RemoteProtocolError("server disconnected"),
        auth_exceptions.TransportError("auth transport error"),
    ],
    ids=[
        "429_rpm",
        "408",
        "500",
        "502",
        "503",
        "504",
        "529",
        "read_timeout",
        "connect_timeout",
        "connect_error",
        "read_error",
        "remote_protocol_error",
        "auth_transport",
    ],
)
def test_classify_error_retryable(exc):
    result = gemini_client.classify_error(exc)
    assert result.kind == "retryable"


@pytest.mark.parametrize(
    "exc",
    [
        errors.ClientError(400, _error_body(400, "INVALID_ARGUMENT", "Request payload too large.")),
        ValueError("Gemini API 응답에 텍스트가 없습니다 (block_reason=SAFETY, finish_reason=None)"),
        RuntimeError("unexpected"),
    ],
    ids=["400_bad_request", "empty_response_value_error", "runtime_error"],
)
def test_classify_error_non_retryable(exc):
    result = gemini_client.classify_error(exc)
    assert result.kind == "non_retryable"


def test_classify_error_config_error():
    result = gemini_client.classify_error(GeminiConfigError("missing key"))
    assert result.kind == "config"


# ============================================================
# 3. 환경 변수 설정 로더
# ============================================================

def test_load_config_from_env_parses_valid_and_falls_back_on_invalid(caplog):
    """유효한 환경 변수는 반영하고, 0(RUN_BUDGET)은 무제한(None), 잘못된 값은 WARNING 후 기본값을 쓴다."""
    cfg = gemini_client.load_config_from_env(
        env={
            "GEMINI_RUN_BUDGET_SEC": "0",
            "GEMINI_CALL_TIMEOUT_SEC": "240",
            "GEMINI_REQUEST_TIMEOUT_SEC": "90",
            "GEMINI_MAX_RETRY_DELAY_SEC": "45",
            "GEMINI_CONSECUTIVE_FAILURE_LIMIT": "3",
        }
    )
    assert cfg.run_budget_sec is None
    assert cfg.call_timeout_sec == 240.0
    assert cfg.request_timeout_sec == 90.0
    assert cfg.max_retry_delay_sec == 45.0
    assert cfg.consecutive_transient_limit == 3

    caplog.set_level(logging.WARNING, logger=gemini_client.logger.name)
    bad_cfg = gemini_client.load_config_from_env(
        env={
            "GEMINI_RUN_BUDGET_SEC": "-10",
            "GEMINI_CALL_TIMEOUT_SEC": "nan",
            "GEMINI_REQUEST_TIMEOUT_SEC": "abc",
            "GEMINI_MAX_RETRY_DELAY_SEC": "0",
            "GEMINI_CONSECUTIVE_FAILURE_LIMIT": "0",
        }
    )
    defaults = gemini_client.GeminiClientConfig()
    assert bad_cfg == defaults
    assert len(caplog.records) == 5


# ============================================================
# 4. SDK MockTransport 통합: 이중 재시도 차단 · 429 대기 · 동적 타임아웃
# ============================================================

def test_sdk_prevents_double_retry_even_when_sdk_client_has_own_retry_options(clean_genai_env):
    """주입된 genai.Client 에 자체 retry_options 가 있어도 요청당 attempts=1 로 덮어써 정확히 max_attempts 회만 호출한다."""
    server = FakeGeminiServer()
    server.respond(_http(503, _error_body(503, "UNAVAILABLE", "overloaded")))
    sdk = _make_sdk_client(server, client_retry_attempts=5)
    clock = StepClock()

    client = gemini_client.GeminiClient(
        sdk_client=sdk,
        config=gemini_client.GeminiClientConfig(max_attempts=4, run_budget_sec=900.0),
        clock=clock,
        sleep=clock.sleep,
        rand=lambda _a, _b: 0.0,
    )

    with pytest.raises(gemini_client.GeminiCallError, match="503 overloaded") as exc_info:
        client.generate_text("hello")

    assert exc_info.value.transient is True
    assert len(server.requests) == 4  # 4 * 5 = 20 회가 아닌 정확히 4회
    assert clock.sleeps == [2.0, 4.0, 8.0]
    stats = client.stats()
    assert stats.attempts == 4
    assert stats.retries == 3
    assert stats.rate_limit_retries == 0
    assert stats.calls_failed == 1
    assert stats.consecutive_transient == 1
    assert stats.circuit_open is False


def test_sdk_429_short_retry_info_waits_and_succeeds(clean_genai_env):
    """단기 429(retryDelay=28s)는 RetryInfo + 지터만큼 대기한 뒤 재시도해 성공한다."""
    server = FakeGeminiServer()
    server.respond(
        _http(
            429,
            _error_body(
                429,
                "RESOURCE_EXHAUSTED",
                "RPM limit reached",
                [
                    {
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [{"quotaId": "GenerateRequestsPerMinutePerProjectPerModel"}],
                    },
                    {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "28s"},
                ],
            ),
        ),
        _http(200, _ok_body("\n  * 요약 성공  \n")),
    )
    sdk = _make_sdk_client(server)
    clock = StepClock()

    client = gemini_client.GeminiClient(
        sdk_client=sdk,
        clock=clock,
        sleep=clock.sleep,
        rand=lambda _a, _b: 0.5,
    )

    assert client.generate_text("prompt") == "* 요약 성공"
    assert len(server.requests) == 2
    assert clock.sleeps == [28.5]
    stats = client.stats()
    assert stats.attempts == 2
    assert stats.retries == 1
    assert stats.rate_limit_retries == 1
    assert stats.calls_succeeded == 1
    assert stats.consecutive_transient == 0
    assert stats.total_wait_sec == 28.5


def test_sdk_429_retry_after_header_and_cooldown_across_calls(clean_genai_env):
    """429 재시도 소진 시 남은 Retry-After 쿨다운을 인스턴스에 기억해 다음 기사 호출 전 대기하고, 성공 후 쿨다운을 초기화한다."""
    server = FakeGeminiServer()
    server.respond(
        _http(429, _error_body(429, "RESOURCE_EXHAUSTED", "burst"), headers={"Retry-After": "15"}),
        _http(429, _error_body(429, "RESOURCE_EXHAUSTED", "burst"), headers={"Retry-After": "12"}),
        _http(200, _ok_body("* 두 번째 기사 성공")),
        _http(200, _ok_body("* 세 번째 기사 즉시 성공")),
    )
    sdk = _make_sdk_client(server)
    clock = StepClock()

    client = gemini_client.GeminiClient(
        sdk_client=sdk,
        config=gemini_client.GeminiClientConfig(max_attempts=2, consecutive_transient_limit=5),
        clock=clock,
        sleep=clock.sleep,
        rand=lambda _a, _b: 0.0,
    )

    with pytest.raises(gemini_client.GeminiCallError, match="429 burst"):
        client.generate_text("article 1")
    # 1차 실패 후 15초 대기, 2차 실패 시 소진하며 12초 쿨다운 기록
    assert clock.sleeps == [15.0]

    # 다음 기사 호출 시 남은 12초 쿨다운을 기다린 뒤 성공한다
    assert client.generate_text("article 2") == "* 두 번째 기사 성공"
    assert clock.sleeps == [15.0, 12.0]
    assert client.stats().consecutive_transient == 0

    # 성공 후에는 쿨다운이 해제되어 추가 대기 없이 즉시 호출한다
    assert client.generate_text("article 3") == "* 세 번째 기사 즉시 성공"
    assert clock.sleeps == [15.0, 12.0]


def test_sdk_dynamic_timeout_clamps_to_remaining_run_budget_and_never_zero(clean_genai_env):
    """남은 실행 예산이 request_timeout_sec 보다 작으면 SDK timeout 과 x-server-timeout 을 남은 시간으로 축소한다."""
    server = FakeGeminiServer()
    server.respond(_http(200, _ok_body("* ok")))
    sdk = _make_sdk_client(server)
    clock = StepClock()

    client = gemini_client.GeminiClient(
        sdk_client=sdk,
        config=gemini_client.GeminiClientConfig(
            request_timeout_sec=120.0,
            call_timeout_sec=180.0,
            run_budget_sec=100.0,
        ),
        clock=clock,
        sleep=clock.sleep,
    )

    clock.advance(65.0)  # 남은 실행 예산 35초
    assert client.generate_text("p") == "* ok"

    req = server.requests[0]
    assert req.extensions["timeout"]["read"] == 35.0
    assert req.headers["x-server-timeout"] == "35"
    body = json.loads(req.content)
    assert body["cacheControl"] == {"mode": "OFF"}


def test_sdk_run_deadline_prevents_sleep_when_insufficient_time_remains(clean_genai_env):
    """필요 대기 + 최소 호출 여유(5초)가 남은 실행 예산을 넘으면 잠들지 않고 즉시 run_deadline_exceeded 로 중단한다."""
    server = FakeGeminiServer()
    server.respond(
        _http(
            429,
            _error_body(
                429,
                "RESOURCE_EXHAUSTED",
                "rpm",
                [{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "30s"}],
            ),
        )
    )
    sdk = _make_sdk_client(server)
    clock = StepClock()

    client = gemini_client.GeminiClient(
        sdk_client=sdk,
        config=gemini_client.GeminiClientConfig(run_budget_sec=34.0, min_remaining_sec_for_call=5.0),
        clock=clock,
        sleep=clock.sleep,
        rand=lambda _a, _b: 0.0,
    )

    with pytest.raises(gemini_client.GeminiCircuitOpenError) as exc_info:
        client.generate_text("p")

    assert exc_info.value.reason_code == gemini_client.REASON_RUN_DEADLINE_EXCEEDED
    assert exc_info.value.description == "429 rpm"
    assert clock.sleeps == []  # 30 + 5 > 34 이므로 잠들지 않음
    assert len(server.requests) == 1
    assert client.is_circuit_open is True


def test_sdk_config_override_merges_structured_output_while_keeping_safety_options(clean_genai_env):
    """config_override 로 추가 옵션(response_mime_type 등)을 넘겨도 attempts=1·timeout·cacheControl 안전 설정이 유지된다."""
    server = FakeGeminiServer()
    server.respond(_http(200, _ok_body('["a", "b", "c"]')))
    sdk = _make_sdk_client(server)
    clock = StepClock()

    client = gemini_client.GeminiClient(sdk_client=sdk, clock=clock, sleep=clock.sleep)
    override = types.GenerateContentConfig(response_mime_type="application/json", temperature=0.2)

    assert client.generate_text("p", config_override=override) == '["a", "b", "c"]'
    body = json.loads(server.requests[0].content)
    assert body["generationConfig"]["responseMimeType"] == "application/json"
    assert body["generationConfig"]["temperature"] == 0.2
    assert body["cacheControl"] == {"mode": "OFF"}


# ============================================================
# 5. Circuit Breaker · 연속 실패 임계 · 인스턴스 격리 · 시크릿 비노출
# ============================================================

def test_circuit_breaker_opens_on_fatal_error_and_blocks_subsequent_calls_with_zero_requests():
    """403 등 치명 오류 발생 시 즉시 Circuit Breaker 가 열리고 후속 호출은 SDK 에 닿지 않는다."""
    fake_sdk = MagicMock()
    fake_sdk.models.generate_content.side_effect = errors.ClientError(
        403, _error_body(403, "PERMISSION_DENIED", "billing disabled")
    )
    clock = StepClock()
    client = gemini_client.GeminiClient(sdk_client=fake_sdk, clock=clock, sleep=clock.sleep)

    with pytest.raises(gemini_client.GeminiCircuitOpenError) as first_exc:
        client.generate_text("article 1")
    assert first_exc.value.reason_code == gemini_client.REASON_PERMISSION_OR_BILLING
    assert first_exc.value.description == "403 billing disabled"
    assert fake_sdk.models.generate_content.call_count == 1

    # 두 번째 호출은 SDK 를 전혀 호출하지 않고 즉시 같은 사유로 실패한다
    with pytest.raises(gemini_client.GeminiCircuitOpenError) as second_exc:
        client.generate_text("article 2")
    assert second_exc.value.reason_code == gemini_client.REASON_PERMISSION_OR_BILLING
    assert fake_sdk.models.generate_content.call_count == 1


def test_consecutive_transient_limit_opens_circuit_and_success_resets_counter():
    """연속 일시 실패가 임계치(3건)에 도달하면 Circuit Open 이고, 중간에 1건 성공하면 카운터가 0 으로 리셋된다."""
    fake_sdk = MagicMock()
    err_503 = errors.ServerError(503, _error_body(503, "UNAVAILABLE", "overloaded"))
    fake_sdk.models.generate_content.side_effect = [
        err_503,            # 기사 1 실패 (연속 1)
        err_503,            # 기사 2 실패 (연속 2)
        _ok_response("* ok"),  # 기사 3 성공 -> 연속 0 리셋!
        err_503,            # 기사 4 실패 (연속 1)
        err_503,            # 기사 5 실패 (연속 2)
        err_503,            # 기사 6 실패 (연속 3 -> Circuit Open!)
    ]
    clock = StepClock()
    client = gemini_client.GeminiClient(
        sdk_client=fake_sdk,
        config=gemini_client.GeminiClientConfig(max_attempts=1, consecutive_transient_limit=3),
        clock=clock,
        sleep=clock.sleep,
    )

    with pytest.raises(gemini_client.GeminiCallError):
        client.generate_text("a1")
    with pytest.raises(gemini_client.GeminiCallError):
        client.generate_text("a2")
    assert client.stats().consecutive_transient == 2

    assert client.generate_text("a3") == "* ok"
    assert client.stats().consecutive_transient == 0

    with pytest.raises(gemini_client.GeminiCallError):
        client.generate_text("a4")
    with pytest.raises(gemini_client.GeminiCallError):
        client.generate_text("a5")
    with pytest.raises(gemini_client.GeminiCircuitOpenError) as exc_info:
        client.generate_text("a6")

    assert exc_info.value.reason_code == gemini_client.REASON_CONSECUTIVE_FAILURES
    assert exc_info.value.description == "503 overloaded"
    assert "연속 3건" in exc_info.value.reason
    assert client.is_circuit_open is True


def test_non_retryable_errors_do_not_trip_consecutive_transient_circuit():
    """일반 400·SAFETY 빈 응답 같은 비치명 단건 오류는 연속으로 나도 Circuit Breaker 를 열지 않는다."""
    fake_sdk = MagicMock()
    safety_resp = types.GenerateContentResponse(
        prompt_feedback=types.GenerateContentResponsePromptFeedback(block_reason=types.BlockedReason.SAFETY)
    )
    fake_sdk.models.generate_content.return_value = safety_resp
    client = gemini_client.GeminiClient(
        sdk_client=fake_sdk,
        config=gemini_client.GeminiClientConfig(consecutive_transient_limit=2),
    )

    for i in range(4):
        with pytest.raises(gemini_client.GeminiCallError) as exc_info:
            client.generate_text(f"blocked {i}")
        assert exc_info.value.transient is False

    assert client.is_circuit_open is False
    assert client.stats().consecutive_transient == 0
    assert client.stats().calls_failed == 4


def test_two_instances_have_completely_isolated_state():
    """두 GeminiClient 인스턴스는 Circuit Breaker·쿨다운·통계를 공유하지 않는다(전역 가변 상태 없음)."""
    bad_sdk = MagicMock()
    bad_sdk.models.generate_content.side_effect = errors.ClientError(401, _error_body(401, "UNAUTHENTICATED", "bad"))
    good_sdk = MagicMock()
    good_sdk.models.generate_content.return_value = _ok_response("* isolated ok")

    c1 = gemini_client.GeminiClient(sdk_client=bad_sdk)
    c2 = gemini_client.GeminiClient(sdk_client=good_sdk)

    with pytest.raises(gemini_client.GeminiCircuitOpenError):
        c1.generate_text("p1")

    assert c1.is_circuit_open is True
    assert c2.is_circuit_open is False
    assert c2.generate_text("p2") == "* isolated ok"


def test_lazy_sdk_factory_not_called_until_generate_text_and_propagates_config_error():
    """생성 시점에는 sdk_client_factory 를 부르지 않으며, GeminiConfigError 는 삼키지 않고 전파한다."""
    called = []

    def failing_factory():
        called.append(True)
        raise GeminiConfigError("missing key")

    client = gemini_client.GeminiClient(sdk_client_factory=failing_factory)
    assert called == []

    with pytest.raises(GeminiConfigError, match="missing key"):
        client.generate_text("p")
    assert len(called) == 1
    assert client.is_circuit_open is False


def test_api_key_never_leaks_in_instance_attributes_logs_or_exceptions(clean_genai_env, caplog):
    """API 키는 인스턴스 속성, 오류 로그, 예외 메시지 어디에도 노출되지 않는다."""
    server = FakeGeminiServer()
    server.respond(_http(400, _error_body(400, "INVALID_ARGUMENT", "API key not valid. Please pass a valid API key.")))
    sdk = _make_sdk_client(server)
    caplog.set_level(logging.DEBUG, logger=gemini_client.logger.name)

    client = gemini_client.GeminiClient(sdk_client=sdk)

    with pytest.raises(gemini_client.GeminiCircuitOpenError) as exc_info:
        client.generate_text("p")

    assert DUMMY_API_KEY not in str(exc_info.value)
    assert DUMMY_API_KEY not in caplog.text
    assert DUMMY_API_KEY not in repr(client.__dict__)


def test_describe_error_escapes_lone_surrogate():
    """짝 없는 서로게이트가 예외 메시지에 섞여도 UTF-8 로 안전하게 치환된다."""
    text = gemini_client.describe_error(RuntimeError("깨진 문자 \ud83d 끝"))
    text.encode("utf-8")
    assert "\\ud83d" in text
