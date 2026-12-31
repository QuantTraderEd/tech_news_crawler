"""
Gemini API 호출의 재시도·시간 한도·중단 보호(Circuit Breaker)를 통합 관리하는 클라이언트 모듈.

모듈 전역 가변 상태를 두지 않고, 실행당 GeminiClient 인스턴스 1개에 쿨다운 시각·연속 실패 횟수·
Circuit Breaker 상태·실행 마감 시각을 캡슐화합니다.

주요 동작:
  - SDK 이중 재시도 차단: 매 요청에 HttpRetryOptions(attempts=1) 을 명시해 google-genai 내부
    tenacity 재시도를 끄고, GeminiClient 단일 루프에서 재시도·대기·시간 한도를 일원화해 통제합니다.
  - 429 RetryInfo 파싱: google.rpc.RetryInfo.retryDelay -> HTTP Retry-After(초·HTTP 날짜) ->
    오류 메시지 텍스트 순으로 대기 시간을 추출해 단기 429 는 대기 후 재시도하고,
    일일 한도(PerDay/Daily/limit: 0) 또는 장기 429(> max_retry_delay_sec)는 즉시 중단합니다.
  - 시간 한도 및 동적 타임아웃: 단일 요청 타임아웃(request_timeout_sec), 기사 1건 상한(call_timeout_sec),
    실행 전체 예산(run_budget_sec)을 연동해 시도마다 SDK HttpOptions.timeout 을 남은 예산으로
    축소하며(0ms 무한 대기 변환 차단), 대기 후 응답 시간이 부족하면 잠들지 않고 즉시 중단합니다.
  - Circuit Breaker: 401/403/404/400(API_KEY_INVALID)/일일·장기 429/연속 일시 장애 임계 초과/
    실행 시간 예산 소진 시 즉시 개방해 추가 API 호출을 0회로 차단합니다.
"""
import os
import re
import sys
import math
import time
import random
import logging
import datetime as dt
import email.utils
from dataclasses import dataclass

import httpx2
from google import genai
from google.auth import exceptions as auth_exceptions
from google.genai import types, errors

from src.services import gemini_config

try:
    import httpx as _httpx
except ImportError:  # pragma: no cover - 선택 패키지 미설치 환경
    _httpx = None

# 로깅 설정 (tech_news_summary_mcp 표준 포맷 유지)
logger = logging.getLogger(__file__)
formatter = logging.Formatter(
    "%(asctime)s [%(levelname)s] %(filename)s %(lineno)d: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger.setLevel(logging.INFO)
stream_log = logging.StreamHandler(sys.stdout)
stream_log.setFormatter(formatter)
logger.addHandler(stream_log)

# 기본 모델 및 시간 한도·재시도 상수
DEFAULT_MODEL = "gemini-3.5-flash-lite"
DEFAULT_REQUEST_TIMEOUT_SEC = 120.0       # 단일 HTTP 시도 타임아웃(초)
DEFAULT_CALL_TIMEOUT_SEC = 180.0          # 재시도·대기 포함 기사 1건당 시간 한도(초)
DEFAULT_RUN_BUDGET_SEC = 900.0            # 요약 단계 전체 실행 시간 예산(초, 15분; None/0 이면 무제한)
DEFAULT_MAX_ATTEMPTS = 4                  # 최초 시도 포함 최대 시도 횟수
DEFAULT_INITIAL_BACKOFF_SEC = 2.0         # 지수 백오프 초기 대기(초)
DEFAULT_BACKOFF_MULTIPLIER = 2.0          # 지수 백오프 배수
DEFAULT_MAX_BACKOFF_SEC = 30.0            # 지수 백오프 상한(초)
DEFAULT_JITTER_MAX_SEC = 1.0              # 무작위 지터 상한(초)
DEFAULT_MAX_RETRY_DELAY_SEC = 65.0        # 429 RetryInfo / Retry-After 허용 최대 대기(초)
DEFAULT_CONSECUTIVE_TRANSIENT_LIMIT = 5   # 연속 일시 실패 허용 한도(기사 건수)
MIN_REMAINING_SEC_FOR_CALL = 5.0          # 남은 시간이 이보다 적으면 새 API 시도를 시작하지 않음

# 오류 설명 최대 길이 (news_summarizer.API_ERROR_DESCRIPTION_MAX_LENGTH 와 동일 계약)
API_ERROR_DESCRIPTION_MAX_LENGTH = 500

# 일시 서버/게이트웨이 재시도 대상 HTTP 상태 코드 (결정 2 안 A)
DEFAULT_RETRYABLE_STATUS_CODES: tuple[int, ...] = (408, 429, 500, 502, 503, 504, 529)

# 선택적 운영 튜닝 환경 변수
ENV_RUN_BUDGET_SEC = "GEMINI_RUN_BUDGET_SEC"
ENV_CALL_TIMEOUT_SEC = "GEMINI_CALL_TIMEOUT_SEC"
ENV_REQUEST_TIMEOUT_SEC = "GEMINI_REQUEST_TIMEOUT_SEC"
ENV_MAX_RETRY_DELAY_SEC = "GEMINI_MAX_RETRY_DELAY_SEC"
ENV_CONSECUTIVE_FAILURE_LIMIT = "GEMINI_CONSECUTIVE_FAILURE_LIMIT"

# 중단 사유 코드 상수
REASON_AUTH_ERROR = "auth_error"
REASON_PERMISSION_OR_BILLING = "permission_or_billing"
REASON_MODEL_NOT_FOUND = "model_not_found"
REASON_INVALID_API_KEY = "invalid_api_key"
REASON_DAILY_QUOTA_EXHAUSTED = "daily_quota_exhausted"
REASON_LONG_RETRY_DELAY = "long_retry_delay"
REASON_CONSECUTIVE_FAILURES = "consecutive_failures"
REASON_RUN_DEADLINE_EXCEEDED = "run_deadline_exceeded"

# 전송 계층 일시 예외 (결정 2 안 A: TimeoutException·ConnectError + ReadError·RemoteProtocolError + auth TransportError)
_TRANSIENT_TRANSPORT_LIST: list[type[BaseException]] = [
    httpx2.TimeoutException,
    httpx2.ConnectError,
    httpx2.ReadError,
    httpx2.RemoteProtocolError,
    auth_exceptions.TransportError,
]
if _httpx is not None:  # pragma: no cover
    _TRANSIENT_TRANSPORT_LIST.extend(
        [
            _httpx.TimeoutException,
            _httpx.ConnectError,
            _httpx.ReadError,
            _httpx.RemoteProtocolError,
        ]
    )
TRANSIENT_TRANSPORT_EXCEPTIONS: tuple[type[BaseException], ...] = tuple(_TRANSIENT_TRANSPORT_LIST)

# Duration / Retry 메시지 정규식
_DURATION_MS_RE = re.compile(r"^(\d+(?:\.\d+)?)ms$", re.IGNORECASE)
_DURATION_HMS_RE = re.compile(
    r"^(?:(\d+(?:\.\d+)?)h)?(?:(\d+(?:\.\d+)?)m)?(?:(\d+(?:\.\d+)?)s)?$",
    re.IGNORECASE,
)
_RETRY_IN_MSG_RE = re.compile(r"retry\s+in\s+(\d+(?:\.\d+)?)\s*(ms|s)\b", re.IGNORECASE)
_ZERO_LIMIT_MSG_RE = re.compile(r"\blimit\s*[:=]\s*0\b", re.IGNORECASE)
_DAILY_QUOTA_TOKENS = ("perday", "daily", "requestsperday", "tokensperday", "per day")
_MINUTE_QUOTA_TOKENS = ("perminute", "requestsperminute", "tokensperminute", "per minute")


# ============================================================
# 예외 · 설정 · 통계 자료구조
# ============================================================

class GeminiCircuitOpenError(RuntimeError):
    """
    치명 오류·일일/장기 429·연속 일시 장애·실행 시간 예산 소진으로
    GeminiClient 의 Circuit Breaker 가 열렸을 때 발생하는 예외.
    """

    def __init__(
        self,
        reason_code: str,
        reason: str,
        *,
        description: str | None = None,
        status_code: int | None = None,
        retry_delay_sec: float | None = None,
    ):
        self.reason_code = reason_code
        self.reason = _safe_text(reason)
        self.description = _safe_text(description if description is not None else reason)
        self.status_code = status_code
        self.retry_delay_sec = retry_delay_sec
        super().__init__(f"[{reason_code}] {self.reason}")


class GeminiCallError(RuntimeError):
    """비치명 단건 실패(재시도 소진, 일반 400, 빈 응답 등)를 표현하는 예외."""

    def __init__(
        self,
        description: str,
        *,
        transient: bool = False,
        status_code: int | None = None,
    ):
        self.description = _safe_text(description)
        self.transient = transient
        self.status_code = status_code
        super().__init__(self.description)


@dataclass(frozen=True)
class GeminiClientConfig:
    """GeminiClient 의 모델·재시도·시간 한도·중단 보호 불변 설정."""

    model: str = DEFAULT_MODEL
    request_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC
    call_timeout_sec: float = DEFAULT_CALL_TIMEOUT_SEC
    run_budget_sec: float | None = DEFAULT_RUN_BUDGET_SEC
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    initial_backoff_sec: float = DEFAULT_INITIAL_BACKOFF_SEC
    backoff_multiplier: float = DEFAULT_BACKOFF_MULTIPLIER
    max_backoff_sec: float = DEFAULT_MAX_BACKOFF_SEC
    jitter_max_sec: float = DEFAULT_JITTER_MAX_SEC
    max_retry_delay_sec: float = DEFAULT_MAX_RETRY_DELAY_SEC
    consecutive_transient_limit: int = DEFAULT_CONSECUTIVE_TRANSIENT_LIMIT
    min_remaining_sec_for_call: float = MIN_REMAINING_SEC_FOR_CALL
    automatic_continuation: bool = False
    disable_cache_control: bool = True
    retryable_status_codes: tuple[int, ...] = DEFAULT_RETRYABLE_STATUS_CODES


@dataclass(frozen=True)
class GeminiClientStats:
    """GeminiClient 인스턴스 1회의 누적 호출·재시도·대기·중단 통계."""

    attempts: int
    calls_succeeded: int
    calls_failed: int
    retries: int
    rate_limit_retries: int
    total_wait_sec: float
    consecutive_transient: int
    circuit_open: bool
    abort_reason_code: str
    abort_reason: str


@dataclass(frozen=True)
class ErrorClassification:
    """단일 예외의 분류 결과."""

    kind: str  # "config" | "fatal" | "retryable" | "non_retryable"
    reason_code: str
    description: str
    status_code: int | None = None
    retry_delay_sec: float | None = None
    is_rate_limit: bool = False


# ============================================================
# 환경 변수 설정 로더
# ============================================================

def _parse_env_float(
    env: dict[str, str],
    name: str,
    default: float | None,
    *,
    allow_zero_as_none: bool = False,
    log: logging.Logger,
) -> float | None:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    text = str(raw).strip()
    try:
        value = float(text)
    except ValueError:
        log.warning(f"[Gemini 설정] 환경 변수 {name}='{text}' 를 숫자로 읽을 수 없어 기본값({default})을 사용합니다.")
        return default
    if not math.isfinite(value):
        log.warning(f"[Gemini 설정] 환경 변수 {name}='{text}' 가 유한한 숫자가 아니어서 기본값({default})을 사용합니다.")
        return default
    if allow_zero_as_none and value == 0.0:
        return None
    if value <= 0.0:
        log.warning(f"[Gemini 설정] 환경 변수 {name}='{text}' 는 양수여야 해 기본값({default})을 사용합니다.")
        return default
    return value


def _parse_env_int(
    env: dict[str, str],
    name: str,
    default: int,
    *,
    log: logging.Logger,
) -> int:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    text = str(raw).strip()
    try:
        value = int(text)
    except ValueError:
        log.warning(f"[Gemini 설정] 환경 변수 {name}='{text}' 를 정수로 읽을 수 없어 기본값({default})을 사용합니다.")
        return default
    if value <= 0:
        log.warning(f"[Gemini 설정] 환경 변수 {name}='{text}' 는 양의 정수여야 해 기본값({default})을 사용합니다.")
        return default
    return value


def load_config_from_env(
    env=None,
    *,
    base: GeminiClientConfig | None = None,
    log: logging.Logger | None = None,
) -> GeminiClientConfig:
    """선택적 환경 변수(GEMINI_RUN_BUDGET_SEC 등)를 읽어 GeminiClientConfig 를 생성합니다."""
    active_env = os.environ if env is None else env
    active_log = log if log is not None else logger
    defaults = base if base is not None else GeminiClientConfig()

    run_budget_sec = _parse_env_float(
        active_env,
        ENV_RUN_BUDGET_SEC,
        defaults.run_budget_sec,
        allow_zero_as_none=True,
        log=active_log,
    )
    call_timeout_sec = _parse_env_float(
        active_env,
        ENV_CALL_TIMEOUT_SEC,
        defaults.call_timeout_sec,
        log=active_log,
    )
    request_timeout_sec = _parse_env_float(
        active_env,
        ENV_REQUEST_TIMEOUT_SEC,
        defaults.request_timeout_sec,
        log=active_log,
    )
    max_retry_delay_sec = _parse_env_float(
        active_env,
        ENV_MAX_RETRY_DELAY_SEC,
        defaults.max_retry_delay_sec,
        log=active_log,
    )
    consecutive_limit = _parse_env_int(
        active_env,
        ENV_CONSECUTIVE_FAILURE_LIMIT,
        defaults.consecutive_transient_limit,
        log=active_log,
    )

    return GeminiClientConfig(
        model=defaults.model,
        request_timeout_sec=request_timeout_sec if request_timeout_sec is not None else defaults.request_timeout_sec,
        call_timeout_sec=call_timeout_sec if call_timeout_sec is not None else defaults.call_timeout_sec,
        run_budget_sec=run_budget_sec,
        max_attempts=defaults.max_attempts,
        initial_backoff_sec=defaults.initial_backoff_sec,
        backoff_multiplier=defaults.backoff_multiplier,
        max_backoff_sec=defaults.max_backoff_sec,
        jitter_max_sec=defaults.jitter_max_sec,
        max_retry_delay_sec=max_retry_delay_sec if max_retry_delay_sec is not None else defaults.max_retry_delay_sec,
        consecutive_transient_limit=consecutive_limit,
        min_remaining_sec_for_call=defaults.min_remaining_sec_for_call,
        automatic_continuation=defaults.automatic_continuation,
        disable_cache_control=defaults.disable_cache_control,
        retryable_status_codes=defaults.retryable_status_codes,
    )


# ============================================================
# 오류 문자열 포맷 · 429 RetryInfo 파서 · 오류 분류기
# ============================================================

def _safe_text(text: str) -> str:
    """UTF-8 로 인코딩할 수 없는 짝 없는 서로게이트를 역슬래시 표기로 치환합니다."""
    return str(text).encode("utf-8", "backslashreplace").decode("utf-8")


def describe_empty_response(response) -> str:
    """텍스트가 없는 응답의 원인(프롬프트 차단 사유, 첫 번째 후보의 종료 사유)을 로그용 문자열로 만듭니다."""
    prompt_feedback = getattr(response, "prompt_feedback", None)
    candidates = getattr(response, "candidates", None) or []
    block_reason = getattr(prompt_feedback, "block_reason", None)
    finish_reason = getattr(candidates[0], "finish_reason", None) if candidates else None
    return f"block_reason={block_reason}, finish_reason={finish_reason}"


def describe_error(exc, *, max_length: int = API_ERROR_DESCRIPTION_MAX_LENGTH) -> str:
    """
    요약 실패 문구와 오류 로그에 쓸 오류 설명을 만듭니다.

    str(errors.APIError) 에는 응답 본문 전체가 들어가므로, Gemini API 오류는 "<코드> <설명>" 한 줄
    (예: "503 The model is overloaded.")로 정규화하고 max_length 를 넘으면 잘라 "..." 를 붙입니다.
    그 밖의 오류는 str(exc) 를 그대로 씁니다(UTF-8 짝 없는 서로게이트만 안전 치환).
    """
    if not isinstance(exc, errors.APIError):
        return _safe_text(str(exc))

    description = ""
    for text in (exc.message, exc.status):
        description = " ".join(str(text or "").split())
        if description:
            break

    if len(description) > max_length:
        description = description[:max_length].rstrip() + "..."

    formatted = f"{exc.code} {description}" if description else f"{exc.code}"
    return _safe_text(formatted)


def _iter_error_details(exc) -> list[dict]:
    """errors.APIError.details 에서 google.rpc.* 상세 항목 목록을 안전하게 추출합니다."""
    details_root = getattr(exc, "details", None)
    if not isinstance(details_root, dict):
        return []
    candidates = None
    inner_error = details_root.get("error")
    if isinstance(inner_error, dict) and isinstance(inner_error.get("details"), list):
        candidates = inner_error["details"]
    elif isinstance(details_root.get("details"), list):
        candidates = details_root["details"]
    if not candidates:
        return []
    return [item for item in candidates if isinstance(item, dict)]


def _parse_duration_value(value) -> float | None:
    """Protobuf Duration(문자열 '28s'/'1m30s'/'500ms', dict {'seconds', 'nanos'}, 숫자)을 초(float)로 변환합니다."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        val = float(value)
        return val if math.isfinite(val) and val > 0.0 else None
    if isinstance(value, dict):
        sec_raw = value.get("seconds", 0)
        nano_raw = value.get("nanos", 0)
        if isinstance(sec_raw, bool) or isinstance(nano_raw, bool):
            return None
        try:
            total = float(sec_raw) + float(nano_raw) / 1_000_000_000.0
        except (TypeError, ValueError):
            return None
        return total if math.isfinite(total) and total > 0.0 else None
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None

    ms_match = _DURATION_MS_RE.match(text)
    if ms_match:
        val = float(ms_match.group(1)) / 1000.0
        return val if math.isfinite(val) and val > 0.0 else None

    hms_match = _DURATION_HMS_RE.match(text)
    if hms_match and any(group is not None for group in hms_match.groups()):
        hours = float(hms_match.group(1) or 0.0)
        minutes = float(hms_match.group(2) or 0.0)
        seconds = float(hms_match.group(3) or 0.0)
        total = hours * 3600.0 + minutes * 60.0 + seconds
        return total if math.isfinite(total) and total > 0.0 else None

    try:
        val = float(text)
    except ValueError:
        return None
    return val if math.isfinite(val) and val > 0.0 else None


def _get_header_ci(headers, name: str) -> str | None:
    """HTTP 헤더 맵에서 대소문자를 무시하고 값을 조회합니다."""
    if headers is None:
        return None
    target = name.lower()
    if hasattr(headers, "items"):
        try:
            for key, value in headers.items():
                if str(key).lower() == target and value is not None:
                    return str(value)
        except Exception:
            pass
    if hasattr(headers, "get"):
        for candidate in (name, target, name.title()):
            value = headers.get(candidate)
            if value is not None:
                return str(value)
    return None


def parse_retry_delay_seconds(exc, *, now_utc: dt.datetime | None = None) -> float | None:
    """
    Gemini API 오류에서 서버가 안내한 재시도 대기 시간(초)을 추출합니다.

    우선순위:
      1. exc.details 내 google.rpc.RetryInfo 의 retryDelay
      2. exc.response.headers 의 Retry-After (초 숫자 또는 RFC 7231 HTTP 날짜)
      3. exc.message 의 "retry in <N>s / <N>ms" 패턴
      4. 모두 없거나 파싱 불가(0 이하·NaN 등)이면 None
    """
    # 1순위: google.rpc.RetryInfo
    for item in _iter_error_details(exc):
        type_url = str(item.get("@type", "")).lower()
        if "retryinfo" in type_url:
            for field in ("retryDelay", "retry_delay"):
                parsed = _parse_duration_value(item.get(field))
                if parsed is not None:
                    return parsed

    # 2순위: Retry-After HTTP 헤더
    response = getattr(exc, "response", None)
    retry_after = _get_header_ci(getattr(response, "headers", None), "Retry-After")
    if retry_after is not None:
        retry_after_text = retry_after.strip()
        numeric = _parse_duration_value(retry_after_text)
        if numeric is not None:
            return numeric
        try:
            target_dt = email.utils.parsedate_to_datetime(retry_after_text)
        except (TypeError, ValueError, IndexError):
            target_dt = None
        if target_dt is not None:
            if target_dt.tzinfo is None:
                target_dt = target_dt.replace(tzinfo=dt.timezone.utc)
            ref_now = now_utc if now_utc is not None else dt.datetime.now(dt.timezone.utc)
            if ref_now.tzinfo is None:
                ref_now = ref_now.replace(tzinfo=dt.timezone.utc)
            delta = (target_dt - ref_now).total_seconds()
            if math.isfinite(delta) and delta > 0.0:
                return delta

    # 3순위: 오류 메시지 텍스트 폴백
    message = str(getattr(exc, "message", "") or "")
    msg_match = _RETRY_IN_MSG_RE.search(message)
    if msg_match:
        amount = float(msg_match.group(1))
        unit = msg_match.group(2).lower()
        val = amount / 1000.0 if unit == "ms" else amount
        if math.isfinite(val) and val > 0.0:
            return val

    return None


def _extract_error_metadata(exc) -> tuple[list[str], list[dict]]:
    """ErrorInfo.reason 목록과 QuotaFailure.violations 목록을 추출합니다."""
    reasons: list[str] = []
    violations: list[dict] = []
    for item in _iter_error_details(exc):
        type_url = str(item.get("@type", "")).lower()
        if "errorinfo" in type_url:
            reason = item.get("reason")
            if isinstance(reason, str) and reason.strip():
                reasons.append(reason.strip())
        elif "quotafailure" in type_url:
            raw_violations = item.get("violations")
            if isinstance(raw_violations, list):
                violations.extend(v for v in raw_violations if isinstance(v, dict))
    return reasons, violations


def _is_daily_or_zero_quota(exc, quota_violations: list[dict]) -> bool:
    """429 응답이 일일 할당량(RPD) 소진 또는 limit=0 영구 차단인지 판별합니다."""
    message = str(getattr(exc, "message", "") or "")
    if _ZERO_LIMIT_MSG_RE.search(message):
        return True

    if quota_violations:
        has_daily = False
        has_minute = False
        for violation in quota_violations:
            quota_value = violation.get("quotaValue")
            if quota_value is not None and str(quota_value).strip() == "0":
                return True
            ident = " ".join(
                str(violation.get(k, "") or "")
                for k in ("quotaId", "quotaMetric", "description")
            ).lower()
            if any(token in ident for token in _DAILY_QUOTA_TOKENS):
                has_daily = True
            if any(token in ident for token in _MINUTE_QUOTA_TOKENS):
                has_minute = True
        if has_daily and not has_minute:
            return True
        return False

    lower_msg = message.lower()
    has_daily_msg = any(token in lower_msg for token in _DAILY_QUOTA_TOKENS)
    has_minute_msg = any(token in lower_msg for token in _MINUTE_QUOTA_TOKENS)
    return has_daily_msg and not has_minute_msg


def classify_error(
    exc,
    *,
    config: GeminiClientConfig | None = None,
    now_utc: dt.datetime | None = None,
) -> ErrorClassification:
    """
    Gemini API 호출 예외를 4분류(config / fatal / retryable / non_retryable)로 판정합니다.
    """
    active_config = config if config is not None else GeminiClientConfig()

    if isinstance(exc, gemini_config.GeminiConfigError):
        return ErrorClassification(
            kind="config",
            reason_code="config_error",
            description=_safe_text(str(exc)),
        )

    if isinstance(exc, errors.APIError):
        code = exc.code
        description = describe_error(exc)
        error_reasons, quota_violations = _extract_error_metadata(exc)
        lower_reasons = {r.lower() for r in error_reasons}
        lower_msg = str(getattr(exc, "message", "") or "").lower()

        if code == 401:
            return ErrorClassification(
                kind="fatal",
                reason_code=REASON_AUTH_ERROR,
                description=description,
                status_code=code,
            )
        if code == 403:
            return ErrorClassification(
                kind="fatal",
                reason_code=REASON_PERMISSION_OR_BILLING,
                description=description,
                status_code=code,
            )
        if code == 404:
            return ErrorClassification(
                kind="fatal",
                reason_code=REASON_MODEL_NOT_FOUND,
                description=description,
                status_code=code,
            )
        if code == 400:
            if (
                "api_key_invalid" in lower_reasons
                or "api key not valid" in lower_msg
                or "api_key_invalid" in lower_msg
            ):
                return ErrorClassification(
                    kind="fatal",
                    reason_code=REASON_INVALID_API_KEY,
                    description=description,
                    status_code=code,
                )
            return ErrorClassification(
                kind="non_retryable",
                reason_code="bad_request",
                description=description,
                status_code=code,
            )

        if code == 429:
            retry_delay = parse_retry_delay_seconds(exc, now_utc=now_utc)
            if _is_daily_or_zero_quota(exc, quota_violations):
                return ErrorClassification(
                    kind="fatal",
                    reason_code=REASON_DAILY_QUOTA_EXHAUSTED,
                    description=description,
                    status_code=code,
                    retry_delay_sec=retry_delay,
                    is_rate_limit=True,
                )
            if retry_delay is not None and retry_delay > active_config.max_retry_delay_sec:
                return ErrorClassification(
                    kind="fatal",
                    reason_code=REASON_LONG_RETRY_DELAY,
                    description=description,
                    status_code=code,
                    retry_delay_sec=retry_delay,
                    is_rate_limit=True,
                )
            return ErrorClassification(
                kind="retryable",
                reason_code="rate_limit",
                description=description,
                status_code=code,
                retry_delay_sec=retry_delay,
                is_rate_limit=True,
            )

        if code in active_config.retryable_status_codes:
            retry_delay = parse_retry_delay_seconds(exc, now_utc=now_utc)
            if retry_delay is not None and retry_delay > active_config.max_retry_delay_sec:
                retry_delay = None
            return ErrorClassification(
                kind="retryable",
                reason_code=f"http_{code}",
                description=description,
                status_code=code,
                retry_delay_sec=retry_delay,
            )

        return ErrorClassification(
            kind="non_retryable",
            reason_code=f"http_{code}",
            description=description,
            status_code=code,
        )

    if isinstance(exc, TRANSIENT_TRANSPORT_EXCEPTIONS):
        return ErrorClassification(
            kind="retryable",
            reason_code="transport_error",
            description=describe_error(exc),
        )

    return ErrorClassification(
        kind="non_retryable",
        reason_code="unexpected_error",
        description=describe_error(exc),
    )


# ============================================================
# 통합 GeminiClient
# ============================================================

class GeminiClient:
    """
    재시도·429 RetryInfo 대기·시간 한도·Circuit Breaker 를 통합 제공하는 Gemini 클라이언트.

    모든 런타임 상태(쿨다운 시각, 연속 일시 실패 횟수, Circuit Breaker, 실행 마감 시각)는
    인스턴스 내부에만 보관하며 모듈 전역 가변 상태를 사용하지 않습니다.
    """

    def __init__(
        self,
        *,
        api_key: str | None = None,
        config_path: str | None = None,
        sdk_client=None,
        sdk_client_factory=None,
        config: GeminiClientConfig | None = None,
        clock=None,
        sleep=None,
        rand=None,
        now_utc=None,
        log: logging.Logger | None = None,
    ):
        self._config = config if config is not None else GeminiClientConfig()
        self._config_path = config_path
        self._sdk_client = sdk_client
        self._sdk_client_factory = sdk_client_factory
        # 기본값은 호출 시점에 모듈 속성을 조회해 테스트의 monkeypatch(time.sleep 등)와 호환되게 한다.
        self._clock = clock if clock is not None else (lambda: time.monotonic())
        self._sleep = sleep if sleep is not None else (lambda seconds: time.sleep(seconds))
        self._rand = rand if rand is not None else (lambda a, b: random.uniform(a, b))
        self._now_utc = now_utc
        self._log = log if log is not None else logger

        # API 키는 인스턴스 문자열 속성으로 오래 보관하지 않도록 클로저로만 지연 소비한다.
        if sdk_client is None and sdk_client_factory is None and api_key is not None:
            provided_key = api_key

            def _from_provided_key():
                return genai.Client(api_key=provided_key)

            self._sdk_client_factory = _from_provided_key

        self._started_at = self._clock()
        self._run_deadline: float | None = (
            self._started_at + self._config.run_budget_sec
            if self._config.run_budget_sec is not None
            else None
        )
        self._cooldown_until: float = 0.0

        self._attempts: int = 0
        self._calls_succeeded: int = 0
        self._calls_failed: int = 0
        self._retries: int = 0
        self._rate_limit_retries: int = 0
        self._total_wait_sec: float = 0.0
        self._consecutive_transient: int = 0

        self._circuit_open: bool = False
        self._abort_reason_code: str = ""
        self._abort_reason: str = ""
        self._abort_description: str = ""
        self._abort_status_code: int | None = None
        self._abort_retry_delay_sec: float | None = None

    @property
    def config(self) -> GeminiClientConfig:
        return self._config

    @property
    def is_circuit_open(self) -> bool:
        return self._circuit_open

    @property
    def abort_reason_code(self) -> str:
        return self._abort_reason_code

    @property
    def abort_reason(self) -> str:
        return self._abort_reason

    def remaining_run_budget_sec(self) -> float | None:
        if self._run_deadline is None:
            return None
        return max(0.0, self._run_deadline - self._clock())

    def stats(self) -> GeminiClientStats:
        return GeminiClientStats(
            attempts=self._attempts,
            calls_succeeded=self._calls_succeeded,
            calls_failed=self._calls_failed,
            retries=self._retries,
            rate_limit_retries=self._rate_limit_retries,
            total_wait_sec=round(self._total_wait_sec, 3),
            consecutive_transient=self._consecutive_transient,
            circuit_open=self._circuit_open,
            abort_reason_code=self._abort_reason_code,
            abort_reason=self._abort_reason,
        )

    def _get_sdk_client(self):
        if self._sdk_client is not None:
            return self._sdk_client
        if self._sdk_client_factory is not None:
            self._sdk_client = self._sdk_client_factory()
            return self._sdk_client
        api_key = gemini_config.load_gemini_api_key(self._config_path, log=self._log)
        self._sdk_client = genai.Client(api_key=api_key)
        return self._sdk_client

    def _open_circuit(
        self,
        reason_code: str,
        reason: str,
        *,
        description: str | None = None,
        status_code: int | None = None,
        retry_delay_sec: float | None = None,
    ) -> GeminiCircuitOpenError:
        if not self._circuit_open:
            self._circuit_open = True
            self._abort_reason_code = reason_code
            self._abort_reason = _safe_text(reason)
            self._abort_description = _safe_text(description if description is not None else reason)
            self._abort_status_code = status_code
            self._abort_retry_delay_sec = retry_delay_sec
            self._log.error(
                f"[Gemini 중단] Circuit Breaker 개방 (사유={self._abort_reason_code}): {self._abort_reason}"
            )
        return GeminiCircuitOpenError(
            self._abort_reason_code,
            self._abort_reason,
            description=self._abort_description,
            status_code=self._abort_status_code,
            retry_delay_sec=self._abort_retry_delay_sec,
        )

    def _build_request_config(
        self,
        timeout_ms: int,
        *,
        config_override: types.GenerateContentConfig | None = None,
    ) -> types.GenerateContentConfig:
        # google-genai 의 get_timeout_in_seconds() 는 0 을 None(무한 대기)으로 변환하므로 1000ms 하한을 강제한다.
        safe_timeout_ms = max(1000, int(timeout_ms))
        http_options = types.HttpOptions(
            timeout=safe_timeout_ms,
            retry_options=types.HttpRetryOptions(attempts=1),
        )
        cache_control = (
            types.RequestCacheControl(mode=types.RequestCacheControlMode.OFF)
            if self._config.disable_cache_control
            else None
        )
        if config_override is not None:
            return config_override.model_copy(
                update={
                    "http_options": http_options,
                    "automatic_continuation": self._config.automatic_continuation,
                    "cache_control": cache_control,
                }
            )
        return types.GenerateContentConfig(
            http_options=http_options,
            automatic_continuation=self._config.automatic_continuation,
            cache_control=cache_control,
        )

    def _compute_wait_seconds(self, attempt: int, classification: ErrorClassification) -> float:
        jitter = (
            max(0.0, float(self._rand(0.0, self._config.jitter_max_sec)))
            if self._config.jitter_max_sec > 0.0
            else 0.0
        )
        if classification.retry_delay_sec is not None:
            return classification.retry_delay_sec + jitter

        base = min(
            self._config.initial_backoff_sec * (self._config.backoff_multiplier ** (attempt - 1)),
            self._config.max_backoff_sec,
        )
        return min(base + jitter, self._config.max_backoff_sec)

    def _record_transient_failure(
        self,
        description: str,
        *,
        status_code: int | None = None,
    ) -> None:
        self._calls_failed += 1
        self._consecutive_transient += 1
        if self._consecutive_transient >= self._config.consecutive_transient_limit:
            reason = f"연속 {self._consecutive_transient}건 일시 오류로 중단 (마지막 오류: {description})"
            raise self._open_circuit(
                REASON_CONSECUTIVE_FAILURES,
                reason,
                description=description,
                status_code=status_code,
            )
        raise GeminiCallError(description, transient=True, status_code=status_code)

    def _fatal_reason_text(self, classification: ErrorClassification) -> str:
        if classification.reason_code == REASON_DAILY_QUOTA_EXHAUSTED:
            return f"일일 할당량 소진: {classification.description}"
        if classification.reason_code == REASON_LONG_RETRY_DELAY:
            delay_part = (
                f"{classification.retry_delay_sec:.1f}초 > 상한 {self._config.max_retry_delay_sec:.0f}초"
                if classification.retry_delay_sec is not None
                else ""
            )
            return f"장기 429 대기 한도 초과({delay_part}): {classification.description}"
        return classification.description

    def generate_text(
        self,
        prompt: str,
        *,
        config_override: types.GenerateContentConfig | None = None,
    ) -> str:
        """
        프롬프트에 대한 Gemini 텍스트 응답을 생성해 앞뒤 공백을 제거한 문자열로 반환합니다.

        예외 규칙:
          - GeminiConfigError: API 키 설정 누락·파손 시 재시도 없이 즉시 전파합니다.
          - GeminiCircuitOpenError: 치명 오류·장기 429·연속 일시 장애·실행 시간 예산 소진 시 발생합니다.
          - GeminiCallError: 비치명 단건 실패(재시도 소진, 일반 400, 빈 응답 등) 시 발생합니다.
        """
        if self._circuit_open:
            raise GeminiCircuitOpenError(
                self._abort_reason_code,
                self._abort_reason,
                description=self._abort_description,
                status_code=self._abort_status_code,
                retry_delay_sec=self._abort_retry_delay_sec,
            )

        # 실행 예산이 이미 소진된 경우 API 키/클라이언트 생성 전에 즉시 중단한다.
        now = self._clock()
        if self._run_deadline is not None:
            remaining_run = self._run_deadline - now
            if remaining_run < self._config.min_remaining_sec_for_call:
                reason = (
                    f"요약 실행 시간 한도({self._config.run_budget_sec:.0f}초) 초과 "
                    f"(남은 시간 {max(0.0, remaining_run):.1f}초)"
                )
                raise self._open_circuit(REASON_RUN_DEADLINE_EXCEEDED, reason, description=reason)

        # 설정 오류(GeminiConfigError)는 여기서 그대로 전파된다.
        sdk_client = self._get_sdk_client()

        call_started = self._clock()
        call_deadline = call_started + self._config.call_timeout_sec

        # 직전 429 에서 남은 서버 요청 쿨다운이 있으면 호출 전 대기한다.
        cooldown_wait = self._cooldown_until - call_started
        if cooldown_wait > 0.0:
            rem_run = (self._run_deadline - call_started) if self._run_deadline is not None else float("inf")
            rem_call = call_deadline - call_started
            if cooldown_wait + self._config.min_remaining_sec_for_call > rem_run:
                reason = (
                    f"요약 실행 시간 한도({self._config.run_budget_sec:.0f}초) 초과 "
                    f"(429 쿨다운 {cooldown_wait:.1f}초 필요, 남은 시간 {max(0.0, rem_run):.1f}초)"
                )
                raise self._open_circuit(REASON_RUN_DEADLINE_EXCEEDED, reason, description=reason)
            if cooldown_wait + self._config.min_remaining_sec_for_call > rem_call:
                self._record_transient_failure(
                    f"429 쿨다운({cooldown_wait:.1f}초)이 기사 호출 시간 한도({self._config.call_timeout_sec:.0f}초)를 초과했습니다."
                )
            self._log.info(f"[Gemini 쿨다운] 직전 429 대기 잔여 {cooldown_wait:.1f}초를 기다립니다.")
            self._sleep(cooldown_wait)
            self._total_wait_sec += cooldown_wait

        max_attempts = max(1, int(self._config.max_attempts))
        last_description = "알 수 없는 오류"
        last_status_code: int | None = None

        for attempt in range(1, max_attempts + 1):
            attempt_now = self._clock()
            rem_run = (self._run_deadline - attempt_now) if self._run_deadline is not None else float("inf")
            rem_call = call_deadline - attempt_now

            if rem_run < self._config.min_remaining_sec_for_call:
                reason = (
                    f"요약 실행 시간 한도({self._config.run_budget_sec:.0f}초) 초과 "
                    f"(남은 시간 {max(0.0, rem_run):.1f}초)"
                )
                raise self._open_circuit(REASON_RUN_DEADLINE_EXCEEDED, reason, description=reason)

            if rem_call < self._config.min_remaining_sec_for_call:
                last_description = f"기사 요약 호출 시간 한도({self._config.call_timeout_sec:.0f}초) 초과"
                break

            effective_sec = min(self._config.request_timeout_sec, rem_call, rem_run)
            timeout_ms = max(1000, int(effective_sec * 1000))
            request_config = self._build_request_config(timeout_ms, config_override=config_override)

            self._attempts += 1
            try:
                response = sdk_client.models.generate_content(
                    model=self._config.model,
                    contents=prompt,
                    config=request_config,
                )
                text = response.text
                if text is None:
                    raise ValueError(f"Gemini API 응답에 텍스트가 없습니다 ({describe_empty_response(response)})")
                self._calls_succeeded += 1
                self._consecutive_transient = 0
                self._cooldown_until = 0.0
                return text.strip()
            except Exception as exc:
                current_utc = self._now_utc() if callable(self._now_utc) else self._now_utc
                classification = classify_error(exc, config=self._config, now_utc=current_utc)

                if classification.kind == "config":
                    raise

                if classification.kind == "fatal":
                    self._calls_failed += 1
                    reason = self._fatal_reason_text(classification)
                    raise self._open_circuit(
                        classification.reason_code,
                        reason,
                        description=classification.description,
                        status_code=classification.status_code,
                        retry_delay_sec=classification.retry_delay_sec,
                    ) from None

                if classification.kind == "non_retryable":
                    self._calls_failed += 1
                    raise GeminiCallError(
                        classification.description,
                        transient=False,
                        status_code=classification.status_code,
                    ) from None

                # retryable
                last_description = classification.description
                last_status_code = classification.status_code

                after_err_now = self._clock()
                if classification.is_rate_limit and classification.retry_delay_sec is not None:
                    self._cooldown_until = max(self._cooldown_until, after_err_now + classification.retry_delay_sec)

                if attempt >= max_attempts:
                    break

                wait_sec = self._compute_wait_seconds(attempt, classification)
                rem_run_after = (self._run_deadline - after_err_now) if self._run_deadline is not None else float("inf")
                rem_call_after = call_deadline - after_err_now

                if wait_sec + self._config.min_remaining_sec_for_call > rem_run_after:
                    self._calls_failed += 1
                    reason = (
                        f"요약 실행 시간 한도({self._config.run_budget_sec:.0f}초) 초과 "
                        f"(남은 시간 {max(0.0, rem_run_after):.1f}초, 필요 대기 {wait_sec:.1f}초, "
                        f"마지막 오류: {classification.description})"
                    )
                    raise self._open_circuit(
                        REASON_RUN_DEADLINE_EXCEEDED,
                        reason,
                        description=classification.description,
                        status_code=classification.status_code,
                        retry_delay_sec=classification.retry_delay_sec,
                    ) from None

                if wait_sec + self._config.min_remaining_sec_for_call > rem_call_after:
                    break

                self._log.warning(
                    f"[Gemini 재시도] 시도 {attempt}/{max_attempts} 실패 "
                    f"({classification.reason_code}: {classification.description}), "
                    f"{wait_sec:.1f}초 대기 후 재시도"
                )
                self._retries += 1
                if classification.is_rate_limit:
                    self._rate_limit_retries += 1
                self._sleep(wait_sec)
                self._total_wait_sec += wait_sec

        self._record_transient_failure(last_description, status_code=last_status_code)
        raise AssertionError("unreachable")  # pragma: no cover
