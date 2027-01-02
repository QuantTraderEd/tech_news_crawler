"""
뉴스 크롤러 정기 배치 실행 결과를 Mattermost 수신 웹훅으로 알리고, 미전송 알림을 GCS 상태 파일에 보관·재전송하는 모듈.

tech_news_summary_mcp/src/services/batch_alert.py 의 검증된 설계(세대 조건부 저장, 충돌 시 1회 재읽기·병합,
전체 60초·전송 20초·단건 10초 시간 한도, 리다이렉트 차단, 웹훅 URL·토큰 스크러빙, UTF-8 서로게이트 방어)를
국내 뉴스 수집·요약 배치 도메인에 맞게 구현했습니다.

알림 종류 (정상 완료 시 무알림):
  - failed       : 치명 예외, 설정/인자 오류, 전 섹션 실패, 요약 단계 중단·업로드 실패 (동일 서명 연속 실패 시 최초 1회)
  - partial      : 일부 섹션 수집·업로드·다운로드 실패했으나 나머지 섹션 요약까지 완료 (매 실행 알림 + 연속 실패 횟수)
  - crawl_warn   : 예외 없이 완료된 섹션에서 기사 0건, 비정상 본문(빈 본문 + 실패 문구) 급증 또는 연속 실패 차단 감지
  - summary_warn : 배치는 완료되었으나 Gemini 요약 실패 건수 > 0 (실패 건수/시도 수 + 실패 기사 URL 일부)
  - abnormal_end : 이전 실행의 잠금을 이어받음 (45분 경과 또는 동일 실행 재시도 비정상 종료)
  - recovered    : 이전 상태가 failed 또는 partial 이었던 뒤 첫 정상 완료
  - enabled      : 상태 파일이 처음 생성될 때 1회

환경 변수 MATTERMOST_WEBHOOK_URL 이 없거나 공백뿐이면 전송·상태 파일 접근·로그 없이 조용히 통과합니다.
웹훅 주소는 비밀 값이므로 로그·예외·반환값·알림 본문·상태 파일 어디에도 남기지 않습니다.
알림 처리 중 예외가 발생해도 배치 결과와 종료 코드를 바꾸지 않습니다.
"""
import os
import re
import sys
import json
import math
import time
import logging
import datetime as dt
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

import pytz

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

kst_timezone = pytz.timezone("Asia/Seoul")

WEBHOOK_ENV = "MATTERMOST_WEBHOOK_URL"

# 크롤러 구조 변경·품질 이상 판정 튜닝 환경 변수 및 기본값
ENV_ZERO_ARTICLE_STREAK = "CRAWLER_ZERO_ARTICLE_STREAK"
ENV_UNUSABLE_CONTENT_RATIO = "CRAWLER_UNUSABLE_CONTENT_RATIO"
ENV_UNUSABLE_MIN_ARTICLES = "CRAWLER_UNUSABLE_MIN_ARTICLES"
ENV_UNUSABLE_MIN_COUNT = "CRAWLER_UNUSABLE_MIN_COUNT"

DEFAULT_ZERO_ARTICLE_STREAK = 1
DEFAULT_UNUSABLE_CONTENT_RATIO = 0.30
DEFAULT_UNUSABLE_MIN_ARTICLES = 3
DEFAULT_UNUSABLE_MIN_COUNT = 2

_LIST_ANOMALY_LABELS = {
    "list_fetch_failed": "목록 1쪽 요청 실패",
    "list_container_missing": "목록 컨테이너 미발견 — HTML 구조 변경 의심",
    "section_mismatch": "요청 섹션 불일치 — 리다이렉트·섹션 코드 확인",
    "": "기간 내 일치 기사 없음 — 날짜 파싱 변경 또는 휴일 확인",
}

# 상태 파일: batch_state/ 아래에 두어 하류 tech_news_search (news_data/ 전용)와 완전 격리한다.
STATE_BUCKET = "gcs-private-pjt-data"
STATE_BLOB = "batch_state/tech_news_crawler.json"
STATE_VERSION = 1

# 시간 한도 (초)
SEND_TIMEOUT_SECONDS = 10           # 단건 웹훅 전송 타임아웃
DELIVER_BUDGET_SECONDS = 20         # 보관분 포함 전달 단계 한도
TOTAL_BUDGET_SECONDS = 60           # 알림 전체 처리 한도
STATE_REQUEST_TIMEOUT = (5, 10)     # 상태 파일 요청 (연결, 읽기) 타임아웃
STATE_RETRY_DEADLINE_SECONDS = 10   # 상태 파일 재시도 마감 시간

# 보관 한도 (주말·VM 미가동 시간 보관)
PENDING_MAX_COUNT = 50
PENDING_MAX_AGE_DAYS = 7

MAX_LISTED_SECTIONS = 10            # 문구에 나열할 최대 실패 섹션 수
MAX_LISTED_URLS = 5                 # 요약 실패 경고 문구에 나열할 최대 기사 URL 수
MAX_REASON_CHARS = 200              # 오류 사유 최대 글자 수
MAX_URL_CHARS = 200                 # 기사 URL 최대 글자 수

# 배치 결과 상태
OUTCOME_OK = "ok"
OUTCOME_PARTIAL = "partial"
OUTCOME_FAILED = "failed"

_UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_URL_PATTERN = re.compile(r"https?://\S*", re.IGNORECASE)
_TOKEN_MIN_LENGTH = 8
_SENSITIVE_QUERY_KEYS = frozenset(
    {"key", "token", "secret", "auth", "password", "passwd", "apikey", "api_key", "access_token", "webhook"}
)


class NotifyError(Exception):
    """Mattermost 웹훅 전송 실패 예외. 메시지와 원인 체인에 웹훅 주소를 포함하지 않습니다."""


class StateConflict(Exception):
    """상태 파일을 읽은 뒤 다른 실행이 먼저 바꾸거나 생성해 조건부 저장이 거절된 경우의 예외."""


# ============================================================
# 크롤러 구조 변경·품질 이상 임계치 설정
# ============================================================

@dataclass(frozen=True)
class CrawlAnomalyConfig:
    """크롤러 구조 변경·품질 이상 판정 임계치 설정."""

    zero_article_streak: int = DEFAULT_ZERO_ARTICLE_STREAK
    unusable_content_ratio: float = DEFAULT_UNUSABLE_CONTENT_RATIO
    unusable_min_articles: int = DEFAULT_UNUSABLE_MIN_ARTICLES
    unusable_min_count: int = DEFAULT_UNUSABLE_MIN_COUNT


def _parse_env_int(
    env,
    name: str,
    default: int,
    *,
    min_value: int,
    log: logging.Logger,
) -> int:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    text = str(raw).strip()
    try:
        value = int(text)
    except ValueError:
        log.warning(f"[수집 알림] 환경 변수 {name}='{text}' 를 정수로 읽을 수 없어 기본값({default})을 사용합니다.")
        return default
    if value < min_value:
        log.warning(
            f"[수집 알림] 환경 변수 {name}='{text}' 는 {min_value} 이상의 정수여야 해 기본값({default})을 사용합니다."
        )
        return default
    return value


def _parse_env_ratio(
    env,
    name: str,
    default: float,
    *,
    log: logging.Logger,
) -> float:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    text = str(raw).strip()
    try:
        value = float(text)
    except ValueError:
        log.warning(f"[수집 알림] 환경 변수 {name}='{text}' 를 숫자로 읽을 수 없어 기본값({default})을 사용합니다.")
        return default
    if not math.isfinite(value):
        log.warning(
            f"[수집 알림] 환경 변수 {name}='{text}' 가 유한한 숫자가 아니어서 기본값({default})을 사용합니다."
        )
        return default
    if value < 0.0 or value > 1.0:
        log.warning(
            f"[수집 알림] 환경 변수 {name}='{text}' 는 0.0~1.0 범위여야 해 기본값({default})을 사용합니다."
        )
        return default
    return 0.0 if value == 0.0 else value


def load_crawl_anomaly_config(
    env=None,
    *,
    base: CrawlAnomalyConfig | None = None,
    log: logging.Logger | None = None,
) -> CrawlAnomalyConfig:
    """선택적 CRAWLER_* 환경 변수를 읽어 CrawlAnomalyConfig 를 생성합니다. 잘못된 값은 WARNING 후 기본값 폴백."""
    active_env = os.environ if env is None else env
    active_log = log if log is not None else logger
    defaults = base if base is not None else CrawlAnomalyConfig()

    zero_article_streak = _parse_env_int(
        active_env,
        ENV_ZERO_ARTICLE_STREAK,
        defaults.zero_article_streak,
        min_value=0,
        log=active_log,
    )
    unusable_content_ratio = _parse_env_ratio(
        active_env,
        ENV_UNUSABLE_CONTENT_RATIO,
        defaults.unusable_content_ratio,
        log=active_log,
    )
    unusable_min_articles = _parse_env_int(
        active_env,
        ENV_UNUSABLE_MIN_ARTICLES,
        defaults.unusable_min_articles,
        min_value=1,
        log=active_log,
    )
    unusable_min_count = _parse_env_int(
        active_env,
        ENV_UNUSABLE_MIN_COUNT,
        defaults.unusable_min_count,
        min_value=1,
        log=active_log,
    )
    return CrawlAnomalyConfig(
        zero_article_streak=zero_article_streak,
        unusable_content_ratio=unusable_content_ratio,
        unusable_min_articles=unusable_min_articles,
        unusable_min_count=unusable_min_count,
    )


# ============================================================
# 배치 결과 정규화 및 시크릿 스크러빙
# ============================================================

@dataclass(frozen=True)
class SectionFailureInfo:
    """알림 문구용으로 정리된 섹션 실패 정보."""

    section_key: str
    stage: str
    error: str


@dataclass(frozen=True)
class SectionCollectStats:
    """알림 이상 판정용으로 정규화된 단일 성공 섹션 수집 통계."""

    section_key: str
    article_count: int
    empty_content_count: int = 0
    content_failure_count: int = 0
    guard_blocked: bool = False
    list_anomaly: str = ""

    @property
    def unusable_content_count(self) -> int:
        return self.empty_content_count + self.content_failure_count


@dataclass(frozen=True)
class ZeroArticleAnomaly:
    """기사 0건 이상 판정 결과."""

    section_key: str
    streak: int
    list_anomaly: str = ""


@dataclass(frozen=True)
class ContentAnomaly:
    """비정상 본문 급증 또는 연속 실패 차단 판정 결과."""

    section_key: str
    article_count: int
    empty_content_count: int
    content_failure_count: int
    guard_blocked: bool
    unusable_ratio: float

    @property
    def unusable_content_count(self) -> int:
        return self.empty_content_count + self.content_failure_count


@dataclass(frozen=True)
class CrawlAnomalyReport:
    """1회 실행의 크롤러 구조 변경·품질 이상 판정 결과와 갱신된 0건 연속 카운터."""

    zero_articles: tuple[ZeroArticleAnomaly, ...]
    content_anomalies: tuple[ContentAnomaly, ...]
    next_zero_streaks: dict[str, int]

    @property
    def has_anomalies(self) -> bool:
        return bool(self.zero_articles or self.content_anomalies)


@dataclass(frozen=True)
class NewsBatchRun:
    """뉴스 크롤러 배치 1회 실행 결과 (모든 문자열은 알림·상태 파일에 안전하게 기록되도록 정리됨)."""

    run_id: str
    started_at: dt.datetime
    outcome: str                                   # OUTCOME_OK | OUTCOME_PARTIAL | OUTCOME_FAILED
    date: str = ""
    attempt: int = 0
    only_summary: bool = False
    total_sections: int = 0
    succeeded_sections: int = 0
    total_articles: int = 0
    failed_sections: tuple[SectionFailureInfo, ...] = ()
    summary_attempted: int = 0                     # 신규 요약 시도 수 (summarized + failed)
    summary_summarized: int = 0
    summary_reused: int = 0
    summary_failed: int = 0
    summary_no_content: int = 0
    summary_failed_urls: tuple[str, ...] = ()
    summary_aborted: bool = False
    summary_aborted_count: int = 0
    summary_abort_reason_code: str = ""
    summary_abort_reason: str = ""
    error: str = ""
    section_stats: tuple[SectionCollectStats, ...] = ()


def _safe_nonneg_int(value) -> int:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return 0


def _one_line(text: str, limit: int) -> str:
    collapsed = " ".join(text.split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[: limit - 1].rstrip() + "…"


def _webhook_token(webhook_url: str) -> str:
    """웹훅 주소의 마지막 경로 조각. _TOKEN_MIN_LENGTH 미만이면 일반 단어 오탐을 막기 위해 비웁니다."""
    path = webhook_url.split("://", 1)[-1].partition("/")[2]
    token = path.split("?", 1)[0].rstrip("/").rpartition("/")[2]
    return token if len(token) >= _TOKEN_MIN_LENGTH else ""


def _clean(text, limit: int = MAX_REASON_CHARS, webhook_url: str = "") -> str:
    """
    알림의 백틱 안에 안전하게 넣을 수 있는 limit 글자 이하의 한 줄 문자열로 정리합니다.
    웹훅 주소(잘린 앞부분 포함·대소문자 무시), 웹훅 토큰, 모든 URL 의 ? 쿼리 문자열을 제거하고
    UTF-8 짝 없는 서로게이트를 backslashreplace 로 치환합니다.
    """
    def shorten(match):
        addresses = re.split(r"(?=https?://)", match.group(0).split("?", 1)[0], flags=re.IGNORECASE)
        return "".join(remove_cut_webhook(address) for address in addresses if address)

    def remove_cut_webhook(address: str) -> str:
        if not webhook_url:
            return address
        head, _, rest = address.partition("…")
        return rest if webhook_url.lower().startswith(head.lower()) else address

    raw = "" if text is None else str(text)
    cleaned = _URL_PATTERN.sub(shorten, raw)
    for secret in (webhook_url, _webhook_token(webhook_url)):
        if secret:
            cleaned = re.sub(re.escape(secret), "", cleaned, flags=re.IGNORECASE)
    cleaned = cleaned.encode("utf-8", "backslashreplace").decode("utf-8").replace("`", "'")
    return _one_line(cleaned, limit)


def _clean_article_url(url, webhook_url: str = "") -> str:
    """
    요약 실패 알림에 넣을 뉴스 기사 URL 을 정리합니다.
    ZDNet(?no=...)·디일렉(?idxno=...) 기사 식별 쿼리는 유지하되, 웹훅 주소·토큰과
    비밀 키 형태의 쿼리 파라미터는 제거합니다.
    """
    text = "" if url is None else str(url).strip()
    if webhook_url:
        if webhook_url.lower() in text.lower() or text.lower().startswith(webhook_url.split("?", 1)[0].lower()):
            return "(숨김)"
        token = _webhook_token(webhook_url)
        if token and token.lower() in text.lower():
            text = re.sub(re.escape(token), "***", text, flags=re.IGNORECASE)

    try:
        parsed = urllib.parse.urlsplit(text)
    except ValueError:
        return _clean(text, MAX_URL_CHARS, webhook_url)

    if parsed.query:
        pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        filtered = [
            (k, v)
            for k, v in pairs
            if k.strip().lower() not in _SENSITIVE_QUERY_KEYS
        ]
        safe_query = urllib.parse.urlencode(filtered)
        text = urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, safe_query, ""))

    text = text.encode("utf-8", "backslashreplace").decode("utf-8").replace("`", "'")
    return _one_line(text, MAX_URL_CHARS)


def describe_run(
    run_id: str,
    started_at: dt.datetime,
    outcome_obj,
    *,
    attempt: int = 0,
    webhook_url: str = "",
) -> NewsBatchRun:
    """
    news_crawler_run.RunOutcome 을 분석해 알림 판단용 NewsBatchRun 으로 정규화합니다.
    모든 문자열에서 웹훅 주소와 토큰을 제거합니다.
    """
    result = getattr(outcome_obj, "result", None)
    exit_code = getattr(outcome_obj, "exit_code", 1)
    top_error = getattr(outcome_obj, "error", "") or ""
    summary_error = getattr(result, "summary_error", "") if result is not None else ""
    summary_result = getattr(result, "summary_result", None) if result is not None else None
    raw_failures = list(getattr(result, "failures", []) or []) if result is not None else []
    raw_succeeded = list(getattr(result, "succeeded_items", []) or []) if result is not None else []

    summary_aborted = bool(getattr(summary_result, "aborted", False)) if summary_result is not None else False
    summary_abort_reason_code = (
        _clean(getattr(summary_result, "abort_reason_code", ""), 60, webhook_url)
        if summary_result is not None
        else ""
    )
    summary_abort_reason = (
        _clean(getattr(summary_result, "abort_reason", ""), MAX_REASON_CHARS, webhook_url)
        if summary_result is not None
        else ""
    )

    if exit_code == 0 and not summary_aborted:
        outcome = OUTCOME_OK
    elif (
        result is not None
        and raw_failures
        and not summary_error
        and not summary_aborted
        and (summary_result is not None or len(raw_succeeded) > 0)
    ):
        outcome = OUTCOME_PARTIAL
    else:
        outcome = OUTCOME_FAILED

    failed_sections = tuple(
        SectionFailureInfo(
            section_key=_clean(item.section_key, 80, webhook_url),
            stage=_clean(getattr(item, "stage", ""), 30, webhook_url),
            error=_clean(getattr(item, "error", ""), MAX_REASON_CHARS, webhook_url),
        )
        for item in raw_failures
    )

    only_summary = bool(getattr(result, "only_summary", False)) if result is not None else False
    if result is not None and not only_summary:
        section_stats = tuple(
            SectionCollectStats(
                section_key=_clean(item.section_key, 80, webhook_url),
                article_count=_safe_nonneg_int(getattr(item, "article_count", 0)),
                empty_content_count=_safe_nonneg_int(getattr(item, "empty_content_count", 0)),
                content_failure_count=_safe_nonneg_int(getattr(item, "content_failure_count", 0)),
                guard_blocked=(
                    getattr(item, "guard_blocked", False)
                    if isinstance(getattr(item, "guard_blocked", False), bool)
                    else False
                ),
                list_anomaly=(
                    _clean(getattr(item, "list_anomaly", ""), 60, webhook_url)
                    if isinstance(getattr(item, "list_anomaly", ""), str)
                    else ""
                ),
            )
            for item in raw_succeeded
            if getattr(item, "status", None) != OUTCOME_FAILED
        )
    else:
        section_stats = ()

    counts = getattr(summary_result, "counts", None) if summary_result is not None else None
    s_summarized = int(counts.get("summarized", 0)) if counts is not None else 0
    s_reused = int(counts.get("reused", 0)) if counts is not None else 0
    s_failed = int(counts.get("failed", 0)) if counts is not None else 0
    s_no_content = int(counts.get("no_content", 0)) if counts is not None else 0
    s_aborted = int(counts.get("aborted", 0)) if counts is not None else 0
    raw_failed_urls = tuple(getattr(summary_result, "failed_urls", ()) or ()) if summary_result is not None else ()
    failed_urls = tuple(_clean_article_url(u, webhook_url) for u in raw_failed_urls)

    reason_source = summary_error or top_error or summary_abort_reason
    if not reason_source and raw_failures:
        reason_source = f"실패 섹션 {len(raw_failures)}건"

    return NewsBatchRun(
        run_id=_clean(run_id, 120, webhook_url),
        started_at=started_at,
        outcome=outcome,
        date=_clean(getattr(result, "date", ""), 20, webhook_url) if result is not None else "",
        attempt=attempt,
        only_summary=only_summary,
        total_sections=len(getattr(result, "items", []) or []) if result is not None else 0,
        succeeded_sections=len(raw_succeeded),
        total_articles=int(getattr(result, "total_articles", 0)) if result is not None else 0,
        failed_sections=failed_sections,
        summary_attempted=s_summarized + s_failed,
        summary_summarized=s_summarized,
        summary_reused=s_reused,
        summary_failed=s_failed,
        summary_no_content=s_no_content,
        summary_failed_urls=failed_urls,
        summary_aborted=summary_aborted,
        summary_aborted_count=s_aborted,
        summary_abort_reason_code=summary_abort_reason_code,
        summary_abort_reason=summary_abort_reason,
        error=_clean(reason_source, MAX_REASON_CHARS, webhook_url),
        section_stats=section_stats,
    )


# ============================================================
# 시각 도우미
# ============================================================

def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _format_utc(moment: dt.datetime) -> str:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.timezone.utc)
    return moment.astimezone(dt.timezone.utc).strftime(_UTC_FORMAT)


def _parse_time(value) -> dt.datetime | None:
    """시간대가 있는 ISO 시각 문자열이면 datetime, 아니면 None."""
    try:
        moment = dt.datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return moment if moment.utcoffset() is not None else None


def _kst(moment: dt.datetime) -> str:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.timezone.utc)
    return moment.astimezone(kst_timezone).strftime("%Y-%m-%d %H:%M KST")


def _kst_from_text(value) -> str | None:
    moment = _parse_time(value)
    try:
        return _kst(moment) if moment else None
    except OverflowError:
        return None


# ============================================================
# Mattermost 알림 문구 생성
# ============================================================

def _code(text: str) -> str:
    return f"`{text or '-'}`"


def _run_line(run: NewsBatchRun) -> str:
    retry = f" (시도 {run.attempt + 1})" if run.attempt else ""
    date_part = f" · 기준 일자 {_code(run.date)}" if run.date else ""
    return f"- 실행: {_code(run.run_id)}{retry}{date_part}"


def _summary_line(run: NewsBatchRun) -> str:
    return (
        f"- 요약: 재사용 {run.summary_reused}건, 신규 {run.summary_summarized}건, "
        f"실패 {run.summary_failed}건, 본문 없음 {run.summary_no_content}건"
    )


def _failed_text(run: NewsBatchRun) -> str:
    if run.summary_aborted:
        lines = [f"#### [실패] 테크 뉴스 요약 조기 중단 ({_kst(run.started_at)})"]
        reason_code = run.summary_abort_reason_code or "unknown"
        reason_text = run.summary_abort_reason or run.error or "알 수 없는 오류"
        lines.append(f"- 중단 사유: {_code(reason_code)} — {_code(reason_text)}")
        lines.append(
            f"- 요약 보존: 재사용 {run.summary_reused}건, 신규 {run.summary_summarized}건 저장·업로드 완료 "
            f"(중단 미요약 {run.summary_aborted_count}건, 단건 실패 {run.summary_failed}건)"
        )
        if run.summary_failed_urls:
            listed = ", ".join(_code(url) for url in run.summary_failed_urls[:MAX_LISTED_URLS])
            more = (
                f" 외 {len(run.summary_failed_urls) - MAX_LISTED_URLS}건"
                if len(run.summary_failed_urls) > MAX_LISTED_URLS
                else ""
            )
            lines.append(f"- 실패 기사 URL: {listed}{more}")
        lines.append(
            "- 조치 안내: 원인 해소 후 `--only-summary` 재실행 시 저장분을 재사용하고 미요약분만 재처리합니다."
        )
    else:
        lines = [f"#### [실패] 테크 뉴스 배치 실패 ({_kst(run.started_at)})"]
        lines.append(f"- 사유: {_code(run.error or '알 수 없는 오류')}")

    if run.total_sections and (not run.summary_aborted or run.failed_sections):
        lines.append(
            f"- 수집: 대상 {run.total_sections}개 섹션 중 성공 {run.succeeded_sections}개 "
            f"(기사 {run.total_articles}건), 실패 {len(run.failed_sections)}개"
        )
        for item in run.failed_sections[:MAX_LISTED_SECTIONS]:
            stage_label = f"[{item.stage}] " if item.stage else ""
            lines.append(f"  - {_code(item.section_key)}: {stage_label}{_code(item.error)}")
        if len(run.failed_sections) > MAX_LISTED_SECTIONS:
            lines.append(f"  - 그 밖 {len(run.failed_sections) - MAX_LISTED_SECTIONS}개 섹션")
    lines.append(_run_line(run))
    return "\n".join(lines)


def _partial_text(run: NewsBatchRun, section_streaks: dict[str, int]) -> str:
    lines = [f"#### [부분 실패] 테크 뉴스 일부 섹션 실패 ({_kst(run.started_at)})"]
    lines.append(
        f"- 대상 {run.total_sections}개 섹션 중 실패 {len(run.failed_sections)}개 "
        f"(성공 {run.succeeded_sections}개, 기사 {run.total_articles}건)"
    )
    for item in run.failed_sections[:MAX_LISTED_SECTIONS]:
        streak = section_streaks.get(item.section_key, 1)
        streak_label = f" ({streak}회 연속)" if streak >= 2 else ""
        stage_label = f"[{item.stage}] " if item.stage else ""
        lines.append(f"  - {_code(item.section_key)}: {stage_label}{_code(item.error)}{streak_label}")
    if len(run.failed_sections) > MAX_LISTED_SECTIONS:
        lines.append(f"  - 그 밖 {len(run.failed_sections) - MAX_LISTED_SECTIONS}개 섹션")
    if run.summary_attempted or run.summary_reused or run.summary_no_content:
        lines.append(_summary_line(run))
    lines.append(_run_line(run))
    return "\n".join(lines)


def _crawl_warn_text(run: NewsBatchRun, report: CrawlAnomalyReport) -> str:
    lines = [f"#### [수집 경고] 테크 뉴스 크롤러 구조 변경·품질 이상 감지 ({_kst(run.started_at)})"]
    if report.zero_articles:
        lines.append(f"- 기사 0건 섹션 ({len(report.zero_articles)}개):")
        for item in report.zero_articles[:MAX_LISTED_SECTIONS]:
            label = _LIST_ANOMALY_LABELS.get(item.list_anomaly, item.list_anomaly or _LIST_ANOMALY_LABELS[""])
            streak_prefix = f"{item.streak}회 연속, " if item.streak >= 2 else ""
            lines.append(f"  - {_code(item.section_key)}: 기사 0건 ({streak_prefix}{label})")
        if len(report.zero_articles) > MAX_LISTED_SECTIONS:
            lines.append(f"  - 그 밖 {len(report.zero_articles) - MAX_LISTED_SECTIONS}개 섹션")
    if report.content_anomalies:
        lines.append(f"- 본문 이상 섹션 ({len(report.content_anomalies)}개):")
        for item in report.content_anomalies[:MAX_LISTED_SECTIONS]:
            guard_part = ", 연속 실패 차단 발동" if item.guard_blocked else ""
            lines.append(
                f"  - {_code(item.section_key)}: 비정상 본문 {item.unusable_content_count}/{item.article_count}건 "
                f"({item.unusable_ratio * 100:.1f}% — 빈 본문 {item.empty_content_count}건, "
                f"수집 실패 문구 {item.content_failure_count}건{guard_part})"
            )
        if len(report.content_anomalies) > MAX_LISTED_SECTIONS:
            lines.append(f"  - 그 밖 {len(report.content_anomalies) - MAX_LISTED_SECTIONS}개 섹션")
    lines.append(_run_line(run))
    return "\n".join(lines)


def _summary_warn_text(run: NewsBatchRun) -> str:
    lines = [f"#### [요약 경고] 테크 뉴스 요약 일부 실패 ({_kst(run.started_at)})"]
    lines.append(
        f"- Gemini 신규 요약 시도 {run.summary_attempted}건 중 실패 {run.summary_failed}건 "
        f"(성공 {run.summary_summarized}건, 재사용 {run.summary_reused}건)"
    )
    if run.summary_failed_urls:
        lines.append("- 실패 기사 URL:")
        for url in run.summary_failed_urls[:MAX_LISTED_URLS]:
            lines.append(f"  - {_code(url)}")
        if len(run.summary_failed_urls) > MAX_LISTED_URLS:
            lines.append(f"  - 외 {len(run.summary_failed_urls) - MAX_LISTED_URLS}건")
    lines.append(_run_line(run))
    return "\n".join(lines)


def _abnormal_end_text(run: NewsBatchRun, taken_over, webhook_url: str = "") -> str:
    prev_run_id = _clean(getattr(taken_over, "run_id", "(알 수 없음)"), 120, webhook_url)
    prev_started = _kst_from_text(getattr(taken_over, "started_at", "")) or "알 수 없는 시각"
    if prev_run_id == run.run_id:
        who = f"이 실행의 이전 시도가 {prev_started}에 시작한 뒤"
    else:
        who = f"이전 실행 {_code(prev_run_id)}이 {prev_started}에 시작한 뒤"
    lines = [
        f"#### [비정상 종료] 테크 뉴스 배치 이전 잠금 이어받기 ({_kst(run.started_at)})",
        f"- {who} 잠금을 남기고 끝났습니다. 작업 시간 초과나 강제 종료일 수 있습니다.",
        _run_line(run),
    ]
    return "\n".join(lines)


def _recovered_text(run: NewsBatchRun, last: dict) -> str:
    since_kst = _kst_from_text(last.get("since")) or "알 수 없는 시각"
    lines = [
        f"#### [복구] 테크 뉴스 배치 정상 복구 ({_kst(run.started_at)})",
        f"- 이전 비정상 상태가 {last['streak']}회 이어졌습니다 (최초 {since_kst}).",
    ]
    if run.total_sections:
        lines.append(f"- 이번 수집: 성공 {run.succeeded_sections}/{run.total_sections}개 섹션, 기사 {run.total_articles}건")
    if run.summary_attempted or run.summary_reused or run.summary_no_content:
        lines.append(_summary_line(run))
    lines.append(_run_line(run))
    return "\n".join(lines)


def _enabled_text(run: NewsBatchRun) -> str:
    return "\n".join(
        [
            f"#### [알림 시작] 테크 뉴스 크롤러 배치 알림이 켜졌습니다 ({_kst(run.started_at)})",
            "- 정기 배치에서 섹션 수집·업로드 실패, 기사 0건·본문 이상, 요약 실패, 배치 중단 또는 복구가 발생하면 이 채널로 알립니다.",
            "- Mattermost 서버가 꺼진 시간의 알림은 GCS 상태 파일에 보관했다가 다음 배치에서 재전송합니다.",
        ]
    )


# ============================================================
# 상태 판단 및 알림 생성
# {"version": 1, "last_run": {...}, "pending": [알림, ...]}
# ============================================================

def empty_state() -> dict:
    return {"version": STATE_VERSION, "last_run": None, "pending": []}


def _is_count(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _normalize_zero_streaks(raw) -> dict[str, int]:
    if not isinstance(raw, dict):
        return {}
    return {
        key: value
        for key, value in raw.items()
        if isinstance(key, str) and key and _is_count(value)
    }


def evaluate_crawl_anomalies(
    section_stats: tuple[SectionCollectStats, ...] | list[SectionCollectStats],
    prev_zero_streaks: dict | None = None,
    config: CrawlAnomalyConfig | None = None,
) -> CrawlAnomalyReport:
    """
    성공 섹션 수집 통계와 이전 0건 연속 횟수를 바탕으로 구조 변경·품질 이상을 판정합니다.
    이번 실행 대상에 없는 섹션의 기존 0건 연속 카운터는 보존합니다.
    """
    active_config = config if config is not None else CrawlAnomalyConfig()
    next_zero = _normalize_zero_streaks(prev_zero_streaks)
    zero_anomalies: list[ZeroArticleAnomaly] = []
    content_anomalies: list[ContentAnomaly] = []

    for stat in section_stats:
        if stat.article_count <= 0:
            streak = next_zero.get(stat.section_key, 0) + 1
            next_zero[stat.section_key] = streak
            if active_config.zero_article_streak >= 1 and streak >= active_config.zero_article_streak:
                zero_anomalies.append(
                    ZeroArticleAnomaly(
                        section_key=stat.section_key,
                        streak=streak,
                        list_anomaly=stat.list_anomaly,
                    )
                )
            continue

        next_zero.pop(stat.section_key, None)
        unusable = stat.unusable_content_count
        ratio = unusable / stat.article_count
        ratio_triggered = False
        if active_config.unusable_content_ratio > 0.0:
            cond_a = (
                stat.article_count >= active_config.unusable_min_articles
                and unusable >= active_config.unusable_min_count
                and ratio >= active_config.unusable_content_ratio
            )
            cond_b = stat.content_failure_count == stat.article_count
            ratio_triggered = cond_a or cond_b

        if ratio_triggered or stat.guard_blocked:
            content_anomalies.append(
                ContentAnomaly(
                    section_key=stat.section_key,
                    article_count=stat.article_count,
                    empty_content_count=stat.empty_content_count,
                    content_failure_count=stat.content_failure_count,
                    guard_blocked=stat.guard_blocked,
                    unusable_ratio=ratio,
                )
            )

    return CrawlAnomalyReport(
        zero_articles=tuple(zero_anomalies),
        content_anomalies=tuple(content_anomalies),
        next_zero_streaks=next_zero,
    )


def _valid_last_run(state: dict) -> dict | None:
    last = state.get("last_run")
    if not isinstance(last, dict) or not isinstance(last.get("signature"), str):
        return None
    status = last.get("status")
    if status == OUTCOME_OK:
        return last
    if status not in (OUTCOME_PARTIAL, OUTCOME_FAILED):
        return None
    if not _is_count(last.get("streak")) or _kst_from_text(last.get("since")) is None:
        return None
    return last


_CIRCUIT_ERROR_REASON_RE = re.compile(r"GeminiCircuitOpenError:\s*\[([A-Za-z0-9_.-]+)\]")


def _error_signature_key(error: str) -> str:
    """동일 원인의 연속 실패를 안정적으로 묶기 위한 서명 키를 추출합니다."""
    if "실행 인자 오류" in error:
        return "usage_error"
    if "성공한 섹션이 하나도 없어" in error:
        return "all_sections_failed"
    if "내려받은 기사 JSON 파일이 하나도 없습니다" in error:
        return "all_gcs_articles_missing"
    if "기사 JSON 파일이 하나도 없습니다" in error:
        return "all_local_articles_missing"
    if "실행 잠금을 얻지 못했습니다" in error:
        return "lock_error"
    circuit_match = _CIRCUIT_ERROR_REASON_RE.search(error)
    if circuit_match:
        return f"summary_abort:{circuit_match.group(1)}"
    head = error.split(":", 1)[0].strip()
    return head[:80] if head else "unknown"


def record_run(
    state: dict,
    run: NewsBatchRun,
    *,
    now: dt.datetime,
    taken_over=None,
    first_run: bool = False,
    webhook_url: str = "",
    anomaly_config: CrawlAnomalyConfig | None = None,
) -> tuple[dict, list[dict]]:
    """
    이전 실행 상태와 비교해 새 last_run 레코드와 이번에 생성할 알림 목록을 반환합니다 (state 는 변경하지 않음).
    """
    last = _valid_last_run(state)
    last_status = last["status"] if last else None
    started_at = _format_utc(run.started_at)
    failed_keys = [item.section_key for item in run.failed_sections]

    if run.outcome == OUTCOME_FAILED:
        if run.summary_aborted and run.summary_abort_reason_code:
            signature = f"{OUTCOME_FAILED}|summary_abort:{run.summary_abort_reason_code}"
        else:
            signature = f"{OUTCOME_FAILED}|{_error_signature_key(run.error)}"
    elif run.outcome == OUTCOME_PARTIAL:
        signature = f"{OUTCOME_PARTIAL}|{','.join(sorted(failed_keys))}"
    else:
        signature = OUTCOME_OK

    if run.outcome == OUTCOME_OK:
        streak, since = 0, None
    elif last_status in (OUTCOME_FAILED, OUTCOME_PARTIAL):
        streak, since = last["streak"] + 1, last["since"]
    else:
        streak, since = 1, started_at

    last_streaks = last.get("section_streaks") if last else None
    if not isinstance(last_streaks, dict):
        last_streaks = {}
    section_streaks = {}
    for key in failed_keys:
        prev = last_streaks.get(key)
        section_streaks[key] = prev + 1 if _is_count(prev) else 1

    active_anomaly_config = anomaly_config if anomaly_config is not None else load_crawl_anomaly_config()
    prev_zero_streaks = last.get("zero_article_streaks") if last else None
    anomaly_report = evaluate_crawl_anomalies(run.section_stats, prev_zero_streaks, active_anomaly_config)

    texts: list[tuple[str, str]] = []
    if first_run:
        texts.append(("enabled", _enabled_text(run)))
    if taken_over is not None:
        texts.append(("abnormal_end", _abnormal_end_text(run, taken_over, webhook_url)))
    if last_status in (OUTCOME_FAILED, OUTCOME_PARTIAL) and run.outcome == OUTCOME_OK:
        texts.append(("recovered", _recovered_text(run, last)))

    if run.outcome == OUTCOME_PARTIAL:
        texts.append((OUTCOME_PARTIAL, _partial_text(run, section_streaks)))
    elif run.outcome == OUTCOME_FAILED:
        same_failure = last is not None and last_status == OUTCOME_FAILED and last["signature"] == signature
        if not same_failure:
            texts.append((OUTCOME_FAILED, _failed_text(run)))

    if anomaly_report.has_anomalies:
        texts.append(("crawl_warn", _crawl_warn_text(run, anomaly_report)))

    # 요약 조기 중단 시에는 [실패] 요약 조기 중단 알림에 실패 건수·URL 이 이미 포함되므로
    # 별도 summary_warn 을 중복 발행하지 않는다 (결정 1 중복 억제 일관성 유지).
    if run.summary_failed > 0 and not run.summary_aborted:
        texts.append(("summary_warn", _summary_warn_text(run)))

    id_prefix = f"{run.started_at.astimezone(dt.timezone.utc):%Y%m%dT%H%M%SZ}-{run.run_id[:24]}"
    notices = [
        {
            "id": f"{id_prefix}-{kind}",
            "kind": kind,
            "text": text,
            "created_at": _format_utc(now),
        }
        for kind, text in texts
    ]
    entry = {
        "run_id": run.run_id,
        "started_at": started_at,
        "status": run.outcome,
        "signature": signature,
        "failed_sections": failed_keys,
        "section_streaks": section_streaks,
        "zero_article_streaks": anomaly_report.next_zero_streaks,
        "streak": streak,
        "since": since,
    }
    return entry, notices


def prune(pending: list, now: dt.datetime) -> list:
    """보관 기간(7일) 초과 알림과 보관 개수(50개) 초과 오래된 알림을 제거합니다."""
    oldest = now - dt.timedelta(days=PENDING_MAX_AGE_DAYS)
    kept = []
    for notice in pending:
        ts = _parse_time(notice.get("created_at")) if isinstance(notice, dict) else None
        if ts is not None and ts >= oldest:
            kept.append(notice)
    return kept[-PENDING_MAX_COUNT:]


def deliver(pending: list, send, *, clock=time.monotonic) -> int:
    """
    오래된 알림부터 전송하고 성공 건수를 반환합니다 (pending 목록은 직접 변경하지 않음).
    전송 실패 시 즉시 중단하며, DELIVER_BUDGET_SECONDS 를 초과하면 다음 전송을 시작하지 않습니다.
    """
    started = clock()
    for sent, notice in enumerate(pending):
        left = len(pending) - sent
        if clock() - started >= DELIVER_BUDGET_SECONDS:
            logger.warning(f"[수집 알림] 전달 시간 한도({DELIVER_BUDGET_SECONDS}초)를 넘어 멈춥니다 (남은 알림 {left}건)")
            return sent
        try:
            send(notice["text"])
        except Exception as exc:
            cause = str(exc) if isinstance(exc, NotifyError) else type(exc).__name__
            logger.warning(f"[수집 알림] 전송 실패 ({cause}), 남은 알림 {left}건")
            return sent
    return len(pending)


# ============================================================
# Mattermost 수신 웹훅 전송
# ============================================================

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """3xx 리다이렉트를 따라가지 않고 HTTPError 로 처리합니다."""

    def redirect_request(self, *args, **kwargs):
        return None


def send_to_mattermost(url: str, text: str, timeout: float = SEND_TIMEOUT_SECONDS) -> None:
    """Mattermost 수신 웹훅으로 메시지 1건을 전송합니다. 실패 시 URL 없는 NotifyError 를 올립니다."""
    if not isinstance(url, str) or not url.startswith(("https://", "http://")):
        raise NotifyError("InvalidWebhookURL")
    try:
        body = json.dumps({"text": text}, ensure_ascii=False).encode("utf-8", "backslashreplace")
        request = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=timeout):
            return
    except urllib.error.HTTPError as exc:
        exc.close()
        failure = f"HTTP {exc.code}"
    except Exception as exc:
        failure = type(exc).__name__
    raise NotifyError(failure) from None


def make_sender(url: str):
    """웹훅 주소를 클로저에 숨긴 전송 함수 send(text) 를 반환합니다 (repr 노출 방지)."""
    def send(text: str) -> None:
        send_to_mattermost(url, text)
    return send


# ============================================================
# GCS 상태 파일 저장소 (generation 조건부 쓰기)
# ============================================================

class AlertStateStore:
    """GCS 상태 파일(batch_state/tech_news_crawler.json)을 읽고 generation 조건으로 저장합니다."""

    def __init__(self, bucket=None, client=None, blob_name: str = STATE_BLOB):
        self._bucket = bucket
        self._client = client
        self._blob_name = blob_name

    def _get_blob(self):
        if self._bucket is not None:
            return self._bucket.blob(self._blob_name)
        if self._client is None:
            from google.cloud import storage
            self._client = storage.Client()
        return self._client.bucket(STATE_BUCKET).blob(self._blob_name)

    @staticmethod
    def _request_limits() -> dict:
        from google.cloud.storage.retry import DEFAULT_RETRY
        return {
            "timeout": STATE_REQUEST_TIMEOUT,
            "retry": DEFAULT_RETRY.with_timeout(STATE_RETRY_DEADLINE_SECONDS),
        }

    def load(self) -> tuple[dict, int]:
        """
        상태 파일을 읽고 (state, generation) 을 반환합니다.
        파일이 없으면 (empty_state(), 0), JSON 손상·버전 불일치면 WARNING 후 (empty_state(), generation).
        그 밖의 GCS 오류는 호출자로 올립니다.
        """
        from google.api_core.exceptions import NotFound

        blob = self._get_blob()
        try:
            raw = blob.download_as_bytes(**self._request_limits())
        except NotFound:
            return empty_state(), 0

        generation = int(blob.generation)
        problem = None
        try:
            state = json.loads(raw)
        except ValueError as exc:
            problem = type(exc).__name__
        else:
            if not isinstance(state, dict):
                problem = "최상위가 사전이 아님"
            elif state.get("version") != STATE_VERSION:
                problem = "알 수 없는 version"
        if problem:
            logger.warning(f"[수집 알림] 상태 파일 내용이 올바르지 않아 새 상태로 시작합니다 ({problem})")
            return empty_state(), generation
        return state, generation

    def save(self, state: dict, generation: int) -> None:
        """현재 generation 이 일치할 때만 저장합니다 (0 은 파일이 없을 때만 생성). 불일치 시 StateConflict."""
        from google.api_core.exceptions import PreconditionFailed

        content = json.dumps(state, ensure_ascii=False, indent=2).encode("utf-8", "backslashreplace")
        try:
            self._get_blob().upload_from_string(
                content,
                content_type="application/json",
                if_generation_match=generation,
                **self._request_limits(),
            )
        except PreconditionFailed:
            raise StateConflict(f"generation {generation}") from None


# ============================================================
# 전체 알림 처리 흐름
# ============================================================

@dataclass(frozen=True)
class FinishResult:
    """알림 처리 1회 결과."""

    result: str    # sent | stored | none | failed
    notices: int
    sent: int
    pending: int
    state: str     # saved | unchanged | failed


def _is_notice(item) -> bool:
    return (
        isinstance(item, dict)
        and isinstance(item.get("id"), str)
        and isinstance(item.get("text"), str)
        and _parse_time(item.get("created_at")) is not None
    )


def _usable_state(state: dict) -> dict:
    pending = state.get("pending")
    last_run = state.get("last_run")
    notices = [item for item in pending if _is_notice(item)] if isinstance(pending, list) else []
    if notices != pending or (last_run is not None and not isinstance(last_run, dict)):
        logger.warning("[수집 알림] 상태 파일에서 형식이 손상된 항목을 정리합니다.")
    return {
        "version": STATE_VERSION,
        "last_run": last_run if isinstance(last_run, dict) else None,
        "pending": notices,
    }


def _normalize_last_run_for_compare(record: dict) -> dict:
    normalized = dict(record)
    normalized["started_at"] = None
    normalized["run_id"] = None
    normalized.setdefault("zero_article_streaks", {})
    return normalized


def _is_changed(before: dict, after: dict) -> bool:
    """연속 정상 실행에서 시작 시각·실행 ID 만 달라진 경우에는 불필요한 GCS 쓰기를 생략합니다."""
    if before.get("pending") != after["pending"]:
        return True
    last = before.get("last_run")
    entry = after["last_run"]
    if not isinstance(last, dict):
        return True
    return _normalize_last_run_for_compare(last) != _normalize_last_run_for_compare(entry)


def _merge(latest: dict, entry: dict, sent_ids: set[str], unsent: list[dict], now: dt.datetime) -> dict:
    """저장 충돌 시 최신 상태에 이번 실행의 변경 사항만 병합합니다."""
    latest = _usable_state(latest)
    pending = [notice for notice in latest["pending"] if notice["id"] not in sent_ids]
    known_ids = {notice["id"] for notice in pending}
    pending.extend(notice for notice in unsent if notice["id"] not in known_ids)
    pending.sort(key=lambda notice: _parse_time(notice["created_at"]))
    return {
        "version": STATE_VERSION,
        "last_run": entry,
        "pending": prune(pending, now),
    }


def _save(store: AlertStateStore, state: dict, generation: int, merge, out_of_time) -> dict | None:
    """상태를 저장합니다. StateConflict 시 1회만 재읽기·병합 후 다시 저장합니다."""
    if out_of_time("상태 쓰기"):
        return None
    try:
        try:
            store.save(state, generation)
            return state
        except StateConflict:
            if out_of_time("상태 다시 쓰기"):
                return None
        latest, generation = store.load()
        state = merge(latest)
        if out_of_time("상태 다시 쓰기"):
            return None
        store.save(state, generation)
        return state
    except Exception as exc:
        logger.warning(f"[수집 알림] 상태 파일을 저장하지 못했습니다 ({type(exc).__name__})")
        return None


def _finish(
    store: AlertStateStore,
    run: NewsBatchRun,
    send,
    now: dt.datetime,
    clock,
    *,
    taken_over=None,
    webhook_url: str = "",
    anomaly_config: CrawlAnomalyConfig | None = None,
) -> FinishResult:
    started = clock()

    def out_of_time(next_step: str) -> bool:
        if clock() - started < TOTAL_BUDGET_SECONDS:
            return False
        logger.warning(f"[수집 알림] 전체 시간 한도({TOTAL_BUDGET_SECONDS}초)를 넘어 {next_step}부터 건너뜁니다.")
        return True

    generation = None
    try:
        loaded, generation = store.load()
    except Exception as exc:
        logger.warning(
            f"[수집 알림] 상태 파일을 읽지 못해 이번 알림만 즉시 전송하고 저장하지 않습니다 ({type(exc).__name__})"
        )
        loaded = empty_state()

    state = _usable_state(loaded)
    entry, notices = record_run(
        state,
        run,
        now=now,
        taken_over=taken_over,
        first_run=generation == 0,
        webhook_url=webhook_url,
        anomaly_config=anomaly_config,
    )
    pending = prune(state["pending"] + notices, now)
    dropped = len(state["pending"]) + len(notices) - len(pending)
    if dropped:
        logger.warning(f"[수집 알림] 보관 한도를 넘은 오래된 알림 {dropped}건을 버렸습니다.")

    sent = 0
    if pending:
        if out_of_time("전송"):
            return FinishResult("failed", len(notices), 0, len(pending), "failed")
        sent = deliver(pending, send, clock=clock)
    sent_ids = {notice["id"] for notice in pending[:sent]}
    remaining = pending[sent:]

    if generation is None:
        return FinishResult("failed", len(notices), sent, len(remaining), "failed")

    next_state = {"version": STATE_VERSION, "last_run": entry, "pending": remaining}
    state_result = "unchanged"
    if _is_changed(loaded, next_state):
        def merge(latest):
            unsent = [notice for notice in notices if notice["id"] not in sent_ids]
            return _merge(latest, entry, sent_ids, unsent, now)

        saved = _save(store, next_state, generation, merge, out_of_time)
        if saved is None:
            return FinishResult("failed", len(notices), sent, len(remaining), "failed")
        next_state, state_result = saved, "saved"

    left = len(next_state["pending"])
    result_code = "stored" if left else ("sent" if sent else "none")
    return FinishResult(result_code, len(notices), sent, left, state_result)


def finish_batch_run(
    store: AlertStateStore,
    run: NewsBatchRun,
    *,
    send,
    now: dt.datetime | None = None,
    clock=time.monotonic,
    taken_over=None,
    webhook_url: str = "",
    anomaly_config: CrawlAnomalyConfig | None = None,
) -> FinishResult:
    """
    배치 종료 시 알림을 생성·정리·전송·저장합니다. 어떤 예외도 밖으로 올리지 않습니다.
    """
    active_now = now if now is not None else _utc_now()
    try:
        active_anomaly_config = anomaly_config if anomaly_config is not None else load_crawl_anomaly_config()
        result = _finish(
            store,
            run,
            send,
            active_now,
            clock,
            taken_over=taken_over,
            webhook_url=webhook_url,
            anomaly_config=active_anomaly_config,
        )
    except (Exception, SystemExit) as exc:
        logger.warning(f"[수집 알림] 처리 실패 ({type(exc).__name__})")
        return FinishResult("failed", 0, 0, 0, "failed")

    logger.info(
        f"[수집 알림] run_id={run.run_id} outcome={run.outcome} notices={result.notices} "
        f"sent={result.sent} pending={result.pending} state={result.state}"
    )
    return result


def send_now(run: NewsBatchRun, send) -> bool:
    """
    실행 잠금을 얻지 못해 상태 파일을 안전하게 쓸 수 없을 때 이번 실패 알림만 즉시 전송합니다.
    예외를 올리지 않으며, 전송 성공 시 True 를 반환합니다.
    """
    if send is None:
        return False
    try:
        send(_failed_text(run))
        logger.info("[수집 알림] 잠금 미획득 실패 알림을 즉시 전송했습니다.")
        return True
    except Exception as exc:
        cause = str(exc) if isinstance(exc, NotifyError) else type(exc).__name__
        logger.warning(f"[수집 알림] 즉시 전송 실패 ({cause})")
        return False


def notify_batch_run(
    run_id: str,
    started_at: dt.datetime,
    outcome_obj,
    *,
    attempt: int = 0,
    taken_over=None,
    env=None,
    bucket=None,
    store: AlertStateStore | None = None,
    send=None,
    now=None,
    clock=time.monotonic,
    anomaly_config: CrawlAnomalyConfig | None = None,
) -> FinishResult | None:
    """
    news_crawler_run.py 배치 종료 시 호출하는 최상위 알림 진입점.
    MATTERMOST_WEBHOOK_URL 이 없고 send 도 주입되지 않았으면 상태 파일 접근·로그 없이 None 을 반환합니다.
    """
    active_env = os.environ if env is None else env
    webhook_url = (active_env.get(WEBHOOK_ENV) or "").strip()
    if not webhook_url and send is None:
        return None

    active_send = send if send is not None else make_sender(webhook_url)
    active_store = store if store is not None else AlertStateStore(bucket=bucket)
    active_now = now() if callable(now) else (now if now is not None else _utc_now())
    active_anomaly_config = (
        anomaly_config if anomaly_config is not None else load_crawl_anomaly_config(active_env)
    )

    run = describe_run(
        run_id,
        started_at,
        outcome_obj,
        attempt=attempt,
        webhook_url=webhook_url,
    )
    return finish_batch_run(
        active_store,
        run,
        send=active_send,
        now=active_now,
        clock=clock,
        taken_over=taken_over,
        webhook_url=webhook_url,
        anomaly_config=active_anomaly_config,
    )
