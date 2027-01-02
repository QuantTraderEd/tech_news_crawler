"""
뉴스 크롤러 3종(ZDNet·디일렉·ETNews)이 함께 쓰는 요청·파싱 도우미.

requests, time, random 은 모듈로 import 하고 requests.get(...), time.sleep(...), random.uniform(...) 형태로 부른다.
크롤러 테스트가 바꿔 끼우는 대역(<크롤러 모듈>.requests.get, <크롤러 모듈>.time.sleep)이 여기에도 그대로 듣게 하기 위해서다.
"""
import os
import re
import sys
import json
import time
import random
import logging
import datetime as dt
import tempfile
from dataclasses import dataclass

import requests
from bs4 import Comment, NavigableString

# 로깅 설정
logger = logging.getLogger(__file__)
formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(filename)s %(lineno)d: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger.setLevel(logging.INFO)
stream_log = logging.StreamHandler(sys.stdout)
stream_log.setFormatter(formatter)
logger.addHandler(stream_log)

# User-Agent 설정. 모바일 User-Agent 에는 사이트가 다른 구조의 화면을 주므로 데스크톱만 쓴다.
UA_PLATFORMS = ("desktop",)
# fake_useragent 의 데스크톱 목록에도 모바일 화면을 받는 값이 섞여 있어 한 번 더 거른다.
MOBILE_UA_PATTERN = re.compile(r"Mobile|Android|iPhone|iPad|iPod|Tablet")
# User-Agent 를 뽑는 최대 횟수. 모두 모바일 표지에 걸리면 FALLBACK_USER_AGENT 를 쓴다.
MAX_UA_DRAWS = 5
FALLBACK_USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                       "(KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36")

# HTTP 요청 설정
REQUEST_TIMEOUT_SEC = 10
# 재시도 대상 오류의 최대 시도 횟수 (첫 시도 포함)
MAX_REQUEST_ATTEMPTS = 3
# 재시도 대기 시간(초). 시도마다 2배씩 늘어난다 (2초, 4초, ...)
RETRY_BACKOFF_SEC = 2
# 타임아웃·연결 오류와 함께 재시도하는 HTTP 상태 코드
RETRY_STATUS_CODES = (429, 500, 502, 503, 504)
# 재시도까지 한 요청이 이만큼 이어서 실패하면 그 크롤러의 기사 요청을 멈춘다.
MAX_CONSECUTIVE_FAILURES = 3

# 개발 VM 에서만 요청 하나를 보내기 직전에 쉬는 시간(초)의 범위. 이 안에서 무작위로 뽑는다.
# 개발 VM 의 Cloud NAT 는 같은 목적지로 120초 안에 새 접속을 64개까지만 열어 준다.
# 요청 하나에 접속을 1개 여는 ZDNet 은 3초 이상 띄우면 이 한도에 걸리지 않는다. ETNews 는 www 로 넘어가는 리다이렉트 때문에
# 접속을 2개 열지만, 기사 뒤의 1~3초 대기가 더해져 실제 확인(2026-12-28)에서 125초 구간의 새 접속이 최대 46개였다.
DEV_VM_REQUEST_DELAY_RANGE_SEC = (3.0, 5.0)
# 요청 대기를 켜고 끄는 환경 변수: auto(기본, 개발 VM 이면 켜짐), on, off
REQUEST_DELAY_ENV = "NEWS_CRAWLER_REQUEST_DELAY"
# GCE VM 인지 보는 파일과 값
GCE_PRODUCT_NAME_FILE = "/sys/class/dmi/id/product_name"
GCE_PRODUCT_NAME = "Google Compute Engine"
# Cloud Run 이 서비스와 작업에 넣어 주는 환경 변수. 하나라도 값이 있으면 운영으로 본다.
CLOUD_RUN_ENVS = ("K_SERVICE", "CLOUD_RUN_JOB")

# 글을 나눌 때 줄이 바뀌는 자리로 보는 태그
BLOCK_TAGS = {'p', 'div', 'blockquote', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'li', 'ul', 'ol',
              'table', 'tr', 'td', 'th', 'section', 'article', 'dl', 'dt', 'dd', 'pre', 'br', 'hr'}

# 크롤러(news_crawler_*.py)의 fetch_article_content() / fetch_article_detail() 이 본문을 받지 못했을 때
# 본문 대신 돌려주는 실패 문구. 접두어 뒤에는 예외 메시지가 붙는다.
CONTENT_FAILURE_TEXTS = (
    "타임아웃으로 기사 내용을 찾을 수 없습니다.",
    "요청 오류로 기사 내용을 찾을 수 없습니다.",
    "기사 내용을 찾을 수 없습니다.",
    "Content not found.",
    "Content not found. (request fail!!)",
)
CONTENT_FAILURE_PREFIXES = ("네트워크 오류:", "파싱 오류:")

# 목록 수집 단계에서 포착하는 구조 이상·요청 실패 코드
LIST_ANOMALY_FETCH_FAILED = "list_fetch_failed"
LIST_ANOMALY_CONTAINER_MISSING = "list_container_missing"
LIST_ANOMALY_SECTION_MISMATCH = "section_mismatch"

# 기사 작성·수정 시각 정규화 기준 (naive 원천 시각은 국내 언론사 KST +09:00 으로 해석 후 UTC +00:00 으로 변환)
KST_OFFSET = dt.timezone(dt.timedelta(hours=9))
UTC_OFFSET = dt.timezone.utc
MIN_VALID_YEAR = 1990

# JSON-LD 에서 기사 노드로 우선 선택할 @type (소문자 비교)
ARTICLE_JSONLD_TYPES = frozenset({
    "newsarticle",
    "reportagenewsarticle",
    "article",
    "analysisnewsarticle",
    "opinionnewsarticle",
    "reviewnewsarticle",
})

# <meta> property/name 우선순위 (소문자 비교)
META_PUBLISHED_KEYS = (
    "article:published_time",
    "og:article:published_time",
    "dd:published_time",
    "parsely-pub-date",
    "pubdate",
)
META_MODIFIED_KEYS = (
    "article:modified_time",
    "og:article:modified_time",
    "og:updated_time",
    "dd:modified_time",
)

# ISO-8601 및 국내 언론사 날짜·시각 문자열 패턴 (반드시 시:분 HH:MM 포함; 일자 전용 문자열 제외)
_DATETIME_TEXT_PATTERN = re.compile(
    r"^(?P<year>\d{4})[.\-/](?P<month>\d{1,2})[.\-/](?P<day>\d{1,2})"
    r"[T\s]+(?P<hour>\d{1,2}):(?P<minute>\d{2})(?::(?P<second>\d{2})(?:\.\d+)?)?"
    r"(?:\s*(?P<tz>Z|z|[+-]\d{2}:?\d{2}))?$"
)
_JSONLD_TYPE_ATTR_RE = re.compile(r"application/ld\+json", re.IGNORECASE)
_JSONLD_DATE_PUBLISHED_RE = re.compile(r'"datePublished"\s*:\s*"([^"]*)"')
_JSONLD_DATE_MODIFIED_RE = re.compile(r'"dateModified"\s*:\s*"([^"]*)"')


def pick_desktop_user_agent(ua) -> str:
    """
    ua.random 에서 모바일 표지가 없는 User-Agent 를 골라 돌려줍니다.
    MAX_UA_DRAWS 번 모두 모바일 표지에 걸리면 FALLBACK_USER_AGENT 를 돌려줍니다.
    :param ua: fake_useragent.UserAgent 인스턴스
    """
    for _ in range(MAX_UA_DRAWS):
        user_agent = ua.random
        if not MOBILE_UA_PATTERN.search(user_agent):
            return user_agent
    return FALLBACK_USER_AGENT


def build_headers(user_agent: str) -> dict:
    """
    크롤러 공통 요청 헤더를 만듭니다.
    Accept-Encoding 은 넣지 않는다. requests 가 스스로 풀 수 있는 압축 방식만 넣게 하기 위해서다.
    """
    return {
        'User-Agent': user_agent,
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
        'Accept-Language': 'ko-KR,ko;q=0.8,en-US;q=0.5,en;q=0.3',
        'Connection': 'keep-alive',
        'Upgrade-Insecure-Requests': '1',
        'Cache-Control': 'no-cache',
        'Pragma': 'no-cache'
    }


def is_dev_vm() -> bool:
    """
    Cloud Run 이 아닌 GCE VM(개발 VM)에서 도는지 확인합니다. 환경 변수와 로컬 파일만 봅니다.
    Cloud Run 도 제품 이름이 GCE 로 보일 수 있어 Cloud Run 표지를 먼저 본다. 제품 이름을 읽지 못하면 False 입니다.
    """
    if any(os.environ.get(name) for name in CLOUD_RUN_ENVS):
        return False
    try:
        with open(GCE_PRODUCT_NAME_FILE, encoding='utf-8') as f:
            return GCE_PRODUCT_NAME in f.read()
    except (OSError, ValueError):   # ValueError: 글자로 풀 수 없는 값(UnicodeDecodeError)
        return False


def request_delay_enabled() -> bool:
    """
    환경 변수 NEWS_CRAWLER_REQUEST_DELAY 로 요청 대기를 켤지 정합니다. 부를 때 환경 변수를 읽습니다(import 할 때 읽지 않음).
    앞뒤 공백·대소문자는 무시합니다.
    - on -> True, off -> False
    - 없음·빈 값·auto -> is_dev_vm()
    - 그 밖 -> WARNING 을 남기고 auto 로 봅니다
    """
    value = os.environ.get(REQUEST_DELAY_ENV, "")
    normalized = value.strip().lower()
    if normalized == "on":
        return True
    if normalized == "off":
        return False
    if normalized not in ("", "auto"):
        logger.warning(f"{REQUEST_DELAY_ENV} 값 '{value}' 를 알 수 없어 auto(개발 VM 에서만 대기)로 봅니다.")
    return is_dev_vm()


def wait_before_request() -> float:
    """
    요청 대기가 켜져 있으면 DEV_VM_REQUEST_DELAY_RANGE_SEC 안에서 무작위로 뽑은 만큼 쉬고, 쉰 시간(초)을 돌려줍니다.
    꺼져 있으면 쉬지 않고 0.0 을 돌려줍니다.
    """
    if not request_delay_enabled():
        return 0.0
    delay = random.uniform(*DEV_VM_REQUEST_DELAY_RANGE_SEC)
    time.sleep(delay)
    return delay


def get_with_retry(url: str, headers: dict, timeout: int = REQUEST_TIMEOUT_SEC) -> requests.Response:
    """
    GET 요청을 보내고, 타임아웃·연결 오류나 RETRY_STATUS_CODES 응답이면 잠시 기다렸다가 같은 헤더로 다시 시도합니다.
    MAX_REQUEST_ATTEMPTS 번 모두 실패하면 마지막 예외를 그대로 던집니다(상태 코드로 실패했으면 HTTPError).
    그 밖의 HTTP 오류(403·404 등)는 재시도하지 않고 raise_for_status() 의 HTTPError 를 던집니다.
    """
    for attempt in range(1, MAX_REQUEST_ATTEMPTS + 1):
        is_last_attempt = attempt == MAX_REQUEST_ATTEMPTS
        try:
            response = requests.get(url, headers=headers, timeout=timeout)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            if is_last_attempt:
                logger.error(f"Request failed after {attempt} attempts for {url}: {e}")
                raise
            reason = e
        else:
            is_retry_status = response.status_code in RETRY_STATUS_CODES
            reason = f"HTTP {response.status_code}"
            if is_retry_status and is_last_attempt:
                logger.error(f"Request failed after {attempt} attempts for {url}: {reason}")
            if is_last_attempt or not is_retry_status:
                response.raise_for_status()
                return response

        delay = RETRY_BACKOFF_SEC * (2 ** (attempt - 1))
        logger.warning(f"Request attempt {attempt}/{MAX_REQUEST_ATTEMPTS} failed for {url}: {reason}. "
                       f"Retrying in {delay}s...")
        time.sleep(delay)


def is_retryable_failure(exc: Exception) -> bool:
    """get_with_retry() 가 재시도하는 종류의 실패(타임아웃·연결 오류·RETRY_STATUS_CODES 응답)인지 확인합니다."""
    if isinstance(exc, (requests.exceptions.Timeout, requests.exceptions.ConnectionError)):
        return True
    if isinstance(exc, requests.exceptions.HTTPError):
        # Response 는 4xx/5xx 일 때 거짓으로 평가되므로 None 인지로 확인한다.
        return exc.response is not None and exc.response.status_code in RETRY_STATUS_CODES
    return False


def extract_block_texts(container) -> list[str]:
    """
    블록 요소의 경계와 <br> 에서 줄을 나눠 글을 한 번씩만 돌려줍니다.
    감싼 div 안에 p 가 있어도 문단은 한 번만 나옵니다. script 같은 불필요한 요소는 부르는 쪽에서 먼저 지웁니다.
    """
    lines, buf = [], []

    def flush():
        text = re.sub(r'\s+', ' ', ''.join(buf).replace('\xa0', ' ')).strip()
        buf.clear()
        if text:
            lines.append(text)

    def walk(node):
        for child in node.children:
            if isinstance(child, Comment):
                continue
            if isinstance(child, NavigableString):
                buf.append(str(child))
            elif child.name in BLOCK_TAGS:
                flush()
                walk(child)
                flush()
            else:
                walk(child)

    walk(container)
    flush()
    return lines


def dedupe_by_url(articles: list[dict]) -> list[dict]:
    """url 이 같은 항목은 먼저 나온 것만 남기고 순서를 지킵니다. url 이 없거나 빈 항목은 그대로 둡니다."""
    seen_urls = set()
    unique_articles = []
    for article in articles:
        url = article.get('url')
        if url:
            if url in seen_urls:
                continue
            seen_urls.add(url)
        unique_articles.append(article)
    return unique_articles


def strip_reporter_suffix(text: str) -> str:
    """
    기자 이름의 앞뒤 공백과 끝의 직함을 뗍니다. 빈 값은 "" 입니다.
    끝 낱말이 "기자" 로 끝나면 통째로 떼고("문슬예 기자", "이수환 전문기자" -> 이름만),
    낱말이 하나뿐이면 끝의 "기자" 만 뗀다("김윤희기자" -> "김윤희").
    공동 기사의 "외 N명" 은 먼저 뗀다("김동원 기자 외 1명" -> "김동원").
    """
    text = re.sub(r'\s*외\s*\d+명$', '', (text or "").strip())
    if not text.endswith("기자"):
        return text
    words = text.rsplit(maxsplit=1)
    return words[0] if len(words) > 1 else text.removesuffix("기자")


@dataclass(frozen=True)
class ArticleTimestamps:
    """기사 상세·목록 페이지에서 추출한 정규화 UTC ISO-8601 시각 쌍."""

    published_at: str | None = None
    modified_at: str | None = None


@dataclass(frozen=True)
class ArticleDetail:
    """상세 페이지 1회 요청에서 추출한 본문 및 시각 메타데이터."""

    content: str
    published_at: str | None = None
    modified_at: str | None = None


def format_utc_iso(value: dt.datetime | None) -> str | None:
    """
    datetime 객체를 ISO-8601 UTC 초 단위 문자열('YYYY-MM-DDTHH:MM:SS+00:00')로 변환합니다.
    None 이거나 연도가 MIN_VALID_YEAR(1990) 미만(예: 파싱 실패 기준값 1970-01-01)이면 None 을 돌려줍니다.
    naive datetime 은 국내 언론사 기준 KST(+09:00)로 간주한 뒤 UTC(+00:00)로 변환합니다.
    """
    if not isinstance(value, dt.datetime):
        return None
    if value.year < MIN_VALID_YEAR:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        localized = value.replace(tzinfo=KST_OFFSET)
    else:
        localized = value
    utc_dt = localized.astimezone(UTC_OFFSET)
    if utc_dt.year < MIN_VALID_YEAR:
        return None
    return utc_dt.isoformat(timespec="seconds")


def format_utc_date(value: dt.datetime | None) -> str | None:
    """
    datetime 객체를 UTC 기준 일자 문자열('YYYY-MM-DD')로 변환합니다.
    naive datetime 은 KST(+09:00)로 간주한 뒤 UTC 일자를 계산합니다.
    """
    utc_iso = format_utc_iso(value)
    return utc_iso[:10] if utc_iso is not None else None


def parse_iso_datetime_utc(raw: str | None) -> str | None:
    """
    ISO-8601 또는 국내 언론사 날짜·시각 문자열을 UTC 초 단위 ISO-8601('YYYY-MM-DDTHH:MM:SS+00:00')로 정규화합니다.
    - '2026-12-23T17:09:05+09:00', '2026-12-23T08:09:05Z', '2026-12-23 17:09:05',
      '2026.12.24 12:53', '2026/12/07 21:44' 등을 지원합니다.
    - 타임존 오프셋이 없는 문자열은 KST(+09:00)로 해석해 UTC(+00:00)로 변환합니다.
    - 시간(HH:MM)이 없는 일자 전용 문자열('2026-12-23' 등), 빈 문자열, 파싱 불가 문자열,
      연도 < MIN_VALID_YEAR 는 None 을 돌려줍니다.
    """
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    match = _DATETIME_TEXT_PATTERN.match(text)
    if not match:
        return None

    year = int(match.group("year"))
    month = int(match.group("month"))
    day = int(match.group("day"))
    hour = int(match.group("hour"))
    minute = int(match.group("minute"))
    second = int(match.group("second") or 0)
    tz_raw = match.group("tz")

    if tz_raw is None:
        tzinfo = KST_OFFSET
    elif tz_raw in ("Z", "z"):
        tzinfo = UTC_OFFSET
    else:
        sign = 1 if tz_raw[0] == "+" else -1
        tz_digits = tz_raw[1:].replace(":", "")
        tz_hour = int(tz_digits[:2])
        tz_minute = int(tz_digits[2:4])
        if tz_hour > 23 or tz_minute > 59:
            return None
        tzinfo = dt.timezone(dt.timedelta(hours=sign * tz_hour, minutes=sign * tz_minute))

    try:
        parsed = dt.datetime(year, month, day, hour, minute, second, tzinfo=tzinfo)
    except ValueError:
        return None
    return format_utc_iso(parsed)


def _is_article_jsonld_node(node: dict) -> bool:
    """JSON-LD 객체의 @type 이 기사 계열(NewsArticle 등)인지 판별합니다."""
    raw_type = node.get("@type")
    if isinstance(raw_type, str):
        return raw_type.strip().lower() in ARTICLE_JSONLD_TYPES
    if isinstance(raw_type, list):
        return any(isinstance(t, str) and t.strip().lower() in ARTICLE_JSONLD_TYPES for t in raw_type)
    return False


def _iter_jsonld_dicts(payload):
    """단일 dict, 최상위 list, @graph 배열을 재귀 순회해 모든 dict 노드를 방출합니다."""
    if isinstance(payload, dict):
        yield payload
        graph = payload.get("@graph")
        if isinstance(graph, list):
            for item in graph:
                yield from _iter_jsonld_dicts(item)
    elif isinstance(payload, list):
        for item in payload:
            yield from _iter_jsonld_dicts(item)


def extract_jsonld_timestamps(soup) -> ArticleTimestamps:
    """
    HTML 의 <script type="application/ld+json"> 블록에서 datePublished 와 dateModified 를 추출합니다.
    @type 이 기사 계열(NewsArticle 등)인 노드를 우선하며, CMS 이스케이프 오류로 json.loads 가
    실패한 블록은 정규식 폴백으로 datePublished/dateModified 를 안전하게 추출합니다.
    """
    if soup is None:
        return ArticleTimestamps()

    article_nodes: list[dict] = []
    other_nodes: list[dict] = []
    fallback_texts: list[str] = []

    for script in soup.find_all("script", attrs={"type": _JSONLD_TYPE_ATTR_RE}):
        raw_text = (script.string or script.get_text() or "").strip()
        if not raw_text:
            continue
        try:
            payload = json.loads(raw_text, strict=False)
        except (ValueError, TypeError):
            fallback_texts.append(raw_text)
            continue
        for node in _iter_jsonld_dicts(payload):
            if "datePublished" not in node and "dateModified" not in node:
                continue
            if _is_article_jsonld_node(node):
                article_nodes.append(node)
            else:
                other_nodes.append(node)

    published_at: str | None = None
    modified_at: str | None = None

    for node in article_nodes + other_nodes:
        if published_at is None:
            published_at = parse_iso_datetime_utc(node.get("datePublished"))
        if modified_at is None:
            modified_at = parse_iso_datetime_utc(node.get("dateModified"))
        if published_at is not None and modified_at is not None:
            break

    if published_at is None or modified_at is None:
        for raw_text in fallback_texts:
            if published_at is None:
                m_pub = _JSONLD_DATE_PUBLISHED_RE.search(raw_text)
                if m_pub:
                    published_at = parse_iso_datetime_utc(m_pub.group(1))
            if modified_at is None:
                m_mod = _JSONLD_DATE_MODIFIED_RE.search(raw_text)
                if m_mod:
                    modified_at = parse_iso_datetime_utc(m_mod.group(1))
            if published_at is not None and modified_at is not None:
                break

    return ArticleTimestamps(published_at=published_at, modified_at=modified_at)


def extract_meta_timestamps(soup) -> ArticleTimestamps:
    """
    HTML <meta> 태그(property/name 대소문자 무시)에서 작성·수정 시각을 우선순위대로 추출합니다.
    일자 전용 메타(예: DC.date.issued)는 제외합니다.
    """
    if soup is None:
        return ArticleTimestamps()

    meta_values: dict[str, list[str]] = {}
    for tag in soup.find_all("meta"):
        content = tag.get("content")
        if not isinstance(content, str) or not content.strip():
            continue
        for attr in ("property", "name"):
            key = tag.get(attr)
            if isinstance(key, str) and key.strip():
                meta_values.setdefault(key.strip().lower(), []).append(content)

    def _pick(keys: tuple[str, ...]) -> str | None:
        for key in keys:
            for value in meta_values.get(key, ()):
                normalized = parse_iso_datetime_utc(value)
                if normalized is not None:
                    return normalized
        return None

    return ArticleTimestamps(
        published_at=_pick(META_PUBLISHED_KEYS),
        modified_at=_pick(META_MODIFIED_KEYS),
    )


def extract_article_timestamps(
    soup,
    *,
    dom_published_at: str | None = None,
    dom_modified_at: str | None = None,
    fallback_published_at: str | None = None,
) -> ArticleTimestamps:
    """
    기사 작성 시각과 수정 시각을 필드별로 독립 결합합니다.
      - published_at: 1순위 JSON-LD -> 2순위 <meta> -> 3순위 DOM -> 4순위 목록 폴백
      - modified_at : 1순위 JSON-LD -> 2순위 <meta> -> 3순위 DOM -> None
    """
    jsonld = extract_jsonld_timestamps(soup)
    meta = extract_meta_timestamps(soup)

    published_at = (
        jsonld.published_at
        or meta.published_at
        or parse_iso_datetime_utc(dom_published_at)
        or parse_iso_datetime_utc(fallback_published_at)
    )
    modified_at = (
        jsonld.modified_at
        or meta.modified_at
        or parse_iso_datetime_utc(dom_modified_at)
    )
    return ArticleTimestamps(published_at=published_at, modified_at=modified_at)


def has_usable_content(content) -> bool:
    """
    기사 본문을 사용할 수 있으면 True 를 돌려줍니다.
    문자열이 아니거나, 비어 있거나, 크롤러의 수집 실패 문구이면 False 입니다.
    CONTENT_FAILURE_TEXTS 는 전체가 같을 때만 실패로 봅니다(본문 중간에 같은 문장이 있는 기사는 정상).
    """
    if not isinstance(content, str):
        return False
    text = content.strip()
    if not text or text in CONTENT_FAILURE_TEXTS:
        return False
    return not text.startswith(CONTENT_FAILURE_PREFIXES)


def count_content_issues(articles: list[dict]) -> tuple[int, int]:
    """
    기사 목록에서 (빈 본문 건수, 수집 실패 문구 건수)를 분리해 돌려줍니다.
    - empty_count: content 가 문자열이 아니거나 공백뿐인 기사 수 (예: 디일렉 회원 전용 기사)
    - failure_text_count: 비어 있지 않으나 has_usable_content() 가 False 인 수집 실패 문구 기사 수
    """
    empty_count = 0
    failure_text_count = 0
    for article in articles:
        raw = article.get("content")
        if not isinstance(raw, str) or not raw.strip():
            empty_count += 1
        elif not has_usable_content(raw):
            failure_text_count += 1
    return empty_count, failure_text_count


def extract_crawler_signals(crawler) -> tuple[bool, str]:
    """
    크롤러 인스턴스에서 (guard_blocked, list_anomaly) 이상 신호를 안전하게 추출합니다.
    단위 테스트의 MagicMock 대역이 truthy 속성을 돌려주더라도 실제 bool/str 값만 채택합니다.
    """
    raw_guard = getattr(crawler, "_guard", None)
    guard_blocked = bool(raw_guard.blocked) if isinstance(getattr(raw_guard, "blocked", None), bool) else False
    raw_anomaly = getattr(crawler, "last_list_anomaly", "")
    list_anomaly = raw_anomaly if isinstance(raw_anomaly, str) else ""
    return guard_blocked, list_anomaly


@dataclass(frozen=True)
class SectionCollectResult:
    """단일 섹션 크롤링 실행 결과를 호출자에게 전달하는 불변 결과 객체."""

    media: str
    section: str
    section_en: str
    file_name: str
    file_path: str
    article_count: int
    empty_content_count: int
    content_failure_count: int = 0
    guard_blocked: bool = False
    list_anomaly: str = ""

    @property
    def unusable_content_count(self) -> int:
        return self.empty_content_count + self.content_failure_count


def write_json_atomic(file_path: str, data, indent: int = 2) -> None:
    """
    JSON 데이터를 같은 디렉토리의 임시 파일에 먼저 쓴 뒤 os.replace() 로 원자적으로 교체합니다.
    저장 도중 예외가 발생해도 기존 파일이 잘리거나 깨지지 않도록 임시 파일을 정리하고 예외를 전파합니다.
    출력 상위 디렉토리가 없으면 자동으로 생성합니다.
    """
    abs_path = os.path.abspath(file_path)
    parent_dir = os.path.dirname(abs_path)
    os.makedirs(parent_dir, exist_ok=True)
    base_name = os.path.basename(abs_path)

    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=parent_dir,
            prefix=f".{base_name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = tmp_file.name
            json.dump(data, tmp_file, ensure_ascii=False, indent=indent)
            tmp_file.flush()
        os.replace(tmp_path, abs_path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def log_collect_summary(logger, file_name: str, articles: list[dict]) -> int:
    """
    크롤러가 파일 하나를 쓴 뒤 수집 결과를 한 줄로 남깁니다. 기간 내 기사가 0건이면 WARNING 입니다.
    운영 확인에서 이 문구를 찾으므로 세 크롤러가 모두 이 함수를 쓴다.
    :param logger: 부르는 크롤러의 로거
    :param file_name: 경로를 뺀 파일 이름 (예: thelec_semiconductor_articles.json)
    :return: 본문이 비어 있는 기사 건수
    """
    empty_count = sum(1 for article in articles if not (article.get('content') or '').strip())
    message = f"[수집 집계] {file_name}: 기간 내 기사 {len(articles)}건, 본문 빈 기사 {empty_count}건"
    if articles:
        logger.info(message)
    else:
        logger.warning(message)
    return empty_count


class FailureGuard:
    """
    요청 실패가 이어지는지 세는 연속 실패 차단 장치.
    실패가 limit 번 이어지면 blocked 가 True 가 되고, 그 뒤로는 성공이 들어와도 바뀌지 않는다.
    """

    def __init__(self, limit: int = MAX_CONSECUTIVE_FAILURES):
        self.limit = limit
        self.consecutive_failures = 0
        self.blocked = False

    def record(self, ok: bool) -> None:
        """요청 결과를 넣습니다. 성공이면 연속 실패 횟수가 0이 됩니다."""
        if ok:
            self.consecutive_failures = 0
            return
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.limit:
            self.blocked = True
