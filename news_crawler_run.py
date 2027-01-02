"""
국내 테크 뉴스(ZDNet·디일렉·ETNews 12개 섹션) 수집·GCS 업로드·Gemini 요약을 실행하는 통합 CLI 진입점.

Cloud Run Job(tech-news-crawler)의 기본 ENTRYPOINT 이자 로컬 수동 실행 도구입니다.
개별 서비스 모듈(src/services/news_crawler_*.py, news_summarizer.py, gcs_upload_json.py)의
단독 CLI 실행 호환성은 유지하면서, 배치 실행에 필요한 섹션별 부분 실패 격리, 임시 작업 폴더,
기준 일자(UTC) 검증, 요약 전용(--only-summary) 복구 모드를 한곳에서 제공합니다.

사용 예:
    python news_crawler_run.py                                      # UTC 오늘 12개 섹션 수집·업로드·요약
    python news_crawler_run.py --date 20261230                      # 지정 일자 전체 실행
    python news_crawler_run.py --media thelec --no-summary          # 디일렉만 재수집 (요약 제외)
    python news_crawler_run.py --date 20261230 --only-summary       # 요약 단계만 실행 (로컬은 --data-dir, 배치는 GCS)
    python news_crawler_run.py --only-summary --from-gcs            # 로컬에서도 GCS 기사 JSON 을 내려받아 요약
    python news_crawler_run.py --no-upload-gcs                      # 로컬 data/ 저장만 수행 (GCS 업로드 안 함)
    python news_crawler_run.py --dry-run                            # 실행 계획만 출력하고 외부 요청 없이 종료

배치 모드 판정:
    환경 변수 CLOUD_RUN_JOB 이 설정되었거나 NEWS_BATCH_MODE=1 이면 배치 모드로 동작합니다.
    - 배치 모드: GCS 실행 잠금(batch_state/tech_news_crawler.lock) 획득 -> 임시 작업 폴더 사용(종료 시 자동 삭제)
                 -> --only-summary 시 GCS 자동 다운로드 -> Mattermost 알림·상태 파일 기록 -> 잠금 해제.
                 인자 오류도 종료 코드 1 로 통일해 상위 알림이 처리할 수 있게 합니다.
    - 수동 모드: 잠금·알림 미사용, 기본 작업 폴더 data/ 유지, 인자 오류 시 종료 코드 2 반환.

종료 코드:
    0: 대상 섹션 수집·업로드와 요약 단계가 모두 정상 완료됨 (또는 --dry-run 완료, 다른 실행이 잠금을 쥐고 있어 건너뜀)
    1: 1개 이상 섹션 수집·업로드·다운로드 실패, 요약 단계 치명 오류, 잠금 획득 GCS 오류, 예기치 않은 예외 (배치 모드는 인자 오류 포함)
    2: 수동 실행 시 CLI 인자 오류
"""
import os
import sys
import time
import socket
import logging
import argparse
import datetime as dt
import tempfile
import contextlib
from dataclasses import field, dataclass

from src.services import (
    run_lock,
    batch_alert,
    gcs_upload_json,
    news_summarizer,
    gcs_download_json,
    news_crawler_zdnet,
    news_crawler_common,
    news_crawler_etnews,
    news_crawler_thelec,
)

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DATA_DIR = os.path.join(PROJECT_DIR, "data")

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

UTC = dt.timezone.utc
DATE_FORMAT = "%Y%m%d"

# GCS 저장 위치 (하류 tech_news_search 계약) 및 배치 상태 파일 (news_data/ 밖으로 격리)
GCS_BUCKET_NAME = "gcs-private-pjt-data"
GCS_BASE_PATH = "news_data"
LOCK_BLOB_NAME = run_lock.DEFAULT_LOCK_BLOB
STATE_BLOB_NAME = batch_alert.STATE_BLOB

# 실행 모드·작업 폴더·Cloud Run 환경 변수
BATCH_WORK_DIR_ENV = "BATCH_WORK_DIR"
CLOUD_RUN_JOB_ENV = "CLOUD_RUN_JOB"
NEWS_BATCH_MODE_ENV = "NEWS_BATCH_MODE"
ENV_EXECUTION = "CLOUD_RUN_EXECUTION"
ENV_TASK_ATTEMPT = "CLOUD_RUN_TASK_ATTEMPT"

# 로그·오류 요약에 담는 예외 메시지 최대 길이
ERROR_TEXT_MAX = 200

# 섹션 상태 코드
SAVED = "saved"      # 수집(및 업로드 옵션 켜짐 시 업로드) 성공, 기사 1건 이상
EMPTY = "empty"      # 수집(및 업로드) 성공, 기간 내 기사 0건
FAILED = "failed"    # 수집·업로드·다운로드 중 오류 발생

STATUS_LABELS = {SAVED: "저장", EMPTY: "기사 없음", FAILED: "실패"}


class UsageError(Exception):
    """CLI 실행 인자 또는 옵션 조합이 잘못되었을 때 발생합니다."""


# ============================================================
# 섹션 레지스트리 (news_summarizer.NEWS_SOURCE_LIST 순서와 1:1 일치)
# ============================================================

@dataclass(frozen=True)
class SectionSpec:
    """단일 수집 섹션 명세."""

    key: str         # news_summarizer.NEWS_SOURCE_LIST 키 (예: zdnet_semiconductor)
    media: str       # 매체 키 (zdnet | thelec | etnews)
    section: str     # 각 크롤러 main() 에 전달할 한국어 섹션명
    section_en: str  # 파일명 영문 섹션명

    @property
    def file_name(self) -> str:
        return f"{self.key}_articles.json"


SECTION_REGISTRY: tuple[SectionSpec, ...] = (
    SectionSpec("zdnet_semiconductor", "zdnet", "반도체", "semiconductor"),
    SectionSpec("zdnet_automotive", "zdnet", "자동차", "automotive"),
    SectionSpec("zdnet_battery", "zdnet", "배터리", "battery"),
    SectionSpec("zdnet_computing", "zdnet", "컴퓨팅", "computing"),
    SectionSpec("thelec_semiconductor", "thelec", "반도체", "semiconductor"),
    SectionSpec("thelec_battery", "thelec", "배터리", "battery"),
    SectionSpec("thelec_defense_energy", "thelec", "방산에너지", "defense_energy"),
    SectionSpec("thelec_materials_equipment", "thelec", "소재장비", "materials_equipment"),
    SectionSpec("thelec_display", "thelec", "디스플레이", "display"),
    SectionSpec("etnews_electronics", "etnews", "전자", "electronics"),
    SectionSpec("etnews_software", "etnews", "SW", "software"),
    SectionSpec("etnews_it", "etnews", "IT", "it"),
)

MEDIA_CHOICES: tuple[str, ...] = ("zdnet", "thelec", "etnews")
SECTION_BY_KEY: dict[str, SectionSpec] = {spec.key: spec for spec in SECTION_REGISTRY}
CRAWLER_MODULES = {
    "zdnet": news_crawler_zdnet,
    "thelec": news_crawler_thelec,
    "etnews": news_crawler_etnews,
}


# ============================================================
# 결과·실행 계획 자료구조
# ============================================================

@dataclass(frozen=True)
class ExecutionPlan:
    """인자 검증을 마친 뒤 확정된 실행 계획."""

    date: str
    sections: tuple[SectionSpec, ...]
    upload_gcs: bool
    run_summary: bool
    only_summary: bool
    download_from_gcs: bool
    data_dir: str | None
    batch_mode: bool
    dry_run: bool


@dataclass(frozen=True)
class ItemResult:
    """단일 섹션 수집·업로드·다운로드 결과."""

    section_key: str
    media: str
    section: str
    status: str
    article_count: int = 0
    empty_content_count: int = 0
    file_path: str = ""
    stage: str = ""    # 실패 단계 ("crawl" | "upload" | "download" | "")
    error: str = ""
    content_failure_count: int = 0
    guard_blocked: bool = False
    list_anomaly: str = ""

    @property
    def unusable_content_count(self) -> int:
        return self.empty_content_count + self.content_failure_count


@dataclass
class RunResult:
    """실행 1회의 섹션별 수집 결과와 뉴스 요약 결과를 함께 담는 집계 객체."""

    date: str
    only_summary: bool = False
    items: list[ItemResult] = field(default_factory=list)
    summary_result: news_summarizer.SummaryRunResult | None = None
    summary_error: str = ""
    download_result: gcs_download_json.NewsArticlesDownloadResult | None = None

    def count(self, status: str) -> int:
        return sum(1 for item in self.items if item.status == status)

    @property
    def failures(self) -> list[ItemResult]:
        return [item for item in self.items if item.status == FAILED]

    @property
    def succeeded_items(self) -> list[ItemResult]:
        return [item for item in self.items if item.status in (SAVED, EMPTY)]

    @property
    def total_articles(self) -> int:
        return sum(item.article_count for item in self.succeeded_items)

    @property
    def ok(self) -> bool:
        return not self.failures and not self.summary_error

    def summary_line(self) -> str:
        parts = [f"일자={self.date}"]
        if not self.only_summary:
            counts = ", ".join(f"{STATUS_LABELS[status]} {self.count(status)}" for status in STATUS_LABELS)
            parts.append(f"섹션 {len(self.items)}개({counts})")
            parts.append(f"기사 {self.total_articles}건")
        elif self.download_result is not None:
            parts.append(
                f"GCS 내려받기(성공 {len(self.download_result.downloaded_sources)}, "
                f"누락 {len(self.download_result.missing_sources)}, "
                f"실패 {len(self.download_result.failed_sources)})"
            )
        if self.summary_result is not None:
            c = self.summary_result.counts
            if self.summary_result.aborted:
                parts.append(
                    f"요약 조기 중단({self.summary_result.abort_reason_code}: "
                    f"재사용 {c['reused']}, 신규 {c['summarized']}, 실패 {c['failed']}, "
                    f"미요약 {c['aborted']}, 건너뜀 {c['no_content']})"
                )
            else:
                parts.append(
                    f"요약(재사용 {c['reused']}, 신규 {c['summarized']}, 실패 {c['failed']}, "
                    f"건너뜀 {c['no_content']})"
                )
        elif self.summary_error:
            parts.append(f"요약 실패({self.summary_error})")
        return "[배치 요약] " + " | ".join(parts)


@dataclass(frozen=True)
class RunOutcome:
    """최종 종료 코드와 실행 결과. 실행 시작 전 인자·환경 오류면 result 는 None."""

    exit_code: int
    result: RunResult | None = None
    error: str = ""


# ============================================================
# 공통 유틸리티 (날짜·모드·작업 폴더·안전 문자열)
# ============================================================

def _safe_text(text: str, max_len: int | None = None) -> str:
    """UTF-8 로 인코딩할 수 없는 짝 없는 서로게이트를 역슬래시 표기로 치환해 로그·알림 깨짐을 막습니다."""
    safe = text.encode("utf-8", "backslashreplace").decode("utf-8")
    if max_len is not None:
        return safe[:max_len]
    return safe


def _format_error(exc: Exception) -> str:
    return _safe_text(f"{type(exc).__name__}: {exc}", max_len=ERROR_TEXT_MAX)


def utc_today(now: dt.datetime | None = None) -> str:
    """UTC 기준 오늘 일자(YYYYMMDD)를 돌려줍니다."""
    current = now if now is not None else dt.datetime.now(UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    else:
        current = current.astimezone(UTC)
    return current.strftime(DATE_FORMAT)


def parse_date(value: str) -> str:
    """YYYYMMDD 문자열 형식을 검증하고 정규화된 문자열을 돌려줍니다."""
    message = f"날짜 형식이 잘못되었습니다: '{value}'. YYYYMMDD 형식으로 입력해주세요. (예: 20261230)"
    if not (isinstance(value, str) and len(value) == 8 and value.isdigit()):
        raise UsageError(message)
    try:
        dt.datetime.strptime(value, DATE_FORMAT)
    except ValueError:
        raise UsageError(message) from None
    return value


def resolve_target_date(
    date_opt: str | None = None,
    positional_date: str | None = None,
    now: dt.datetime | None = None,
) -> str:
    """--date/-d 와 위치 인자 일자를 검증해 기준 일자(YYYYMMDD)를 정합니다. 둘 다 없으면 UTC 오늘입니다."""
    if date_opt and positional_date:
        raise UsageError("--date(-d) 와 위치 인자 일자를 동시에 지정할 수 없습니다.")
    raw = date_opt or positional_date
    if raw is None:
        return utc_today(now)
    return parse_date(raw)


def resolve_sections(
    media: list[str] | None = None,
    sections: list[str] | None = None,
) -> tuple[SectionSpec, ...]:
    """
    --media 와 --sections 조건에 맞는 섹션 목록을 SECTION_REGISTRY 순서로 돌려줍니다.
    둘 다 지정하지 않으면 12개 전체 섹션입니다.
    """
    selected = list(SECTION_REGISTRY)

    if media:
        normalized_media = [m.strip().lower() for m in media]
        unknown_media = [m for m in normalized_media if m not in MEDIA_CHOICES]
        if unknown_media:
            raise UsageError(f"지원하지 않는 매체입니다: {unknown_media}. 가능한 매체: {list(MEDIA_CHOICES)}")
        media_set = set(normalized_media)
        selected = [spec for spec in selected if spec.media in media_set]

    if sections:
        normalized_sections = [s.strip().lower() for s in sections]
        unknown_sections = [s for s in normalized_sections if s not in SECTION_BY_KEY]
        if unknown_sections:
            raise UsageError(
                f"지원하지 않는 섹션입니다: {unknown_sections}. 가능한 섹션: {list(SECTION_BY_KEY.keys())}"
            )
        section_set = set(normalized_sections)
        selected = [spec for spec in selected if spec.key in section_set]

    if not selected:
        raise UsageError("--media 와 --sections 조건에 동시에 해당하는 섹션이 없습니다.")

    return tuple(selected)


def is_batch_mode(env=None) -> bool:
    """CLOUD_RUN_JOB 이 존재하거나 NEWS_BATCH_MODE 가 활성 값(1/true/yes/on)이면 배치 모드로 판정합니다."""
    active_env = os.environ if env is None else env
    if (active_env.get(CLOUD_RUN_JOB_ENV) or "").strip():
        return True
    return (active_env.get(NEWS_BATCH_MODE_ENV) or "").strip().lower() in ("1", "true", "yes", "on")


def batch_run_id(env=None) -> tuple[str, int]:
    """(실행 ID, 재시도 번호). Cloud Run 실행 이름을 쓰고, 없으면 호스트명과 PID 로 만듭니다."""
    active_env = os.environ if env is None else env
    run_id = (active_env.get(ENV_EXECUTION) or "").strip() or f"local-{socket.gethostname()}-{os.getpid()}"
    try:
        attempt = int(active_env.get(ENV_TASK_ATTEMPT) or 0)
    except ValueError:
        attempt = 0
    return run_id, attempt


def _resolve_fixed_work_dir(data_dir: str | None = None, *, batch_mode: bool = False, env=None) -> tuple[str | None, str]:
    """
    작업 폴더 결정 우선순위:
      1. CLI --data-dir 명시 지정 -> 해당 폴더 (종료 후 유지)
      2. 환경 변수 BATCH_WORK_DIR -> 프로젝트 루트 기준 경로 (종료 후 유지)
      3. 배치 모드 -> None (임시 폴더 생성, 종료 시 자동 삭제)
      4. 수동 모드 -> 기본 data/ 폴더 (종료 후 유지)
    :return: (고정 경로 또는 None, 출처 설명)
    """
    if data_dir is not None and data_dir.strip():
        return os.path.abspath(data_dir.strip()), "--data-dir 지정"

    active_env = os.environ if env is None else env
    env_dir = (active_env.get(BATCH_WORK_DIR_ENV) or "").strip()
    if env_dir:
        return os.path.abspath(os.path.join(PROJECT_DIR, env_dir)), f"{BATCH_WORK_DIR_ENV} 지정"

    if batch_mode:
        return None, "배치 임시 폴더"

    return DEFAULT_DATA_DIR, "기본 data/ 폴더"


@contextlib.contextmanager
def batch_work_dir(data_dir: str | None = None, *, batch_mode: bool = False, env=None):
    """
    실행 한 번의 중간 JSON 파일을 둘 작업 폴더를 준비합니다.
    배치 모드(고정 경로 미지정)에서는 실행마다 임시 폴더를 만들고, 블록을 나갈 때 예외 여부와 관계없이 정리합니다.
    """
    fixed_path, source_label = _resolve_fixed_work_dir(data_dir, batch_mode=batch_mode, env=env)
    if fixed_path is not None:
        os.makedirs(fixed_path, exist_ok=True)
        logger.info(f"[작업 폴더] {fixed_path} ({source_label}, 종료 후 유지)")
        yield fixed_path
        return

    with tempfile.TemporaryDirectory(prefix="news_crawler_") as temp_dir:
        logger.info(f"[작업 폴더] {temp_dir} ({source_label}, 종료 시 자동 삭제)")
        yield temp_dir


# ============================================================
# CLI 인자 파싱 및 실행 계획 생성
# ============================================================

class _ArgumentParser(argparse.ArgumentParser):
    """raise_on_error=True 면 인자 오류 시 종료하지 않고 UsageError 를 올립니다 (배치 모드 알림용)."""

    raise_on_error = False

    def error(self, message):
        if self.raise_on_error:
            raise UsageError(message)
        super().error(message)


def parse_args(argv: list[str] | None = None, *, raise_on_error: bool = False) -> argparse.Namespace:
    parser = _ArgumentParser(
        description="국내 테크 뉴스(ZDNet·디일렉·ETNews) 수집·GCS 업로드·Gemini 요약 통합 배치 실행기"
    )
    parser.raise_on_error = raise_on_error
    parser.add_argument(
        "--date", "-d",
        default=None,
        help="뉴스 수집·요약 기준 일자 (YYYYMMDD, 기본값: UTC 오늘)",
    )
    parser.add_argument(
        "positional_date",
        nargs="?",
        default=None,
        help="뉴스 수집·요약 기준 일자 (위치 인자, YYYYMMDD)",
    )
    parser.add_argument(
        "--media",
        nargs="+",
        default=None,
        metavar="MEDIA",
        help=f"지정한 매체만 처리 ({', '.join(MEDIA_CHOICES)}). 기본값: 전체 매체",
    )
    parser.add_argument(
        "--sections",
        nargs="+",
        default=None,
        metavar="SECTION",
        help="지정한 섹션 키만 처리 (예: zdnet_semiconductor thelec_battery). 기본값: 전체 12개 섹션",
    )
    parser.add_argument(
        "--upload-gcs",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="수집 JSON 및 요약 결과의 GCS 업로드 여부 (--upload-gcs / --no-upload-gcs, 기본값: True)",
    )
    parser.add_argument(
        "--summary",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="뉴스 요약 단계 실행 여부 (--summary / --no-summary, 기본값: True)",
    )
    parser.add_argument(
        "--only-summary",
        action="store_true",
        default=False,
        help="크롤링을 건너뛰고 기사 JSON 으로 요약만 실행 (로컬은 --data-dir 우선, 배치 모드·--from-gcs 는 GCS 다운로드)",
    )
    parser.add_argument(
        "--from-gcs",
        action="store_true",
        default=False,
        help="--only-summary 수동 실행 시 로컬 대신 GCS news_data/{date}/ 에서 기사 JSON 을 내려받아 요약",
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        metavar="PATH",
        help="중간 JSON 파일 작업 폴더 지정 (미입력 시 배치: 임시 폴더, 수동: data/)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="대상 일자·섹션·모드·작업 폴더 계획만 출력하고 외부 요청 없이 종료",
    )
    return parser.parse_args(argv)


def build_plan(
    args: argparse.Namespace,
    *,
    batch_mode: bool = False,
    now: dt.datetime | None = None,
) -> ExecutionPlan:
    """파싱된 CLI 인자를 검증하고 불변 ExecutionPlan 으로 변환합니다."""
    if args.only_summary and not args.summary:
        raise UsageError("--only-summary 와 --no-summary 는 함께 사용할 수 없습니다.")
    if args.from_gcs and not args.only_summary:
        raise UsageError("--from-gcs 는 --only-summary 와 함께 사용해야 합니다.")

    target_date = resolve_target_date(args.date, args.positional_date, now=now)
    target_sections = resolve_sections(args.media, args.sections)

    return ExecutionPlan(
        date=target_date,
        sections=target_sections,
        upload_gcs=bool(args.upload_gcs),
        run_summary=True if args.only_summary else bool(args.summary),
        only_summary=bool(args.only_summary),
        download_from_gcs=bool(args.only_summary and (batch_mode or args.from_gcs)),
        data_dir=args.data_dir,
        batch_mode=batch_mode,
        dry_run=bool(args.dry_run),
    )


def log_execution_plan(plan: ExecutionPlan, *, env=None) -> None:
    """실행 계획(또는 --dry-run 내용)을 표준 로그 태그 형식으로 출력합니다."""
    fixed_path, source_label = _resolve_fixed_work_dir(plan.data_dir, batch_mode=plan.batch_mode, env=env)
    work_dir_desc = f"{fixed_path} ({source_label})" if fixed_path else f"(임시 작업 폴더, {source_label})"
    tag = "[드라이런]" if plan.dry_run else "[수집 계획]"
    mode_label = "배치" if plan.batch_mode else "수동"
    section_keys = ", ".join(spec.key for spec in plan.sections)

    logger.info(
        f"{tag} 일자={plan.date}, 모드={mode_label}, 대상 섹션={len(plan.sections)}개 [{section_keys}], "
        f"크롤링={'건너뜀(--only-summary)' if plan.only_summary else '실행'}, "
        f"GCS 업로드={'활성화' if plan.upload_gcs else '비활성화'}, "
        f"뉴스 요약={'활성화' if plan.run_summary else '비활성화'}, "
        f"요약 입력={'GCS news_data/' + plan.date + '/' if plan.download_from_gcs else '로컬 작업 폴더'}, "
        f"작업 폴더={work_dir_desc}"
    )


# ============================================================
# 섹션 수집·업로드·요약 실행
# ============================================================

def run_section_crawler(
    spec: SectionSpec,
    base_ymd: str,
    data_dir: str,
) -> news_crawler_common.SectionCollectResult:
    """섹션 명세에 맞는 크롤러 모듈의 main() 을 호출합니다."""
    return CRAWLER_MODULES[spec.media].main(
        target_section=spec.section,
        base_ymd=base_ymd,
        data_dir=data_dir,
    )


def _extract_collect_anomalies(collect_result) -> tuple[int, bool, str]:
    """SectionCollectResult(또는 테스트 대역 객체)에서 이상 계측 필드를 안전하게 추출합니다."""
    raw_failure_count = getattr(collect_result, "content_failure_count", 0)
    content_failure_count = (
        raw_failure_count
        if isinstance(raw_failure_count, int) and not isinstance(raw_failure_count, bool)
        else 0
    )
    raw_guard_blocked = getattr(collect_result, "guard_blocked", False)
    guard_blocked = raw_guard_blocked if isinstance(raw_guard_blocked, bool) else False
    raw_list_anomaly = getattr(collect_result, "list_anomaly", "")
    list_anomaly = raw_list_anomaly if isinstance(raw_list_anomaly, str) else ""
    return content_failure_count, guard_blocked, list_anomaly


def collect_and_upload_section(
    spec: SectionSpec,
    base_ymd: str,
    work_dir: str,
    *,
    upload_gcs: bool,
) -> ItemResult:
    """
    단일 섹션을 수집하고(옵션에 따라) GCS 에 업로드합니다.
    예외는 호출자로 올리지 않고 FAILED ItemResult 로 격리해 나머지 섹션 수집을 계속 진행합니다.
    """
    logger.info(f"[섹션 수집] 시작: {spec.key} ({spec.media} / {spec.section}, date={base_ymd})")
    try:
        collect_result = run_section_crawler(spec, base_ymd=base_ymd, data_dir=work_dir)
    except Exception as exc:
        error = _format_error(exc)
        logger.error(f"[섹션 실패] {spec.key} 수집 오류: {error}", exc_info=True)
        return ItemResult(
            section_key=spec.key,
            media=spec.media,
            section=spec.section,
            status=FAILED,
            stage="crawl",
            error=error,
        )

    content_failure_count, guard_blocked, list_anomaly = _extract_collect_anomalies(collect_result)

    if upload_gcs:
        try:
            upload_ret = gcs_upload_json.upload_local_file_to_gcs(
                local_file_path=collect_result.file_path,
                bucket_name=GCS_BUCKET_NAME,
                gcs_base_path=GCS_BASE_PATH,
                date_str=base_ymd,
            )
            if upload_ret != 0:
                raise RuntimeError(f"GCS 업로드 반환 코드 오류 (ret={upload_ret})")
        except Exception as exc:
            error = _format_error(exc)
            logger.error(f"[섹션 실패] {spec.key} GCS 업로드 오류: {error}", exc_info=True)
            return ItemResult(
                section_key=spec.key,
                media=spec.media,
                section=spec.section,
                status=FAILED,
                article_count=collect_result.article_count,
                empty_content_count=collect_result.empty_content_count,
                file_path=collect_result.file_path,
                stage="upload",
                error=error,
                content_failure_count=content_failure_count,
                guard_blocked=guard_blocked,
                list_anomaly=list_anomaly,
            )

    status = SAVED if collect_result.article_count > 0 else EMPTY
    return ItemResult(
        section_key=spec.key,
        media=spec.media,
        section=spec.section,
        status=status,
        article_count=collect_result.article_count,
        empty_content_count=collect_result.empty_content_count,
        file_path=collect_result.file_path,
        content_failure_count=content_failure_count,
        guard_blocked=guard_blocked,
        list_anomaly=list_anomaly,
    )


def _run_summary_step(plan: ExecutionPlan, result: RunResult, work_dir: str) -> None:
    """
    요약 단계를 실행하고 result.summary_result 또는 result.summary_error 를 채웁니다.
    - --only-summary + GCS 다운로드 모드: GCS news_data/{date}/ 에서 대상 기사 JSON 을 내려받은 뒤 요약.
      전량 누락/실패면 기존 summarized_news.json 보호를 위해 요약을 건너뛰고 오류를 기록한다.
    - 일반 크롤링 후 요약 모드: 이번 실행에서 수집·업로드에 성공한 섹션만 요약 대상으로 전달해
      이전 실행의 잔존 파일이 섞이거나 전 섹션 실패 시 기존 summarized_news.json 을 덮어쓰는 사고를 막는다.
    """
    if not plan.run_summary:
        logger.info("[요약 단계] --no-summary 옵션으로 뉴스 요약을 건너뜁니다.")
        return

    if plan.only_summary:
        target_keys = [spec.key for spec in plan.sections]
        if plan.download_from_gcs:
            logger.info(
                f"[요약 단계] GCS gs://{GCS_BUCKET_NAME}/{GCS_BASE_PATH}/{plan.date}/ 에서 "
                f"대상 섹션 {len(target_keys)}개 기사 JSON 내려받기를 시작합니다."
            )
            dl_result = gcs_download_json.download_news_articles_to_local(
                sources=target_keys,
                date_str=plan.date,
                local_file_path=work_dir,
                bucket_name=GCS_BUCKET_NAME,
                gcs_base_path=GCS_BASE_PATH,
            )
            result.download_result = dl_result
            for failed_key in dl_result.failed_sources:
                spec = SECTION_BY_KEY[failed_key]
                result.items.append(
                    ItemResult(
                        section_key=spec.key,
                        media=spec.media,
                        section=spec.section,
                        status=FAILED,
                        stage="download",
                        error="GCS 기사 JSON 내려받기 실패",
                    )
                )
            if not dl_result.downloaded_sources:
                result.summary_error = (
                    f"GCS {GCS_BASE_PATH}/{plan.date}/ 에서 내려받은 기사 JSON 파일이 하나도 없습니다 "
                    f"(누락 {len(dl_result.missing_sources)}건, 실패 {len(dl_result.failed_sources)}건). "
                    "기존 summarized_news.json 보호를 위해 요약을 중단합니다."
                )
                logger.error(f"[요약 단계] {result.summary_error}")
                return
        summary_sources = target_keys
    else:
        summary_sources = [item.section_key for item in result.succeeded_items]
        if not summary_sources:
            result.summary_error = (
                "수집·업로드에 성공한 섹션이 하나도 없어 요약을 건너뜁니다. "
                "기존 summarized_news.json 은 유지됩니다."
            )
            logger.error(f"[요약 단계] {result.summary_error}")
            return

    logger.info(f"[요약 단계] 뉴스 요약을 시작합니다 (일자={plan.date}, 대상 섹션={len(summary_sources)}개).")
    try:
        result.summary_result = news_summarizer.main(
            base_ymd=plan.date,
            data_dir=work_dir,
            sources=summary_sources,
            upload_gcs=plan.upload_gcs,
        )
    except Exception as exc:
        result.summary_error = _format_error(exc)
        logger.error(f"[요약 단계] 뉴스 요약 실패: {result.summary_error}", exc_info=True)
        return

    if result.summary_result.aborted:
        c = result.summary_result.counts
        saved_valid = c["reused"] + c["summarized"]
        aborted_count = c["aborted"]
        result.summary_error = _safe_text(
            f"요약 조기 중단({result.summary_result.abort_reason_code}): "
            f"{result.summary_result.abort_reason} "
            f"(유효 {saved_valid}건 보존, 미요약 {aborted_count}건)",
            max_len=ERROR_TEXT_MAX,
        )
        logger.error(f"[요약 단계] {result.summary_error}")


def _log_crawl_anomalies(result: RunResult) -> None:
    """수집에 성공한 섹션 중 이상 신호가 있으면 Cloud Logging 검색용 [수집 이상] WARNING 로그를 남깁니다."""
    if result.only_summary:
        return
    for item in result.succeeded_items:
        if item.article_count == 0:
            logger.warning(
                f"[수집 이상] {item.section_key}: 기사 0건 (list_anomaly={item.list_anomaly or 'none'})"
            )
        elif item.article_count > 0 and (item.content_failure_count > 0 or item.guard_blocked or item.list_anomaly):
            anomaly_part = f", list_anomaly={item.list_anomaly}" if item.list_anomaly else ""
            logger.warning(
                f"[수집 이상] {item.section_key}: 비정상 본문 {item.unusable_content_count}/{item.article_count}건 "
                f"(빈 본문 {item.empty_content_count}, 실패 문구 {item.content_failure_count}, "
                f"guard_blocked={item.guard_blocked}{anomaly_part})"
            )


# ============================================================
# 오케스트레이션 진입점 (수동 / 배치)
# ============================================================

def execute(
    args: argparse.Namespace,
    *,
    batch_mode: bool = False,
    env=None,
    now: dt.datetime | None = None,
) -> RunOutcome:
    """실행 계획을 검증하고 작업 폴더 안에서 수집·업로드·요약을 끝까지 수행합니다."""
    try:
        plan = build_plan(args, batch_mode=batch_mode, now=now)
    except UsageError as exc:
        message = f"실행 인자 오류: {exc}"
        logger.error(f"[배치 실패] {message}")
        return RunOutcome(exit_code=1 if batch_mode else 2, error=message)

    log_execution_plan(plan, env=env)
    if plan.dry_run:
        return RunOutcome(exit_code=0, result=RunResult(date=plan.date, only_summary=plan.only_summary))

    started = time.monotonic()
    logger.info(f"[배치 시작] date={plan.date} mode={'batch' if batch_mode else 'manual'} sections={len(plan.sections)}")
    result = RunResult(date=plan.date, only_summary=plan.only_summary)

    with batch_work_dir(plan.data_dir, batch_mode=batch_mode, env=env) as work_dir:
        if not plan.only_summary:
            for spec in plan.sections:
                item = collect_and_upload_section(
                    spec,
                    base_ymd=plan.date,
                    work_dir=work_dir,
                    upload_gcs=plan.upload_gcs,
                )
                result.items.append(item)

        _run_summary_step(plan, result, work_dir)

    elapsed_sec = round(time.monotonic() - started, 1)
    logger.info(result.summary_line())
    if not plan.only_summary:
        _log_crawl_anomalies(result)
    for failed_item in result.failures:
        logger.error(
            f"[섹션 실패 요약] {failed_item.section_key} (stage={failed_item.stage}): {failed_item.error}"
        )

    if result.ok:
        logger.info(f"[배치 종료] date={plan.date} status=completed elapsed={elapsed_sec}s")
        return RunOutcome(exit_code=0, result=result)

    error_parts = []
    if result.failures:
        failed_keys = ", ".join(item.section_key for item in result.failures)
        error_parts.append(f"실패 섹션 {len(result.failures)}건({failed_keys})")
    if result.summary_error:
        error_parts.append(f"요약 오류({result.summary_error})")
    error_summary = "; ".join(error_parts)
    logger.error(f"[배치 실패] date={plan.date} elapsed={elapsed_sec}s error={error_summary}")
    return RunOutcome(exit_code=1, result=result, error=error_summary)


def execute_batch(
    argv: list[str] | None = None,
    *,
    env=None,
    now: dt.datetime | None = None,
) -> RunOutcome:
    """배치 실행 본체. 인자 오류와 예기치 않은 예외도 모두 RunOutcome(exit_code=1) 으로 감싸 반환합니다."""
    try:
        args = parse_args(argv, raise_on_error=True)
    except UsageError as exc:
        message = f"실행 인자 오류: {exc}"
        logger.error(f"[배치 실패] {message}")
        return RunOutcome(exit_code=1, error=message)

    try:
        return execute(args, batch_mode=True, env=env, now=now)
    except Exception as exc:
        error = _format_error(exc)
        logger.error(f"[배치 실패] 예상하지 못한 오류: {error}", exc_info=True)
        return RunOutcome(exit_code=1, error=f"예상하지 못한 오류: {error}")


def default_bucket():
    """운영 GCS 버킷을 지연 생성해 돌려줍니다 (실행 잠금과 알림 상태 파일이 공유합니다)."""
    from google.cloud import storage
    return storage.Client().bucket(GCS_BUCKET_NAME)


def _is_valid_dry_run(argv: list[str] | None, *, batch_mode: bool, now: dt.datetime | None) -> ExecutionPlan | None:
    """
    배치 모드에서 --dry-run 인자가 유효하면 실행 계획을 돌려줍니다.
    인자 오류가 있으면 None 을 돌려줘 정상 배치 실패 경로(알림 포함)를 타게 합니다.
    """
    try:
        args = parse_args(argv, raise_on_error=True)
        if not args.dry_run:
            return None
        return build_plan(args, batch_mode=batch_mode, now=now)
    except UsageError:
        return None


def run_batch(
    argv: list[str] | None = None,
    *,
    env=None,
    bucket=None,
    send=None,
    now=None,
    clock=time.monotonic,
) -> int:
    """
    배치 모드 진입점: GCS 실행 잠금 획득 -> 수집·업로드·요약 -> Mattermost 알림·상태 저장 -> 잠금 해제.
    유효한 --dry-run 은 잠금·알림·GCS 접근 없이 계획만 출력하고 종료 코드 0 을 반환합니다.
    """
    active_env = os.environ if env is None else env
    now_fn = now if callable(now) else ((lambda: now) if now is not None else run_lock.utcnow)
    started_at = now_fn()
    run_id, attempt = batch_run_id(active_env)
    logger.info(f"[배치 시작] run_id={run_id} attempt={attempt + 1}")

    dry_plan = _is_valid_dry_run(argv, batch_mode=True, now=started_at)
    if dry_plan is not None:
        log_execution_plan(dry_plan, env=active_env)
        return 0

    try:
        active_bucket = bucket if bucket is not None else default_bucket()
        lock = run_lock.GcsRunLock(
            active_bucket,
            blob_name=LOCK_BLOB_NAME,
            run_id=run_id,
            started_at=started_at,
            clock=now_fn,
        )
        acquired = lock.acquire()
    except Exception as exc:
        message = f"실행 잠금을 얻지 못했습니다: {_format_error(exc)}"
        logger.error(f"[실행 잠금] {message} 수집을 시작하지 않습니다.")
        webhook_url = (active_env.get(batch_alert.WEBHOOK_ENV) or "").strip()
        active_send = send if send is not None else (batch_alert.make_sender(webhook_url) if webhook_url else None)
        if active_send is not None:
            lock_run = batch_alert.describe_run(
                run_id,
                started_at,
                RunOutcome(exit_code=1, error=message),
                attempt=attempt,
                webhook_url=webhook_url,
            )
            batch_alert.send_now(lock_run, active_send)
        return 1

    if not acquired.acquired:
        holder = acquired.holder
        detail = f" (잠금 보유: run_id={holder.run_id}, started_at={holder.started_at})" if holder else ""
        logger.warning(f"[실행 잠금] 다른 배치가 실행 중이므로 이번 실행은 건너뛰고 정상 종료합니다.{detail}")
        return 0

    try:
        outcome = execute_batch(argv, env=active_env, now=started_at)
        batch_alert.notify_batch_run(
            run_id,
            started_at,
            outcome,
            attempt=attempt,
            taken_over=acquired.taken_over,
            env=active_env,
            bucket=active_bucket,
            send=send,
            now=now_fn,
            clock=clock,
        )
        return outcome.exit_code
    finally:
        lock.release()


def main(argv: list[str] | None = None, *, env=None) -> int:
    """CLI 최상위 진입점. 환경 변수에 따라 배치 모드와 수동 모드를 자동 분기합니다."""
    active_env = os.environ if env is None else env
    if is_batch_mode(active_env):
        return run_batch(argv, env=active_env)
    args = parse_args(argv, raise_on_error=False)
    return execute(args, batch_mode=False, env=active_env).exit_code


if __name__ == "__main__":
    sys.exit(main())
