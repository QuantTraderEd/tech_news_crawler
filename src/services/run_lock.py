"""
GCS 객체 하나로 뉴스 크롤러 배치 실행이 겹치지 않게 막는 실행 잠금 모듈.

Cloud Scheduler 중복 트리거 또는 수동 재실행이 정기 배치와 겹쳐 동일한 summarized_news.json 에
동시 쓰기하거나 Gemini API 를 중복 호출하는 것을 방지합니다.

동작 규칙:
  - 획득: 잠금 객체(batch_state/tech_news_crawler.lock)를 객체가 없을 때만 생성(if_generation_match=0)합니다.
  - 경합: 다른 실행이 만료 전(기본 45분 이내) 잠금을 쥐고 있으면 acquired=False 를 반환합니다.
  - 이어받기: 잠금의 run_id 가 자신과 같거나(재시도) 마지막 갱신 시각으로부터 45분이 지났으면(비정상 종료)
    읽은 세대(if_generation_match=<generation>) 조건부 덮어쓰기로 이어받습니다.
    두 실행이 동시에 이어받으려 해도 GCS 세대 조건에 의해 하나만 성공합니다.
  - 해제: finally 에서 자기가 기록한 세대와 같을 때만 삭제합니다. 다른 실행이 이어받은 잠금은 지우지 않습니다.

google.cloud.storage 의 Bucket/Blob 중 아래 인터페이스만 사용하므로 테스트에서 FakeBucket 을 그대로 주입할 수 있습니다.
  bucket.blob(name), bucket.get_blob(name)
  blob.upload_from_string(data, content_type=, if_generation_match=), blob.download_as_text(if_generation_match=),
  blob.delete(if_generation_match=), blob.generation, blob.updated
"""
import sys
import json
import uuid
import logging
import datetime as dt
from dataclasses import dataclass

from google.api_core.exceptions import NotFound, PreconditionFailed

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

DEFAULT_LOCK_BLOB = "batch_state/tech_news_crawler.lock"
# 작업 타임아웃(30분)보다 충분히 길게 두어 정상 실행 중인 잠금을 조기 회수하지 않는다.
STALE_AFTER = dt.timedelta(minutes=45)
UNKNOWN = "(알 수 없음)"


def utcnow() -> dt.datetime:
    """현재 UTC 시각을 반환합니다."""
    return dt.datetime.now(dt.timezone.utc)


def _as_utc(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


@dataclass(frozen=True)
class LockInfo:
    """잠금 객체에 기록된 메타데이터와 GCS 세대 정보."""

    run_id: str
    started_at: str        # ISO 8601 (UTC). 내용을 읽지 못하면 객체 생성/갱신 시각
    generation: int
    updated: dt.datetime   # 객체를 마지막으로 쓴 시각 (GCS 서버 시각)
    token: str = ""        # 잠금을 쓴 프로세스 고유 값 (같은 run_id 재시도와 자기 자신 구분)


@dataclass(frozen=True)
class AcquireResult:
    """잠금 획득 시도 결과."""

    acquired: bool
    holder: LockInfo | None = None      # 획득 실패 시 현재 잠금을 쥔 실행
    taken_over: LockInfo | None = None  # 이어받기 성공 시 이전 잠금 정보


class GcsRunLock:
    """GCS 세대 조건부 쓰기·삭제 기반 분산 실행 잠금."""

    def __init__(
        self,
        bucket,
        blob_name: str = DEFAULT_LOCK_BLOB,
        run_id: str = "",
        started_at: dt.datetime | None = None,
        stale_after: dt.timedelta = STALE_AFTER,
        clock=utcnow,
    ):
        self.bucket = bucket
        self.blob_name = blob_name
        self.run_id = run_id or UNKNOWN
        self.started_at = started_at if started_at is not None else clock()
        self.stale_after = stale_after
        self.clock = clock
        self.token = uuid.uuid4().hex
        self._generation: int | None = None

    @property
    def held(self) -> bool:
        """현재 이 인스턴스가 잠금을 쥐고 있으면 True."""
        return self._generation is not None

    def _payload(self) -> str:
        return json.dumps(
            {
                "run_id": self.run_id,
                "started_at": _as_utc(self.started_at).isoformat(),
                "token": self.token,
            },
            ensure_ascii=False,
        )

    def _write(self, if_generation_match: int) -> None:
        blob = self.bucket.blob(self.blob_name)
        blob.upload_from_string(
            self._payload(),
            content_type="application/json",
            if_generation_match=if_generation_match,
        )
        self._generation = blob.generation

    def read(self) -> LockInfo | None:
        """현재 잠금 객체를 읽어 LockInfo 로 반환합니다. 객체가 없거나 읽는 사이 바뀌었으면 None."""
        blob = self.bucket.get_blob(self.blob_name)
        if blob is None:
            return None
        try:
            text = blob.download_as_text(if_generation_match=blob.generation)
        except (NotFound, PreconditionFailed):
            return None

        try:
            content = json.loads(text)
            if not isinstance(content, dict):
                raise ValueError("not an object")
            run_id = str(content.get("run_id") or UNKNOWN)
            started_at = str(content.get("started_at") or "")
            token = str(content.get("token") or "")
        except (ValueError, AttributeError):
            run_id, started_at, token = UNKNOWN, "", ""

        if not started_at:
            created = getattr(blob, "time_created", None) or blob.updated
            started_at = created.isoformat() if created else ""

        return LockInfo(
            run_id=run_id,
            started_at=started_at,
            generation=blob.generation,
            updated=blob.updated,
            token=token,
        )

    def is_stale(self, info: LockInfo) -> bool:
        """잠금 마지막 갱신 시각으로부터 stale_after 를 초과했으면 True."""
        if info.updated is None:
            return False
        return _as_utc(self.clock()) - _as_utc(info.updated) > self.stale_after

    def acquire(self, attempts: int = 3) -> AcquireResult:
        """
        실행 잠금을 획득합니다.
        획득 시 acquired=True, 만료 잠금 또는 동일 run_id 잠금을 이어받았으면 taken_over 에 이전 LockInfo 를 담습니다.
        조건 불일치(PreconditionFailed) 외의 GCS 오류는 그대로 호출자로 올립니다.
        """
        for _ in range(attempts):
            try:
                self._write(if_generation_match=0)
                logger.info(f"[실행 잠금] 잠금을 획득했습니다 (blob={self.blob_name}, run_id={self.run_id}).")
                return AcquireResult(acquired=True)
            except PreconditionFailed:
                pass

            current = self.read()
            if current is None:
                continue  # 읽는 사이에 지워짐: 새로 생성 재시도

            if current.token == self.token:
                # 직전 쓰기가 서버에서 성공했으나 응답을 놓쳐 재시도가 412 로 돌아온 경우 자기 잠금으로 인정한다.
                self._generation = current.generation
                return AcquireResult(acquired=True)

            if current.run_id != self.run_id and not self.is_stale(current):
                return AcquireResult(acquired=False, holder=current)

            try:
                self._write(if_generation_match=current.generation)
            except PreconditionFailed:
                continue  # 다른 실행이 먼저 이어받음: 다시 판단

            if current.run_id == self.run_id:
                logger.info(f"[실행 잠금] 같은 실행({self.run_id})이 남긴 잠금을 이어받았습니다.")
            else:
                logger.warning(
                    f"[실행 잠금] {self.stale_after} 넘게 남아 있던 잠금"
                    f"(실행 {current.run_id}, {current.started_at} 시작)을 이어받았습니다."
                )
            return AcquireResult(acquired=True, taken_over=current)

        return AcquireResult(acquired=False, holder=self.read())

    def release(self) -> None:
        """자기가 기록한 세대와 일치할 때만 잠금을 삭제합니다. 실패해도 예외를 올리지 않습니다."""
        if self._generation is None:
            return
        generation, self._generation = self._generation, None
        try:
            self.bucket.blob(self.blob_name).delete(if_generation_match=generation)
            logger.info("[실행 잠금] 실행 잠금을 해제했습니다.")
        except NotFound:
            logger.warning("[실행 잠금] 해제하려던 실행 잠금이 이미 없습니다.")
        except PreconditionFailed:
            logger.warning("[실행 잠금] 다른 실행이 잠금을 이어받아 해제하지 않습니다.")
        except Exception as exc:
            logger.error(f"[실행 잠금] 실행 잠금을 해제하지 못했습니다: {type(exc).__name__}: {exc}")
