import json
import logging
import datetime as dt

import pytest
from google.api_core.exceptions import NotFound, Forbidden, PreconditionFailed

from src.services import run_lock
from tests.fake_gcs import FakeBucket

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=UTC)
LOCK_NAME = run_lock.DEFAULT_LOCK_BLOB


class FakeClock:
    def __init__(self, current: dt.datetime = T0):
        self.current = current

    def __call__(self) -> dt.datetime:
        return self.current

    def advance(self, **kwargs) -> dt.datetime:
        self.current = self.current + dt.timedelta(**kwargs)
        return self.current


def test_default_constants_match_design():
    """기본 잠금 경로와 만료 시간(45분)이 설계 규격과 일치한다."""
    assert run_lock.DEFAULT_LOCK_BLOB == "batch_state/tech_news_crawler.lock"
    assert run_lock.STALE_AFTER == dt.timedelta(minutes=45)


def test_acquire_and_release_fresh_lock():
    """잠금이 없으면 최초 생성에 성공하고, release() 후 객체가 삭제된다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)

    res = lock.acquire()

    assert res == run_lock.AcquireResult(acquired=True)
    assert lock.held is True
    payload = json.loads(bucket.objects[LOCK_NAME]["data"].decode("utf-8"))
    assert payload["run_id"] == "exec-1"
    assert payload["started_at"] == T0.isoformat()
    assert payload["token"] == lock.token

    lock.release()
    assert lock.held is False
    assert LOCK_NAME not in bucket.objects


def test_contention_while_active_returns_not_acquired_with_holder():
    """만료 전 다른 실행이 잠금을 쥐고 있으면 획득하지 않고 holder 정보를 돌려준다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    first = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)
    assert first.acquire().acquired is True

    # 정확히 45분까지는 만료되지 않음 (초과 조건)
    clock.advance(minutes=45)
    second = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-2", clock(), clock=clock)
    res = second.acquire()

    assert res.acquired is False
    assert res.taken_over is None
    assert res.holder is not None
    assert res.holder.run_id == "exec-1"
    assert second.held is False
    assert first.held is True


def test_stale_lock_over_45_minutes_is_taken_over():
    """45분 초과한 잠금은 세대 조건부 덮어쓰기로 이어받고 taken_over 에 이전 잠금을 담는다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    first = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)
    assert first.acquire().acquired is True
    old_gen = bucket.objects[LOCK_NAME]["generation"]

    clock.advance(minutes=45, seconds=1)
    second = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-2", clock(), clock=clock)
    res = second.acquire()

    assert res.acquired is True
    assert res.taken_over is not None
    assert res.taken_over.run_id == "exec-1"
    assert res.taken_over.generation == old_gen
    assert bucket.objects[LOCK_NAME]["generation"] > old_gen

    # 이전 실행이 뒤늦게 release() 해도 새 실행의 잠금은 지워지지 않는다.
    first.release()
    assert LOCK_NAME in bucket.objects
    assert json.loads(bucket.objects[LOCK_NAME]["data"].decode("utf-8"))["run_id"] == "exec-2"

    # 새 실행이 release() 하면 정상 삭제된다.
    second.release()
    assert LOCK_NAME not in bucket.objects


def test_same_run_id_retry_takes_over_lock_before_stale():
    """같은 실행 ID(재시도)가 남긴 잠금은 45분 전이라도 이어받는다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    attempt1 = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)
    assert attempt1.acquire().acquired is True

    clock.advance(minutes=2)
    attempt2 = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", clock(), clock=clock)
    res = attempt2.acquire()

    assert res.acquired is True
    assert res.taken_over is not None
    assert res.taken_over.run_id == "exec-1"
    assert res.taken_over.token == attempt1.token
    assert attempt2.token != attempt1.token


def test_own_token_recovery_after_lost_response():
    """첫 생성이 서버에는 성공했으나 응답이 유실돼 재시도가 412 를 받아도 자기 token 이면 잠금을 인정한다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)
    # 이미 자기 token 으로 서버에 써져 있는 상태를 모의
    bucket.put(
        LOCK_NAME,
        json.dumps({"run_id": "exec-1", "started_at": T0.isoformat(), "token": lock.token}),
        updated=T0,
    )

    res = lock.acquire()

    assert res.acquired is True
    assert res.taken_over is None
    assert lock.held is True
    lock.release()
    assert LOCK_NAME not in bucket.objects


def test_concurrent_takeover_412_race_yields_to_winner():
    """두 실행이 동시에 만료 잠금을 이어받으려 할 때 한쪽이 먼저 덮어쓰면 다른 쪽은 412 후 양보한다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    bucket.put(
        LOCK_NAME,
        json.dumps({"run_id": "exec-old", "started_at": T0.isoformat(), "token": "old-tok"}),
        updated=T0,
    )

    clock.advance(minutes=50)
    loser = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-loser", clock(), clock=clock)
    upload_count = {"n": 0}

    def hijack_on_second_upload(op, name):
        if op == "upload" and name == LOCK_NAME:
            upload_count["n"] += 1
            if upload_count["n"] == 2:
                # loser 가 이어받기 덮어쓰기를 보내기 직전에 winner 가 먼저 잠금을 차지한다.
                bucket.put(
                    LOCK_NAME,
                    json.dumps({"run_id": "exec-winner", "started_at": clock().isoformat(), "token": "win-tok"}),
                    updated=clock(),
                )

    bucket.hooks.append(hijack_on_second_upload)
    res = loser.acquire()

    assert res.acquired is False
    assert res.holder is not None
    assert res.holder.run_id == "exec-winner"
    assert loser.held is False


def test_lock_deleted_between_conflict_and_read_retries_and_acquires():
    """첫 412 직후 이전 잠금이 지워졌으면 재시도해 정상 획득한다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    bucket.put(LOCK_NAME, json.dumps({"run_id": "exec-1", "started_at": T0.isoformat()}), updated=T0)

    removed = {"done": False}

    def drop_before_get(op, name):
        if op == "get" and name == LOCK_NAME and not removed["done"]:
            removed["done"] = True
            bucket.objects.pop(LOCK_NAME, None)

    bucket.hooks.append(drop_before_get)
    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-2", T0, clock=clock)
    res = lock.acquire()

    assert res.acquired is True
    assert res.taken_over is None


def test_corrupt_lock_json_is_handled_safely_and_can_be_taken_over():
    """잠금 JSON 이 깨져 있어도 UNKNOWN 으로 읽고 만료 후 이어받을 수 있다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    bucket.put(LOCK_NAME, "{corrupt json", updated=T0)

    clock.advance(minutes=46)
    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-2", clock(), clock=clock)
    res = lock.acquire()

    assert res.acquired is True
    assert res.taken_over is not None
    assert res.taken_over.run_id == run_lock.UNKNOWN
    assert res.taken_over.started_at == T0.isoformat()


def test_acquire_propagates_non_conflict_gcs_error():
    """412 가 아닌 GCS 오류(Forbidden 등)는 삼키지 않고 호출자로 올린다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    bucket.hooks.append(lambda op, name: (_ for _ in ()).throw(Forbidden("denied")))
    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)

    with pytest.raises(Forbidden, match="denied"):
        lock.acquire()


def test_release_swallows_not_found_and_unexpected_errors(caplog):
    """release() 는 잠금이 이미 없거나 GCS 오류가 나도 예외를 올리지 않고 로그만 남긴다."""
    clock = FakeClock()
    bucket = FakeBucket(clock=clock)
    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0, clock=clock)
    assert lock.acquire().acquired is True

    # 이미 삭제된 상태
    del bucket.objects[LOCK_NAME]
    caplog.set_level(logging.WARNING, logger=run_lock.logger.name)
    lock.release()
    assert any("이미 없습니다" in r.getMessage() for r in caplog.records)

    # 예기치 않은 삭제 예외
    assert lock.acquire().acquired is True
    bucket.hooks.append(lambda op, name: (_ for _ in ()).throw(RuntimeError("gcs hiccup")) if op == "delete" else None)
    caplog.clear()
    lock.release()
    assert any("해제하지 못했습니다" in r.getMessage() for r in caplog.records)
    assert lock.held is False


def test_read_returns_none_when_blob_disappears_mid_read(mocker):
    """get_blob 직후 download_as_text 에서 NotFound/PreconditionFailed 가 나면 None 을 돌려준다."""
    bucket = FakeBucket()
    blob = mocker.MagicMock()
    blob.generation = 10
    blob.download_as_text.side_effect = NotFound("gone")
    mocker.patch.object(bucket, "get_blob", return_value=blob)

    lock = run_lock.GcsRunLock(bucket, LOCK_NAME, "exec-1", T0)
    assert lock.read() is None

    blob.download_as_text.side_effect = PreconditionFailed("changed")
    assert lock.read() is None
