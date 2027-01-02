import json
import logging
import datetime as dt
import threading
from collections import Counter
from http.server import HTTPServer, BaseHTTPRequestHandler

import pytest
from google.api_core.exceptions import Forbidden

import news_crawler_run as runner
from src.services import run_lock, batch_alert, news_summarizer
from tests.fake_gcs import FakeBucket

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=UTC)  # 2026-12-30 18:00 KST
WEBHOOK_SECRET = "https://mattermost.example.internal/hooks/supersecretwebhooktoken9999"
WEBHOOK_TOKEN = "supersecretwebhooktoken9999"


class StepClock:
    """시간 한도(deliver 20초, total 60초) 테스트용 결정적 모노토닉 시계."""

    def __init__(self, current: float = 0.0):
        self.current = current

    def __call__(self) -> float:
        return self.current

    def advance(self, seconds: float) -> None:
        self.current += seconds


def _ok_outcome(*, summarized: int = 5, reused: int = 3, failed: int = 0, failed_urls: tuple = ()):
    items = [
        runner.ItemResult("zdnet_semiconductor", "zdnet", "반도체", runner.SAVED, article_count=4),
        runner.ItemResult("thelec_battery", "thelec", "배터리", runner.SAVED, article_count=4),
    ]
    summary = news_summarizer.SummaryRunResult(
        counts=Counter(read=8, summarized=summarized, reused=reused, failed=failed, no_content=0),
        output_path="/tmp/summarized_news.json",
        failed_urls=failed_urls,
    )
    res = runner.RunResult(date="20261230", items=items, summary_result=summary)
    return runner.RunOutcome(exit_code=0, result=res)


def _partial_outcome(failed_section: str = "thelec_battery", err: str = "TimeoutError: slow"):
    items = [
        runner.ItemResult("zdnet_semiconductor", "zdnet", "반도체", runner.SAVED, article_count=4),
        runner.ItemResult(failed_section, "thelec", "배터리", runner.FAILED, stage="crawl", error=err),
    ]
    summary = news_summarizer.SummaryRunResult(
        counts=Counter(read=4, summarized=3, reused=1, failed=0, no_content=0),
        output_path="/tmp/summarized_news.json",
    )
    res = runner.RunResult(date="20261230", items=items, summary_result=summary)
    return runner.RunOutcome(exit_code=1, result=res, error=f"실패 섹션 1건({failed_section})")


def _failed_outcome(error: str = "GeminiConfigError: missing key", *, with_result: bool = False):
    if not with_result:
        return runner.RunOutcome(exit_code=1, result=None, error=error)
    items = [
        runner.ItemResult("zdnet_semiconductor", "zdnet", "반도체", runner.FAILED, stage="crawl", error="boom"),
    ]
    res = runner.RunResult(
        date="20261230",
        items=items,
        summary_error=error,
    )
    return runner.RunOutcome(exit_code=1, result=res, error=error)


# ============================================================
# 알림 판정 · 문구 · 중복 억제 · 복구 · 요약 경고
# ============================================================

def test_first_ok_run_emits_enabled_only_and_subsequent_ok_is_silent():
    """최초 정상 실행은 enabled 1건만 만들고, 이어지는 정상 실행은 알림 0건 + 상태 미저장(unchanged)이다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    run1 = batch_alert.describe_run("exec-1", T0, _ok_outcome())
    res1 = batch_alert.finish_batch_run(store, run1, send=sent.append, now=T0)
    assert res1 == batch_alert.FinishResult("sent", notices=1, sent=1, pending=0, state="saved")
    assert len(sent) == 1
    assert "알림이 켜졌습니다" in sent[0]
    gen_after_first = bucket.objects[batch_alert.STATE_BLOB]["generation"]

    sent.clear()
    t1 = T0 + dt.timedelta(days=1)
    run2 = batch_alert.describe_run("exec-2", t1, _ok_outcome())
    res2 = batch_alert.finish_batch_run(store, run2, send=sent.append, now=t1)
    assert res2 == batch_alert.FinishResult("none", notices=0, sent=0, pending=0, state="unchanged")
    assert sent == []
    assert bucket.objects[batch_alert.STATE_BLOB]["generation"] == gen_after_first


def test_failed_deduplicates_same_signature_and_recovers_on_ok():
    """동일 서명 연속 실패는 최초 1회만 알리고, 다른 서명 실패는 다시 알리며, 정상 완료 시 복구 알림을 보낸다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    # 1) 초기 상태 파일 생성
    batch_alert.finish_batch_run(store, batch_alert.describe_run("exec-0", T0, _ok_outcome()), send=sent.append, now=T0)
    sent.clear()

    # 2) 첫 실패 (GeminiConfigError) -> failed 알림
    t1 = T0 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", t1, _failed_outcome("GeminiConfigError: missing key")),
        send=sent.append,
        now=t1,
    )
    assert len(sent) == 1
    assert "[실패]" in sent[0]
    assert "GeminiConfigError" in sent[0]

    # 3) 같은 서명 연속 실패 -> 중복 알림 억제 (streak=2, since=t1 유지)
    sent.clear()
    t2 = t1 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-2", t2, _failed_outcome("GeminiConfigError: still missing")),
        send=sent.append,
        now=t2,
    )
    assert sent == []

    # 4) 다른 서명 실패 -> 새 failed 알림 발송 (streak=3)
    t3 = t2 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-3", t3, _failed_outcome("실행 인자 오류: 날짜 형식")),
        send=sent.append,
        now=t3,
    )
    assert len(sent) == 1
    assert "실행 인자 오류" in sent[0]

    # 5) 정상 완료 -> recovered 알림 (3회 연속, 최초 t1 KST 시각 포함)
    sent.clear()
    t4 = t3 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-4", t4, _ok_outcome()),
        send=sent.append,
        now=t4,
    )
    assert len(sent) == 1
    assert "[복구]" in sent[0]
    assert "3회 이어졌습니다" in sent[0]
    assert "2026-12-31 18:00 KST" in sent[0]


def test_partial_alerts_every_run_with_section_streaks_and_recovers_on_ok():
    """일부 섹션 실패는 매 실행 알리고 섹션별 연속 실패 횟수를 표시하며, 이후 정상 완료 시 복구 알림을 보낸다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    batch_alert.finish_batch_run(store, batch_alert.describe_run("exec-0", T0, _ok_outcome()), send=sent.append, now=T0)
    sent.clear()

    t1 = T0 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", t1, _partial_outcome("thelec_battery")),
        send=sent.append,
        now=t1,
    )
    assert len(sent) == 1
    assert "[부분 실패]" in sent[0]
    assert "thelec_battery" in sent[0]
    assert "2회 연속" not in sent[0]

    sent.clear()
    t2 = t1 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-2", t2, _partial_outcome("thelec_battery")),
        send=sent.append,
        now=t2,
    )
    assert len(sent) == 1
    assert "(2회 연속)" in sent[0]

    # partial 뒤 정상 완료 시에도 recovered 알림이 나간다 (설계 §3.4(7))
    sent.clear()
    t3 = t2 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-3", t3, _ok_outcome()),
        send=sent.append,
        now=t3,
    )
    assert len(sent) == 1
    assert "[복구]" in sent[0]
    assert "2회 이어졌습니다" in sent[0]


def test_summary_warn_and_abnormal_end_notices():
    """요약 실패 건수 > 0 이면 summary_warn 을, 잠금 이어받기 시 abnormal_end 를 함께 생성한다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []
    batch_alert.finish_batch_run(store, batch_alert.describe_run("exec-0", T0, _ok_outcome()), send=sent.append, now=T0)
    sent.clear()

    t1 = T0 + dt.timedelta(hours=1)
    failed_urls = (
        "https://zdnet.co.kr/view/?no=202612300001&api_key=SHOULD_HIDE",
        "https://www.thelec.kr/news/articleView.html?idxno=99999",
        f"{WEBHOOK_SECRET}",
        "https://etnews.com/4",
        "https://etnews.com/5",
        "https://etnews.com/6",
    )
    taken_over = run_lock.LockInfo(
        run_id="exec-stuck",
        started_at=T0.isoformat(),
        generation=1001,
        updated=T0,
    )
    run = batch_alert.describe_run(
        "exec-1",
        t1,
        _ok_outcome(summarized=4, failed=6, failed_urls=failed_urls),
        webhook_url=WEBHOOK_SECRET,
    )
    res = batch_alert.finish_batch_run(
        store,
        run,
        send=sent.append,
        now=t1,
        taken_over=taken_over,
        webhook_url=WEBHOOK_SECRET,
    )

    assert res.notices == 2
    assert res.sent == 2
    assert "[비정상 종료]" in sent[0]
    assert "exec-stuck" in sent[0]
    assert "[요약 경고]" in sent[1]
    assert "신규 요약 시도 10건 중 실패 6건" in sent[1]
    assert "https://zdnet.co.kr/view/?no=202612300001" in sent[1]
    assert "https://www.thelec.kr/news/articleView.html?idxno=99999" in sent[1]
    assert "SHOULD_HIDE" not in sent[1]
    assert WEBHOOK_SECRET not in sent[1]
    assert WEBHOOK_TOKEN not in sent[1]
    assert "외 1건" in sent[1]


# ============================================================
# 오프라인 보관 · 재전송 · 보관 한도(7일/50건) · 충돌 병합 · 예산
# ============================================================

def test_offline_queue_stores_on_send_failure_and_delivers_oldest_first_later():
    """Mattermost VM 미가동 시 상태 파일에 보관하고, 다음 실행에서 오래된 순으로 재전송한다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)

    def offline(_text):
        raise batch_alert.NotifyError("URLError")

    # 주말 1차 실행: enabled + failed 생성, 전송 실패 -> 2건 보관
    res1 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-sat", T0, _failed_outcome("RuntimeError: down")),
        send=offline,
        now=T0,
    )
    assert res1 == batch_alert.FinishResult("stored", notices=2, sent=0, pending=2, state="saved")

    # 월요일 실행: 정상 복구 -> recovered 추가 후 보관분 2건 + 복구 1건 순서대로 전송
    sent = []
    t_mon = T0 + dt.timedelta(days=2)
    res2 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-mon", t_mon, _ok_outcome()),
        send=sent.append,
        now=t_mon,
    )
    assert res2 == batch_alert.FinishResult("sent", notices=1, sent=3, pending=0, state="saved")
    assert len(sent) == 3
    assert "[알림 시작]" in sent[0]
    assert "[실패]" in sent[1]
    assert "[복구]" in sent[2]


def test_prune_enforces_7_days_and_50_items_limit():
    """7일 넘은 알림과 50건을 초과하는 오래된 알림은 버린다."""
    old_notice = {"id": "old", "kind": "failed", "text": "old", "created_at": "2026-12-20T00:00:00Z"}
    fresh = [
        {
            "id": f"n-{i}",
            "kind": "failed",
            "text": f"msg-{i}",
            "created_at": (T0 - dt.timedelta(hours=60 - i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        for i in range(60)
    ]

    kept = batch_alert.prune([old_notice, *fresh], T0)
    assert len(kept) == 50
    assert kept[0]["id"] == "n-10"
    assert kept[-1]["id"] == "n-59"


def test_state_conflict_retries_once_and_merges_concurrent_pending():
    """저장 시 412 충돌이 나면 최신 상태를 1회 재읽기·병합해 다른 실행의 알림을 잃지 않고 저장한다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    initial = {
        "version": 1,
        "last_run": {"run_id": "exec-0", "started_at": "2026-12-29T09:00:00Z", "status": "ok", "signature": "ok", "failed_sections": [], "section_streaks": {}, "streak": 0, "since": None},
        "pending": [],
    }
    bucket.put(batch_alert.STATE_BLOB, json.dumps(initial))

    injected = {"done": False}

    def concurrent_update(op, name):
        if op == "upload" and name == batch_alert.STATE_BLOB and not injected["done"]:
            injected["done"] = True
            concurrent_state = {
                **initial,
                "pending": [{"id": "other-1", "kind": "failed", "text": "다른 실행 알림", "created_at": "2026-12-30T08:59:00Z"}],
            }
            bucket.put(batch_alert.STATE_BLOB, json.dumps(concurrent_state))

    bucket.hooks.append(concurrent_update)

    res = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", T0, _partial_outcome()),
        send=lambda _t: (_ for _ in ()).throw(batch_alert.NotifyError("offline")),
        now=T0,
    )

    assert res.state == "saved"
    saved = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    ids = [n["id"] for n in saved["pending"]]
    assert "other-1" in ids
    assert any(i.endswith("-partial") for i in ids)


def test_deliver_and_total_budgets_stop_further_work():
    """전송 시간 한도(20초)와 전체 시간 한도(60초)가 지나면 다음 작업을 건너뛴다."""
    clk = StepClock()
    sent = []

    def slow_send(text):
        sent.append(text)
        clk.advance(15.0)

    pending = [
        {"id": f"n-{i}", "text": f"m-{i}", "created_at": "2026-12-30T09:00:00Z"}
        for i in range(4)
    ]
    count = batch_alert.deliver(pending, slow_send, clock=clk)
    assert count == 2  # 0s(sent 1 -> 15s), 15s(sent 2 -> 30s >= 20s -> stop)

    # 전체 한도 60초 초과 시 저장 생략
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    clk2 = StepClock()
    res = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", T0, _failed_outcome()),
        send=lambda _t: clk2.advance(65.0),
        now=T0,
        clock=clk2,
    )
    assert res.state == "failed"


def test_corrupt_state_file_and_load_error_do_not_crash():
    """상태 파일 JSON 이 깨져도 복구하고, GCS 읽기 오류 시에도 예외를 올리지 않는다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    bucket.put(batch_alert.STATE_BLOB, "not-json")

    sent = []
    res = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", T0, _failed_outcome()),
        send=sent.append,
        now=T0,
    )
    assert res.state == "saved"
    assert len(sent) == 1

    # load() 가 Forbidden 을 내도 이번 알림 전송만 시도하고 예외 없이 끝난다.
    bucket.hooks.append(lambda op, name: (_ for _ in ()).throw(Forbidden("no access")) if op == "download" else None)
    sent.clear()
    res2 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-2", T0, _failed_outcome()),
        send=sent.append,
        now=T0,
    )
    assert res2.state == "failed"
    assert res2.sent == 1


def test_notify_batch_run_is_silent_noop_when_webhook_unset(caplog):
    """MATTERMOST_WEBHOOK_URL 이 없으면 GCS 상태 파일 접근·로그 없이 조용히 None 을 반환한다."""
    bucket = FakeBucket()
    called = []
    bucket.hooks.append(lambda op, name: called.append((op, name)))
    caplog.set_level(logging.DEBUG, logger=batch_alert.logger.name)

    res = batch_alert.notify_batch_run("exec-1", T0, _failed_outcome(), env={}, bucket=bucket)

    assert res is None
    assert called == []
    assert caplog.records == []


# ============================================================
# 로컬 루프백 HTTP 서버 전송 및 웹훅 URL·토큰 스크러빙 검증
# ============================================================

def _start_local_server(status_code: int = 200, extra_headers: dict | None = None):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            received.append({"path": self.path, "content_type": self.headers.get("Content-Type"), "body": body})
            self.send_response(status_code)
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, format, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    return server, thread, f"http://{host}:{port}/hooks/{WEBHOOK_TOKEN}", received


def test_send_to_mattermost_against_local_http_server_success_and_error_scrubbing():
    """로컬 루프백 HTTP 서버로 200 전송·302 거부·500 오류를 검증하며 예외에 웹훅 URL·토큰이 절대 노출되지 않는다."""
    # 1) 200 OK + 한글 + 서로게이트 방어
    server, thread, url, received = _start_local_server(200)
    try:
        batch_alert.send_to_mattermost(url, "한글 알림 \ud83d 테스트")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    assert len(received) == 1
    assert received[0]["content_type"] == "application/json"
    decoded = json.loads(received[0]["body"].decode("utf-8"))
    assert "한글 알림" in decoded["text"]

    # 2) 302 Redirect -> 따라가지 않고 NotifyError("HTTP 302")
    server, thread, url, _ = _start_local_server(302, {"Location": "http://127.0.0.1/"})
    try:
        with pytest.raises(batch_alert.NotifyError) as exc_info:
            batch_alert.send_to_mattermost(url, "msg")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    assert str(exc_info.value) == "HTTP 302"
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert WEBHOOK_TOKEN not in str(exc_info.value)

    # 3) 500 Internal Server Error -> NotifyError("HTTP 500")
    server, thread, url, _ = _start_local_server(500)
    try:
        with pytest.raises(batch_alert.NotifyError) as exc_info:
            batch_alert.send_to_mattermost(url, "msg")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    assert str(exc_info.value) == "HTTP 500"
    assert WEBHOOK_TOKEN not in str(exc_info.value)

    # 4) 잘못된 스킴 거부 및 make_sender repr 비노출
    with pytest.raises(batch_alert.NotifyError, match="InvalidWebhookURL"):
        batch_alert.send_to_mattermost("file:///etc/passwd", "msg")
    sender = batch_alert.make_sender(WEBHOOK_SECRET)
    assert WEBHOOK_TOKEN not in repr(sender)
    assert WEBHOOK_SECRET not in repr(sender)


def test_clean_scrubs_webhook_url_token_truncated_prefix_and_query_strings():
    """오류 문구 속 웹훅 URL(대소문자·잘린 앞부분 포함), 토큰, 쿼리 파라미터, 짝 없는 서로게이트를 모두 정리한다."""
    dirty = (
        f"post failed for {WEBHOOK_SECRET}?foo=bar and token={WEBHOOK_TOKEN} "
        f"and cut {WEBHOOK_SECRET[:30]}… and https://api.example.com/v1?key=SECRET123 \ud83d `tick`"
    )
    cleaned = batch_alert._clean(dirty, limit=200, webhook_url=WEBHOOK_SECRET)

    assert WEBHOOK_SECRET not in cleaned
    assert WEBHOOK_TOKEN not in cleaned
    assert "SECRET123" not in cleaned
    assert "`" not in cleaned
    cleaned.encode("utf-8")  # 유효한 UTF-8 보장


# ============================================================
# I2-1 Stage 3: 요약 조기 중단 알림 · 서명 중복/분리 · 스크러빙 · 복구
# ============================================================

def _aborted_outcome(
    *,
    reason_code: str = "daily_quota_exhausted",
    reason: str = "일일 할당량 소진: 429 Daily limit reached",
    reused: int = 115,
    summarized: int = 40,
    failed: int = 1,
    aborted: int = 85,
    failed_urls: tuple = ("https://zdnet.co.kr/view/?no=202612310001",),
    failed_section: str | None = None,
):
    items = [
        runner.ItemResult("zdnet_semiconductor", "zdnet", "반도체", runner.SAVED, article_count=20),
    ]
    if failed_section:
        items.append(
            runner.ItemResult(failed_section, "thelec", "배터리", runner.FAILED, stage="crawl", error="TimeoutError: slow")
        )
    summary = news_summarizer.SummaryRunResult(
        counts=Counter(read=reused + summarized + failed + aborted, reused=reused, summarized=summarized, failed=failed, aborted=aborted),
        output_path="/tmp/summarized_news.json",
        failed_urls=failed_urls,
        aborted=True,
        abort_reason_code=reason_code,
        abort_reason=reason,
    )
    err = f"요약 조기 중단({reason_code}): {reason}"
    res = runner.RunResult(date="20261231", items=items, summary_result=summary, summary_error=err)
    return runner.RunOutcome(exit_code=1, result=res, error=err)


def test_summary_abort_deduplicates_same_reason_separates_different_reasons_and_recovers():
    """동일 사유 코드의 요약 조기 중단은 1회만 알리고(summary_warn 미중복), 다른 사유는 새로 알리며, 정상 완료 시 복구 알림을 보낸다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    # 0) 초기 정상 실행
    batch_alert.finish_batch_run(store, batch_alert.describe_run("exec-0", T0, _ok_outcome()), send=sent.append, now=T0)
    sent.clear()

    # 1) 첫 번째 요약 조기 중단 (daily_quota_exhausted) -> [실패] 1건만 발송, summary_warn 없음
    t1 = T0 + dt.timedelta(days=1)
    res1 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", t1, _aborted_outcome()),
        send=sent.append,
        now=t1,
    )
    assert res1.notices == 1
    assert len(sent) == 1
    assert "[실패] 테크 뉴스 요약 조기 중단" in sent[0]
    assert "daily_quota_exhausted" in sent[0]
    assert "재사용 115건, 신규 40건 저장·업로드 완료 (중단 미요약 85건, 단건 실패 1건)" in sent[0]
    assert "https://zdnet.co.kr/view/?no=202612310001" in sent[0]

    # 2) 다음 날 동일 사유(daily_quota_exhausted) 반복 -> 중복 억제 (알림 0건, streak=2)
    sent.clear()
    t2 = t1 + dt.timedelta(days=1)
    res2 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-2", t2, _aborted_outcome(reused=100, summarized=10, aborted=90)),
        send=sent.append,
        now=t2,
    )
    assert res2.notices == 0
    assert sent == []

    # 3) 다른 사유(0건 중단 GeminiCircuitOpenError: [permission_or_billing]) -> 별도 서명으로 새 알림 (streak=3)
    t3 = t2 + dt.timedelta(days=1)
    zero_abort = _failed_outcome("GeminiCircuitOpenError: [permission_or_billing] 403 billing disabled")
    res3 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-3", t3, zero_abort),
        send=sent.append,
        now=t3,
    )
    assert res3.notices == 1
    assert len(sent) == 1
    assert "permission_or_billing" in sent[0]

    # 4) 정상 완료 -> [복구] 알림 (3회 이어졌습니다)
    sent.clear()
    t4 = t3 + dt.timedelta(days=1)
    batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-4", t4, _ok_outcome()),
        send=sent.append,
        now=t4,
    )
    assert len(sent) == 1
    assert "[복구]" in sent[0]
    assert "3회 이어졌습니다" in sent[0]


def test_summary_abort_with_section_failure_and_secret_scrubbing():
    """일부 섹션 실패와 요약 조기 중단이 함께 나면 OUTCOME_FAILED 로 처리하고 실패 섹션과 시크릿 스크러빙을 모두 적용한다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []
    batch_alert.finish_batch_run(store, batch_alert.describe_run("exec-0", T0, _ok_outcome()), send=sent.append, now=T0)
    sent.clear()

    t1 = T0 + dt.timedelta(days=1)
    outcome = _aborted_outcome(
        reason_code="auth_error",
        reason=f"401 bad key near {WEBHOOK_SECRET} and token {WEBHOOK_TOKEN}",
        failed_urls=("https://zdnet.co.kr/view/?no=77&api_key=LEAKED_KEY", WEBHOOK_SECRET),
        failed_section="thelec_battery",
    )
    run = batch_alert.describe_run("exec-1", t1, outcome, webhook_url=WEBHOOK_SECRET)
    assert run.outcome == batch_alert.OUTCOME_FAILED

    batch_alert.finish_batch_run(store, run, send=sent.append, now=t1, webhook_url=WEBHOOK_SECRET)
    assert len(sent) == 1
    assert "[실패] 테크 뉴스 요약 조기 중단" in sent[0]
    assert "thelec_battery" in sent[0]
    assert "https://zdnet.co.kr/view/?no=77" in sent[0]
    assert "LEAKED_KEY" not in sent[0]
    assert WEBHOOK_SECRET not in sent[0]
    assert WEBHOOK_TOKEN not in sent[0]


# ============================================================
# F1-2 Stage 3: 크롤러 구조 변경·품질 이상 판정 및 [수집 경고] (crawl_warn)
# ============================================================

def _custom_outcome(
    items: list[runner.ItemResult],
    *,
    date: str = "20270101",
    only_summary: bool = False,
    summarized: int = 4,
    reused: int = 2,
    failed: int = 0,
    exit_code: int = 0,
    error: str = "",
):
    summary = news_summarizer.SummaryRunResult(
        counts=Counter(read=summarized + reused + failed, summarized=summarized, reused=reused, failed=failed, no_content=0),
        output_path="/tmp/summarized_news.json",
    )
    res = runner.RunResult(date=date, only_summary=only_summary, items=items, summary_result=summary)
    return runner.RunOutcome(exit_code=exit_code, result=res, error=error)


def _seed_v1_ok_state(bucket: FakeBucket, *, include_zero_streaks: bool = True, zero_streaks: dict | None = None):
    last_run = {
        "run_id": "exec-0",
        "started_at": "2026-12-31T09:00:00Z",
        "status": "ok",
        "signature": "ok",
        "failed_sections": [],
        "section_streaks": {},
        "streak": 0,
        "since": None,
    }
    if include_zero_streaks:
        last_run["zero_article_streaks"] = dict(zero_streaks or {})
    state = {"version": 1, "last_run": last_run, "pending": []}
    bucket.put(batch_alert.STATE_BLOB, json.dumps(state))


def test_load_crawl_anomaly_config_defaults_valid_boundaries_and_invalid_fallbacks(caplog):
    """4종 CRAWLER_* 환경 변수의 기본값·정상 경계값·비정상값 WARNING 폴백 및 conftest 격리를 검증한다."""
    import os

    for env_name in (
        batch_alert.ENV_ZERO_ARTICLE_STREAK,
        batch_alert.ENV_UNUSABLE_CONTENT_RATIO,
        batch_alert.ENV_UNUSABLE_MIN_ARTICLES,
        batch_alert.ENV_UNUSABLE_MIN_COUNT,
    ):
        assert env_name not in os.environ

    caplog.set_level(logging.WARNING, logger=batch_alert.logger.name)
    defaults = batch_alert.load_crawl_anomaly_config(
        env={
            batch_alert.ENV_ZERO_ARTICLE_STREAK: "   ",
            batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "",
        }
    )
    assert defaults == batch_alert.CrawlAnomalyConfig(
        zero_article_streak=1,
        unusable_content_ratio=0.30,
        unusable_min_articles=3,
        unusable_min_count=2,
    )
    assert caplog.records == []

    custom = batch_alert.load_crawl_anomaly_config(
        env={
            batch_alert.ENV_ZERO_ARTICLE_STREAK: "0",
            batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "0.0",
            batch_alert.ENV_UNUSABLE_MIN_ARTICLES: "1",
            batch_alert.ENV_UNUSABLE_MIN_COUNT: "1",
        }
    )
    assert custom == batch_alert.CrawlAnomalyConfig(0, 0.0, 1, 1)

    upper = batch_alert.load_crawl_anomaly_config(
        env={
            batch_alert.ENV_ZERO_ARTICLE_STREAK: "3",
            batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "1.0",
            batch_alert.ENV_UNUSABLE_MIN_ARTICLES: "5",
            batch_alert.ENV_UNUSABLE_MIN_COUNT: "4",
        }
    )
    assert upper == batch_alert.CrawlAnomalyConfig(3, 1.0, 5, 4)
    assert caplog.records == []

    invalid_cases = [
        {batch_alert.ENV_ZERO_ARTICLE_STREAK: "-1"},
        {batch_alert.ENV_ZERO_ARTICLE_STREAK: "abc"},
        {batch_alert.ENV_ZERO_ARTICLE_STREAK: "1.5"},
        {batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "-0.01"},
        {batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "1.01"},
        {batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "nan"},
        {batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "inf"},
        {batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "-inf"},
        {batch_alert.ENV_UNUSABLE_CONTENT_RATIO: "nope"},
        {batch_alert.ENV_UNUSABLE_MIN_ARTICLES: "0"},
        {batch_alert.ENV_UNUSABLE_MIN_ARTICLES: "-3"},
        {batch_alert.ENV_UNUSABLE_MIN_ARTICLES: "bad"},
        {batch_alert.ENV_UNUSABLE_MIN_COUNT: "0"},
        {batch_alert.ENV_UNUSABLE_MIN_COUNT: "-2"},
        {batch_alert.ENV_UNUSABLE_MIN_COUNT: "2.5"},
    ]
    for env_case in invalid_cases:
        caplog.clear()
        parsed = batch_alert.load_crawl_anomaly_config(env=env_case)
        assert parsed == batch_alert.CrawlAnomalyConfig()
        assert len(caplog.records) == 1


def test_describe_run_populates_section_stats_only_for_succeeded_crawl_items_and_scrubs():
    """describe_run 은 크롤링 성공(SAVED/EMPTY) 섹션만 스크러빙해 section_stats 에 담고 FAILED·only_summary 는 제외한다."""
    items = [
        runner.ItemResult(
            f"thelec_{WEBHOOK_TOKEN}",
            "thelec",
            "배터리",
            runner.EMPTY,
            article_count=0,
            list_anomaly=f"err {WEBHOOK_SECRET}?k=1 `tick`",
        ),
        runner.ItemResult(
            "etnews_electronics",
            "etnews",
            "전자",
            runner.SAVED,
            article_count=10,
            empty_content_count=1,
            content_failure_count=4,
            guard_blocked=True,
        ),
        runner.ItemResult(
            "zdnet_semiconductor",
            "zdnet",
            "반도체",
            runner.FAILED,
            article_count=0,
            stage="upload",
            error="upload failed",
            list_anomaly="list_fetch_failed",
        ),
    ]
    outcome = _custom_outcome(items, exit_code=1, error="실패 섹션 1건(zdnet_semiconductor)")
    run = batch_alert.describe_run("exec-1", T0, outcome, webhook_url=WEBHOOK_SECRET)

    assert len(run.failed_sections) == 1
    assert run.failed_sections[0].section_key == "zdnet_semiconductor"
    assert len(run.section_stats) == 2
    assert run.section_stats[0].section_key == "thelec_"
    assert WEBHOOK_TOKEN not in run.section_stats[0].section_key
    assert WEBHOOK_SECRET not in run.section_stats[0].list_anomaly
    assert WEBHOOK_TOKEN not in run.section_stats[0].list_anomaly
    assert "`" not in run.section_stats[0].list_anomaly
    assert run.section_stats[1] == batch_alert.SectionCollectStats(
        section_key="etnews_electronics",
        article_count=10,
        empty_content_count=1,
        content_failure_count=4,
        guard_blocked=True,
        list_anomaly="",
    )
    assert run.section_stats[1].unusable_content_count == 5

    only_summary_run = batch_alert.describe_run(
        "exec-2",
        T0,
        _custom_outcome(items, only_summary=True, exit_code=0),
        webhook_url=WEBHOOK_SECRET,
    )
    assert only_summary_run.only_summary is True
    assert only_summary_run.section_stats == ()


def test_crawl_warn_reproduces_20270101_zero_article_incident_with_exit_0():
    """2027-01-01 재현: 전 섹션 예외 없음(outcome=ok)이지만 디일렉 2개 섹션 0건 시 [수집 경고] 1건과 streaks 를 저장한다."""
    bucket = FakeBucket()
    _seed_v1_ok_state(bucket)
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    t_incident = dt.datetime(2027, 1, 1, 9, 3, tzinfo=UTC)  # 2027-01-01 18:03 KST
    items = [
        runner.ItemResult("thelec_semiconductor", "thelec", "반도체", runner.SAVED, article_count=2),
        runner.ItemResult("thelec_battery", "thelec", "배터리", runner.EMPTY, article_count=0, list_anomaly=""),
        runner.ItemResult(
            "thelec_defense_energy",
            "thelec",
            "방산에너지",
            runner.EMPTY,
            article_count=0,
            list_anomaly="list_container_missing",
        ),
    ]
    run = batch_alert.describe_run("tech-news-crawler-q9dff", t_incident, _custom_outcome(items, date="20270101"))
    assert run.outcome == batch_alert.OUTCOME_OK

    res = batch_alert.finish_batch_run(store, run, send=sent.append, now=t_incident)
    assert res == batch_alert.FinishResult("sent", notices=1, sent=1, pending=0, state="saved")
    assert len(sent) == 1
    assert "#### [수집 경고] 테크 뉴스 크롤러 구조 변경·품질 이상 감지 (2027-01-01 18:03 KST)" in sent[0]
    assert "- 기사 0건 섹션 (2개):" in sent[0]
    assert "`thelec_battery`: 기사 0건 (기간 내 일치 기사 없음 — 날짜 파싱 변경 또는 휴일 확인)" in sent[0]
    assert "`thelec_defense_energy`: 기사 0건 (목록 컨테이너 미발견 — HTML 구조 변경 의심)" in sent[0]
    assert "2회 연속" not in sent[0]
    assert "- 실행: `tech-news-crawler-q9dff` · 기준 일자 `20270101`" in sent[0]

    saved = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved["last_run"]["zero_article_streaks"] == {
        "thelec_battery": 1,
        "thelec_defense_energy": 1,
    }


def test_zero_article_streak_threshold_2_accumulates_alerts_and_resets_and_0_disables():
    """streak=2 는 1회차 무알림(카운터 저장) -> 2회차 (2회 연속) 경고 -> 정상 복귀 시 리셋하며, streak=0 은 0건 경고를 끈다."""
    bucket = FakeBucket()
    _seed_v1_ok_state(bucket)
    store = batch_alert.AlertStateStore(bucket=bucket)
    cfg2 = batch_alert.CrawlAnomalyConfig(zero_article_streak=2)
    sent = []

    zero_items = [
        runner.ItemResult(
            "thelec_battery",
            "thelec",
            "배터리",
            runner.EMPTY,
            article_count=0,
            list_anomaly="list_fetch_failed",
        ),
    ]

    # 1회차: 경고 없음, streaks={"thelec_battery": 1} 저장
    t1 = T0 + dt.timedelta(days=1)
    res1 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-1", t1, _custom_outcome(zero_items)),
        send=sent.append,
        now=t1,
        anomaly_config=cfg2,
    )
    assert res1 == batch_alert.FinishResult("none", notices=0, sent=0, pending=0, state="saved")
    assert sent == []
    saved1 = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved1["last_run"]["zero_article_streaks"] == {"thelec_battery": 1}

    # 2회차: 2회 연속 경고 발송
    t2 = t1 + dt.timedelta(days=1)
    res2 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-2", t2, _custom_outcome(zero_items)),
        send=sent.append,
        now=t2,
        anomaly_config=cfg2,
    )
    assert res2 == batch_alert.FinishResult("sent", notices=1, sent=1, pending=0, state="saved")
    assert len(sent) == 1
    assert "`thelec_battery`: 기사 0건 (2회 연속, 목록 1쪽 요청 실패)" in sent[0]

    # 3회차: 1건 이상 수집 -> 카운터 리셋
    sent.clear()
    t3 = t2 + dt.timedelta(days=1)
    recovered_items = [
        runner.ItemResult("thelec_battery", "thelec", "배터리", runner.SAVED, article_count=3),
    ]
    res3 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-3", t3, _custom_outcome(recovered_items)),
        send=sent.append,
        now=t3,
        anomaly_config=cfg2,
    )
    assert res3 == batch_alert.FinishResult("none", notices=0, sent=0, pending=0, state="saved")
    assert sent == []
    saved3 = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved3["last_run"]["zero_article_streaks"] == {}

    # CRAWLER_ZERO_ARTICLE_STREAK=0 -> 0건 경고 비활성화
    cfg0 = batch_alert.CrawlAnomalyConfig(zero_article_streak=0)
    t4 = t3 + dt.timedelta(days=1)
    res4 = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-4", t4, _custom_outcome(zero_items)),
        send=sent.append,
        now=t4,
        anomaly_config=cfg0,
    )
    assert res4.notices == 0
    assert sent == []


@pytest.mark.parametrize(
    "stat, config, expect_alert",
    [
        # 20건 중 회원 전용 1건(5%) -> 무알림
        (batch_alert.SectionCollectStats("thelec_semiconductor", 20, empty_content_count=1), None, False),
        # 3건 중 회원 전용 1건(33.3%, unusable=1 < min_count=2) -> 오탐 억제
        (batch_alert.SectionCollectStats("thelec_semiconductor", 3, empty_content_count=1), None, False),
        # 10건 중 수집 실패 문구 3건(30.0%, >= 3, >= 2) -> 경고 발송
        (batch_alert.SectionCollectStats("etnews_electronics", 10, content_failure_count=3), None, True),
        # 10건 중 빈 본문 2 + 실패 문구 1 = 3건(30.0%) -> 경고 발송
        (batch_alert.SectionCollectStats("etnews_it", 10, empty_content_count=2, content_failure_count=1), None, True),
        # 소표본 2건 중 2건 모두 실패 문구(100%, 조건 B) -> 경고 발송
        (batch_alert.SectionCollectStats("zdnet_battery", 2, content_failure_count=2), None, True),
        # 소표본 1건 중 1건 실패 문구(100%, 조건 B) -> 경고 발송
        (batch_alert.SectionCollectStats("zdnet_battery", 1, content_failure_count=1), None, True),
        # 소표본 2건 중 2건 모두 빈 본문(회원 전용) -> 조건 A(article_count < 3) 오탐 억제
        (batch_alert.SectionCollectStats("thelec_battery", 2, empty_content_count=2), None, False),
        # guard_blocked=True (비율 15% < 30%) -> 경고 발송
        (batch_alert.SectionCollectStats("etnews_electronics", 20, content_failure_count=3, guard_blocked=True), None, True),
        # ratio=0 비활성화: 조건 A / 조건 B 모두 미발동
        (
            batch_alert.SectionCollectStats("etnews_electronics", 10, content_failure_count=10),
            batch_alert.CrawlAnomalyConfig(unusable_content_ratio=0.0),
            False,
        ),
        (
            batch_alert.SectionCollectStats("zdnet_battery", 2, content_failure_count=2),
            batch_alert.CrawlAnomalyConfig(unusable_content_ratio=0.0),
            False,
        ),
        # ratio=0 이어도 guard_blocked=True 는 발동
        (
            batch_alert.SectionCollectStats("etnews_electronics", 10, content_failure_count=1, guard_blocked=True),
            batch_alert.CrawlAnomalyConfig(unusable_content_ratio=0.0),
            True,
        ),
    ],
)
def test_evaluate_crawl_anomalies_content_thresholds_and_guard_blocked(stat, config, expect_alert):
    """비정상 본문 비율 경계값·소표본 오탐 방지·소표본 전원 실패 문구·guard_blocked 판정을 검증한다."""
    report = batch_alert.evaluate_crawl_anomalies((stat,), {}, config)
    assert bool(report.content_anomalies) is expect_alert
    assert report.has_anomalies is expect_alert


def test_crawl_warn_formats_all_list_anomaly_labels_content_details_and_truncates_over_max():
    """목록 이상 4종 라벨, 본문 이상 내역(빈 본문/실패 문구/차단), MAX_LISTED_SECTIONS 초과 요약을 정확히 포맷한다."""
    zero_items = [
        runner.ItemResult("sec_0", "thelec", "반도체", runner.EMPTY, article_count=0, list_anomaly="list_fetch_failed"),
        runner.ItemResult("sec_1", "thelec", "배터리", runner.EMPTY, article_count=0, list_anomaly="list_container_missing"),
        runner.ItemResult("sec_2", "thelec", "방산에너지", runner.EMPTY, article_count=0, list_anomaly="section_mismatch"),
        runner.ItemResult("sec_3", "zdnet", "반도체", runner.EMPTY, article_count=0, list_anomaly=""),
        *[
            runner.ItemResult(f"sec_{i}", "etnews", "IT", runner.EMPTY, article_count=0)
            for i in range(4, 12)
        ],
    ]
    content_items = [
        runner.ItemResult(
            "c_0",
            "etnews",
            "전자",
            runner.SAVED,
            article_count=18,
            empty_content_count=0,
            content_failure_count=15,
            guard_blocked=True,
        ),
        *[
            runner.ItemResult(
                f"c_{i}",
                "zdnet",
                "반도체",
                runner.SAVED,
                article_count=10,
                empty_content_count=1,
                content_failure_count=3,
            )
            for i in range(1, 11)
        ],
    ]

    run = batch_alert.describe_run("exec-fmt", T0, _custom_outcome(zero_items + content_items, date="20270101"))
    entry, notices = batch_alert.record_run(batch_alert.empty_state(), run, now=T0)
    assert len(notices) == 1
    assert notices[0]["kind"] == "crawl_warn"
    assert notices[0]["id"].endswith("-crawl_warn")

    text = notices[0]["text"]
    assert "- 기사 0건 섹션 (12개):" in text
    assert "`sec_0`: 기사 0건 (목록 1쪽 요청 실패)" in text
    assert "`sec_1`: 기사 0건 (목록 컨테이너 미발견 — HTML 구조 변경 의심)" in text
    assert "`sec_2`: 기사 0건 (요청 섹션 불일치 — 리다이렉트·섹션 코드 확인)" in text
    assert "`sec_3`: 기사 0건 (기간 내 일치 기사 없음 — 날짜 파싱 변경 또는 휴일 확인)" in text
    assert "`sec_10`" not in text
    assert "그 밖 2개 섹션" in text

    assert "- 본문 이상 섹션 (11개):" in text
    assert "`c_0`: 비정상 본문 15/18건 (83.3% — 빈 본문 0건, 수집 실패 문구 15건, 연속 실패 차단 발동)" in text
    assert "`c_1`: 비정상 본문 4/10건 (40.0% — 빈 본문 1건, 수집 실패 문구 3건)" in text
    assert "`c_10`" not in text
    assert "그 밖 1개 섹션" in text
    assert entry["zero_article_streaks"]["sec_0"] == 1


def test_partial_failure_excludes_failed_section_from_crawl_warn_and_partial_run_preserves_other_streaks():
    """FAILED 섹션은 partial 에만 나오고 crawl_warn 에 중복되지 않으며, 부분 실행·only_summary 시 미대상 섹션 streaks 를 보존한다."""
    bucket = FakeBucket()
    _seed_v1_ok_state(
        bucket,
        zero_streaks={
            "zdnet_semiconductor": 1,
            "etnews_it": 2,
            "bad_zero": 0,
            "bad_bool": True,
            "bad_str": "3",
        },
    )
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    # --media thelec 부분 실행: thelec_battery 는 FAILED(0건), thelec_defense_energy 는 EMPTY(0건)
    t1 = T0 + dt.timedelta(days=1)
    items = [
        runner.ItemResult("thelec_semiconductor", "thelec", "반도체", runner.SAVED, article_count=5),
        runner.ItemResult(
            "thelec_battery",
            "thelec",
            "배터리",
            runner.FAILED,
            article_count=0,
            stage="upload",
            error="gcs fail",
            list_anomaly="list_fetch_failed",
        ),
        runner.ItemResult("thelec_defense_energy", "thelec", "방산에너지", runner.EMPTY, article_count=0),
    ]
    run1 = batch_alert.describe_run(
        "exec-partial",
        t1,
        _custom_outcome(items, exit_code=1, error="실패 섹션 1건(thelec_battery)"),
    )
    res1 = batch_alert.finish_batch_run(store, run1, send=sent.append, now=t1)
    assert res1.notices == 2
    partial_msg = next(m for m in sent if "[부분 실패]" in m)
    warn_msg = next(m for m in sent if "[수집 경고]" in m)
    assert "thelec_battery" in partial_msg
    assert "thelec_battery" not in warn_msg
    assert "thelec_defense_energy" in warn_msg

    saved1 = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved1["last_run"]["zero_article_streaks"] == {
        "zdnet_semiconductor": 1,
        "etnews_it": 2,
        "thelec_defense_energy": 1,
    }

    # --only-summary 실행: 크롤링 미수행이므로 crawl_warn 미발송, 기존 zero_article_streaks 보존
    sent.clear()
    t2 = t1 + dt.timedelta(hours=1)
    run2 = batch_alert.describe_run("exec-summary", t2, _custom_outcome([], only_summary=True, exit_code=0))
    res2 = batch_alert.finish_batch_run(store, run2, send=sent.append, now=t2)
    assert res2.notices == 1  # recovered only (no crawl_warn)
    assert "[복구]" in sent[0]
    assert not any("[수집 경고]" in m for m in sent)
    saved2 = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved2["last_run"]["zero_article_streaks"] == {
        "zdnet_semiconductor": 1,
        "etnews_it": 2,
        "thelec_defense_energy": 1,
    }


def test_legacy_v1_state_without_zero_article_streaks_stays_unchanged_on_normal_run():
    """zero_article_streaks 키가 없는 기존 v1 상태 파일 읽기 후 정상 실행 시 state=unchanged 로 불필요한 GCS 쓰기 0회를 유지한다."""
    bucket = FakeBucket()
    _seed_v1_ok_state(bucket, include_zero_streaks=False)
    gen_before = bucket.objects[batch_alert.STATE_BLOB]["generation"]
    store = batch_alert.AlertStateStore(bucket=bucket)
    sent = []

    res = batch_alert.finish_batch_run(
        store,
        batch_alert.describe_run("exec-normal", T0, _ok_outcome()),
        send=sent.append,
        now=T0,
    )

    assert res == batch_alert.FinishResult("none", notices=0, sent=0, pending=0, state="unchanged")
    assert sent == []
    assert bucket.objects[batch_alert.STATE_BLOB]["generation"] == gen_before


def test_crawl_warn_offline_queue_and_local_http_webhook_scrubbing(caplog):
    """오프라인 시 crawl_warn 보관 후 평일 재전송 및 로컬 HTTP 서버 전송에서 웹훅 URL·토큰 0 노출을 검증한다."""
    bucket = FakeBucket()
    store = batch_alert.AlertStateStore(bucket=bucket)

    # 1) 오프라인(HTTP 500) -> enabled + crawl_warn 2건 보관, 로그·상태 파일에 웹훅 URL·토큰 0 노출
    server500, thread500, url500, _ = _start_local_server(500)
    caplog.set_level(logging.INFO, logger=batch_alert.logger.name)
    try:
        items = [
            runner.ItemResult(
                f"thelec_{WEBHOOK_TOKEN}",
                "thelec",
                "배터리",
                runner.EMPTY,
                article_count=0,
                list_anomaly=f"bad {url500}",
            ),
        ]
        res1 = batch_alert.notify_batch_run(
            f"exec-{WEBHOOK_TOKEN}",
            T0,
            _custom_outcome(items, date="20270101"),
            env={batch_alert.WEBHOOK_ENV: url500},
            store=store,
            now=T0,
        )
    finally:
        server500.shutdown()
        server500.server_close()
        thread500.join(timeout=2)

    assert res1 == batch_alert.FinishResult("stored", notices=2, sent=0, pending=2, state="saved")
    raw_state = bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8")
    assert url500 not in raw_state
    assert WEBHOOK_TOKEN not in raw_state
    for rec in caplog.records:
        msg = rec.getMessage()
        assert url500 not in msg
        assert WEBHOOK_TOKEN not in msg

    # 2) 다음 평일(HTTP 200) -> 보관된 enabled + crawl_warn 2건 순서대로 전송, 토큰 0 노출
    server200, thread200, url200, received = _start_local_server(200)
    t_mon = T0 + dt.timedelta(days=2)
    try:
        res2 = batch_alert.notify_batch_run(
            "exec-mon",
            t_mon,
            _ok_outcome(),
            env={batch_alert.WEBHOOK_ENV: url200},
            store=store,
            now=t_mon,
        )
    finally:
        server200.shutdown()
        server200.server_close()
        thread200.join(timeout=2)

    assert res2 == batch_alert.FinishResult("sent", notices=0, sent=2, pending=0, state="saved")
    assert len(received) == 2
    payload0 = json.loads(received[0]["body"].decode("utf-8"))["text"]
    payload1 = json.loads(received[1]["body"].decode("utf-8"))["text"]
    assert "알림이 켜졌습니다" in payload0
    assert "기사 0건·본문 이상" in payload0
    assert "[수집 경고]" in payload1
    assert WEBHOOK_TOKEN not in payload0
    assert WEBHOOK_TOKEN not in payload1
    assert url500 not in payload1
    assert url200 not in payload1
