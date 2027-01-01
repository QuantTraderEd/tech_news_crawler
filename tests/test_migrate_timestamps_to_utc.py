import os
import sys
import copy
import json

import pytest

PJT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPTS_DIR = os.path.join(PJT_HOME, "scripts")
if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)

import migrate_timestamps_to_utc as mig  # noqa: E402


class _FakeBlob:
    def __init__(self, bucket, name: str, data: bytes = b"", generation: int = 1):
        self._bucket = bucket
        self.name = name
        self.generation = generation
        self._data = data
        self.uploads = []

    def exists(self) -> bool:
        return self.name in self._bucket.blobs

    def download_as_bytes(self) -> bytes:
        return self._bucket.blobs[self.name]._data

    def upload_from_string(self, content: bytes, content_type: str = "", if_generation_match=None):
        current = self._bucket.blobs.get(self.name)
        current_gen = current.generation if current else 0
        if if_generation_match is not None and current_gen != if_generation_match:
            raise RuntimeError(f"generation mismatch: expected {if_generation_match}, got {current_gen}")
        new_blob = _FakeBlob(self._bucket, self.name, data=content, generation=current_gen + 1)
        self._bucket.blobs[self.name] = new_blob
        self._bucket.upload_calls.append((self.name, content_type, if_generation_match))


class _FakeBucket:
    def __init__(self, name: str = "test-bucket"):
        self.name = name
        self.blobs: dict[str, _FakeBlob] = {}
        self.upload_calls = []
        self.copy_calls = []

    def put_json(self, name: str, data, generation: int = 1):
        raw = json.dumps(data, ensure_ascii=False, indent=4).encode("utf-8")
        self.blobs[name] = _FakeBlob(self, name, data=raw, generation=generation)

    def blob(self, name: str) -> _FakeBlob:
        if name in self.blobs:
            return self.blobs[name]
        return _FakeBlob(self, name)

    def list_blobs(self, prefix: str = ""):
        return [b for name, b in sorted(self.blobs.items()) if name.startswith(prefix)]

    def copy_blob(self, src_blob: _FakeBlob, dst_bucket, dst_name: str):
        copied = _FakeBlob(dst_bucket, dst_name, data=src_blob._data, generation=1)
        dst_bucket.blobs[dst_name] = copied
        self.copy_calls.append((src_blob.name, dst_name))
        return copied


def test_is_target_news_file():
    assert mig.is_target_news_file("zdnet_semiconductor_articles.json") is True
    assert mig.is_target_news_file("thelec_automotive_articles.json") is True
    assert mig.is_target_news_file("summarized_news.json") is True
    assert mig.is_target_news_file("BenBajarin_posts.json") is False
    assert mig.is_target_news_file("summarized_posts_agg.json") is False
    assert mig.is_target_news_file("telegram_d_ticker_20261231.json") is False


def test_convert_articles_kst_to_utc_preserves_key_order_and_scheduled_mod():
    items = [
        {
            "title": "새벽 기사",
            "url": "https://zdnet.co.kr/view/?no=1",
            "published_date": "2026-12-31",
            "published_at": "2026-12-31T08:50:23+09:00",
            "modified_at": "2026-12-31T12:08:22+09:00",
            "author": "홍길동",
            "content": "본문 내용",
        },
        {
            "title": "예약 발행 기사",
            "url": "https://www.etnews.com/2",
            "published_date": "2026-12-31",
            "published_at": "2026-12-31T10:00:00+09:00",
            "modified_at": "2026-12-31T08:43:06+09:00",
            "content": "예약 본문",
        },
        {
            "title": "수정 시각 없음",
            "url": "https://www.etnews.com/3",
            "published_date": "2026-12-31",
            "published_at": "2026-12-31T14:00:00+09:00",
            "modified_at": None,
            "content": "본문3",
        },
    ]
    orig_snapshot = copy.deepcopy(items)

    converted, stats = mig.convert_items_to_utc(items, "zdnet_semiconductor_articles.json")

    assert items == orig_snapshot
    assert stats["changed"] is True
    assert stats["pub_converted"] == 3
    assert stats["mod_converted"] == 2
    assert stats["date_rollovers"] == 1

    assert list(converted[0].keys()) == list(items[0].keys())
    assert converted[0]["published_date"] == "2026-12-30"
    assert converted[0]["published_at"] == "2026-12-30T23:50:23+00:00"
    assert converted[0]["modified_at"] == "2026-12-31T03:08:22+00:00"

    # 예약 발행(modified_at < published_at) 독립 변환 보존
    assert list(converted[1].keys()) == list(items[1].keys())
    assert converted[1]["published_date"] == "2026-12-31"
    assert converted[1]["published_at"] == "2026-12-31T01:00:00+00:00"
    assert converted[1]["modified_at"] == "2026-12-30T23:43:06+00:00"

    assert converted[2]["modified_at"] is None
    assert mig.verify_items_utc(converted, "zdnet_semiconductor_articles.json", backup_items=items) == []


def test_convert_summarized_news_resorts_after_rollover():
    items = [
        {
            "title": "KST 오전 기사(UTC 전날)",
            "date": "2026-12-31",
            "published_at": "2026-12-31T08:00:00+09:00",
            "modified_at": None,
            "url": "https://example.com/z",
            "summary": "요약 Z",
        },
        {
            "title": "KST 오전 10시 기사(UTC 당일)",
            "date": "2026-12-31",
            "published_at": "2026-12-31T10:00:00+09:00",
            "modified_at": "2026-12-31T11:00:00+09:00",
            "url": "https://example.com/a",
            "summary": "요약 A",
        },
    ]

    converted, stats = mig.convert_items_to_utc(items, "summarized_news.json")

    assert stats["changed"] is True
    assert stats["reordered"] is True
    assert stats["date_rollovers"] == 1
    assert [x["url"] for x in converted] == ["https://example.com/a", "https://example.com/z"]
    assert [x["date"] for x in converted] == ["2026-12-31", "2026-12-30"]
    assert mig.verify_items_utc(converted, "summarized_news.json", backup_items=items) == []


def test_convert_is_idempotent_for_utc_items():
    items = [
        {
            "title": "이미 UTC",
            "url": "https://example.com/1",
            "published_date": "2026-12-31",
            "published_at": "2026-12-31T01:00:00+00:00",
            "modified_at": "2026-12-31T02:00:00+00:00",
            "content": "본문",
        }
    ]
    converted, stats = mig.convert_items_to_utc(items, "etnews_it_articles.json")
    assert converted == items
    assert stats["changed"] is False
    assert stats["pub_converted"] == 0
    assert stats["mod_converted"] == 0
    assert stats["date_rollovers"] == 0


def test_immutable_guard_blocks_content_or_summary_diff():
    orig = [
        {
            "title": "원본 제목",
            "url": "https://example.com/1",
            "date": "2026-12-31",
            "published_at": "2026-12-31T01:00:00+00:00",
            "modified_at": None,
            "summary": "원본 요약",
        }
    ]
    tampered = copy.deepcopy(orig)
    tampered[0]["summary"] = "바뀐 요약"

    with pytest.raises(ValueError, match="불변 필드"):
        mig.assert_immutable_fields_unchanged(orig, tampered, "summarized_news.json")


def test_convert_gcs_dry_run_apply_backup_preservation_and_rollback():
    bucket = _FakeBucket()
    raw_articles = [
        {
            "title": "기사 1",
            "url": "https://zdnet.co.kr/view/?no=1",
            "published_date": "2026-12-31",
            "published_at": "2026-12-31T08:30:00+09:00",
            "modified_at": None,
            "author": "기자",
            "content": "본문",
        }
    ]
    bucket.put_json("news_data/20261231/zdnet_semiconductor_articles.json", raw_articles, generation=7)
    bucket.put_json("news_data/20261231/BenBajarin_posts.json", [{"text": "ignored"}], generation=3)

    # 1. Dry-run: 쓰기/백업 0건
    dry = mig.run_convert_kst(bucket, ["20261231"], apply=False)
    assert dry["files_scanned"] == 1
    assert dry["files_changed"] == 1
    assert dry["files_uploaded"] == 0
    assert bucket.upload_calls == []
    assert bucket.copy_calls == []

    # 2. Apply: 백업 생성 후 generation 조건부 업로드
    applied = mig.run_convert_kst(bucket, ["20261231"], apply=True)
    assert applied["files_uploaded"] == 1
    assert applied["backups_created"] == 1
    assert bucket.upload_calls == [("news_data/20261231/zdnet_semiconductor_articles.json", "application/json", 7)]
    backup_key = "news_data_backup/f4_1_utc_20270101/20261231/zdnet_semiconductor_articles.json"
    assert backup_key in bucket.blobs
    original_backup_bytes = bucket.blobs[backup_key]._data

    # 3. Verify 통과
    verified = mig.run_verify(bucket, ["20261231"])
    assert verified["error_count"] == 0
    assert verified["files_with_backup"] == 1

    # 4. 재실행 멱등성: 업로드 0건, 백업 보존
    rerun = mig.run_convert_kst(bucket, ["20261231"], apply=True)
    assert rerun["files_changed"] == 0
    assert rerun["files_uploaded"] == 0
    assert bucket.blobs[backup_key]._data == original_backup_bytes

    # 5. backup_blob_if_absent 는 기존 백업을 덮어쓰지 않음
    src = bucket.blob("news_data/20261231/zdnet_semiconductor_articles.json")
    assert mig.backup_blob_if_absent(bucket, src, backup_key) is False
    assert bucket.blobs[backup_key]._data == original_backup_bytes

    # 6. Rollback 시 원본 바이트 100% 복원
    rb = mig.run_rollback(bucket, ["20261231"], apply=True)
    assert rb["files_restored"] == 1
    assert bucket.blobs["news_data/20261231/zdnet_semiconductor_articles.json"]._data == original_backup_bytes
