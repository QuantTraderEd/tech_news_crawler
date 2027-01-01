"""
과거 뉴스 JSON 의 시각 메타데이터를 UTC(+00:00) 기준으로 전환하는 마이그레이션 스크립트 (F4-1 후속).

현재 지원 모드 (Track A: 이미 KST +09:00 등 시각이 들어 있는 구간 A 오프라인 순수 변환):
  - convert-kst : GCS news_data/{YYYYMMDD}/ 의 *_articles.json 및 summarized_news.json 내
                  published_at·modified_at 을 UTC(+00:00) 로 변환하고 published_date/date 를 동기화한다.
                  summarized_news.json 은 (date, url) 내림차순으로 재정렬한다.
                  기본은 --dry-run 이며, --apply 지정 시에만 최초 원본 백업 후 조건부 업로드한다.
  - verify      : 대상 일자 JSON 의 UTC 형식·일자 정합성·정렬 순서·백업 대비 불변 필드 0 diff 를 검증한다.
  - rollback    : GCS 백업 경로의 최초 원본을 news_data/{YYYYMMDD}/ 로 서버사이드 복원한다.
"""
import os
import sys
import json
import argparse
import datetime as dt
from collections import Counter

from google.cloud import storage

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PJT_HOME = os.path.dirname(SCRIPT_DIR)
SERVICES_DIR = os.path.join(PJT_HOME, "src", "services")
if SERVICES_DIR not in sys.path:
    sys.path.insert(0, SERVICES_DIR)

from news_crawler_common import parse_iso_datetime_utc  # noqa: E402

DEFAULT_BUCKET = "gcs-private-pjt-data"
DEFAULT_NEWS_PREFIX = "news_data"
DEFAULT_BACKUP_PREFIX = "news_data_backup/f4_1_utc_20270101"
DEFAULT_JSON_INDENT = 4


def is_target_news_file(filename: str) -> bool:
    """마이그레이션 대상 뉴스 JSON 파일(*_articles.json 또는 summarized_news.json)인지 판별합니다."""
    return filename.endswith("_articles.json") or filename == "summarized_news.json"


def _date_key_for_file(filename: str) -> str:
    return "date" if filename == "summarized_news.json" else "published_date"


def _immutable_signature(item: dict, filename: str) -> tuple:
    """시각·일자 필드를 제외한 불변 원천 필드 서명."""
    if filename == "summarized_news.json":
        return (
            tuple(sorted(item.keys())),
            item.get("url"),
            item.get("title"),
            item.get("summary"),
        )
    return (
        tuple(sorted(item.keys())),
        item.get("url"),
        item.get("title"),
        item.get("content"),
        item.get("author"),
    )


def assert_immutable_fields_unchanged(original_items: list[dict], updated_items: list[dict], filename: str) -> None:
    """변환·검증 전후로 항목 수, 키 구성, 원문·요약·작성자·URL 이 완전히 동일한지 검증합니다."""
    if len(original_items) != len(updated_items):
        raise ValueError(f"{filename}: 항목 수가 변경되었습니다 ({len(original_items)} -> {len(updated_items)})")

    orig_counter = Counter(_immutable_signature(item, filename) for item in original_items)
    new_counter = Counter(_immutable_signature(item, filename) for item in updated_items)
    if orig_counter != new_counter:
        raise ValueError(f"{filename}: 불변 필드(title/content/author/summary/url/keys) 변경이 감지되었습니다")


def _sort_summarized_news(items: list[dict]) -> list[dict]:
    return sorted(items, key=lambda x: (x.get("date") or "", x.get("url") or ""), reverse=True)


def convert_items_to_utc(items: list[dict], filename: str) -> tuple[list[dict], dict]:
    """
    단일 JSON 파일의 항목 목록을 UTC(+00:00) 기준으로 오프라인 변환합니다.
    - published_at / modified_at 은 parse_iso_datetime_utc() 로 정규화합니다.
    - published_at 이 유효하면 published_date(또는 date) 를 published_at[:10] 으로 동기화합니다.
    - summarized_news.json 은 (date, url) 내림차순으로 재정렬합니다.
    - 불변 필드(title, content, author, summary, url, 키 구성) 변경 시 예외를 발생시킵니다.
    """
    if not isinstance(items, list):
        raise ValueError(f"{filename}: 최상위 JSON 구조가 list 가 아닙니다 ({type(items).__name__})")

    date_key = _date_key_for_file(filename)
    converted: list[dict] = []
    pub_converted = 0
    mod_converted = 0
    date_rollovers = 0
    skipped_no_pub = 0

    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            raise ValueError(f"{filename}[{idx}]: 항목이 dict 가 아닙니다 ({type(item).__name__})")

        new_item = dict(item)
        raw_pub = item.get("published_at")
        if raw_pub is not None:
            if not isinstance(raw_pub, str) or not raw_pub.strip():
                raise ValueError(f"{filename}[{idx}]: published_at 값이 비정상입니다: {raw_pub!r}")
            pub_utc = parse_iso_datetime_utc(raw_pub)
            if pub_utc is None:
                raise ValueError(f"{filename}[{idx}]: published_at 파싱 실패: {raw_pub!r}")
            if pub_utc != raw_pub:
                new_item["published_at"] = pub_utc
                pub_converted += 1
            old_date = item.get(date_key)
            new_date = pub_utc[:10]
            if old_date != new_date:
                new_item[date_key] = new_date
                date_rollovers += 1
        else:
            skipped_no_pub += 1

        raw_mod = item.get("modified_at")
        if raw_mod is not None:
            if not isinstance(raw_mod, str):
                raise ValueError(f"{filename}[{idx}]: modified_at 타입이 비정상입니다: {raw_mod!r}")
            if not raw_mod.strip():
                new_item["modified_at"] = None
                mod_converted += 1
            else:
                mod_utc = parse_iso_datetime_utc(raw_mod)
                if mod_utc is None:
                    raise ValueError(f"{filename}[{idx}]: modified_at 파싱 실패: {raw_mod!r}")
                if mod_utc != raw_mod:
                    new_item["modified_at"] = mod_utc
                    mod_converted += 1

        converted.append(new_item)

    reordered = False
    if filename == "summarized_news.json":
        sorted_items = _sort_summarized_news(converted)
        reordered = sorted_items != converted
        converted = sorted_items

    assert_immutable_fields_unchanged(items, converted, filename)

    changed = converted != items
    stats = {
        "file": filename,
        "item_count": len(items),
        "changed": changed,
        "pub_converted": pub_converted,
        "mod_converted": mod_converted,
        "date_rollovers": date_rollovers,
        "reordered": reordered,
        "skipped_no_pub": skipped_no_pub,
    }
    return converted, stats


def _is_canonical_utc_iso(value: object) -> bool:
    return (
        isinstance(value, str)
        and value.endswith("+00:00")
        and parse_iso_datetime_utc(value) == value
    )


def verify_items_utc(items: list[dict], filename: str, backup_items: list[dict] | None = None) -> list[str]:
    """단일 파일 항목의 UTC 정합성·정렬 순서·백업 대비 불변 필드를 검증해 오류 목록을 돌려줍니다."""
    errors: list[str] = []
    if not isinstance(items, list):
        return [f"{filename}: 최상위 JSON 구조가 list 가 아닙니다 ({type(items).__name__})"]

    date_key = _date_key_for_file(filename)
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            errors.append(f"{filename}[{idx}]: 항목이 dict 가 아닙니다")
            continue

        pub_val = item.get("published_at")
        if pub_val is not None:
            if not _is_canonical_utc_iso(pub_val):
                errors.append(f"{filename}[{idx}]: published_at 이 UTC(+00:00) 형식이 아닙니다: {pub_val!r}")
            elif item.get(date_key) != pub_val[:10]:
                errors.append(
                    f"{filename}[{idx}]: {date_key}({item.get(date_key)!r}) != published_at[:10]({pub_val[:10]!r})"
                )

        mod_val = item.get("modified_at")
        if mod_val is not None and not _is_canonical_utc_iso(mod_val):
            errors.append(f"{filename}[{idx}]: modified_at 이 UTC(+00:00) 형식이 아닙니다: {mod_val!r}")

    if filename == "summarized_news.json":
        sort_keys = [(x.get("date") or "", x.get("url") or "") for x in items if isinstance(x, dict)]
        if sort_keys != sorted(sort_keys, reverse=True):
            errors.append(f"{filename}: (date, url) 내림차순 정렬이 깨졌습니다")

    if backup_items is not None:
        try:
            assert_immutable_fields_unchanged(backup_items, items, filename)
        except ValueError as exc:
            errors.append(str(exc))

    return errors


def iter_date_range(start_date: str, end_date: str) -> list[str]:
    """start_date ~ end_date (YYYYMMDD, 양끝 포함) 날짜 문자열 목록을 돌려줍니다."""
    start = dt.datetime.strptime(start_date, "%Y%m%d").date()
    end = dt.datetime.strptime(end_date, "%Y%m%d").date()
    if end < start:
        raise ValueError(f"end_date({end_date}) 는 start_date({start_date}) 보다 빠를 수 없습니다")
    dates = []
    cur = start
    while cur <= end:
        dates.append(cur.strftime("%Y%m%d"))
        cur += dt.timedelta(days=1)
    return dates


def backup_blob_if_absent(bucket, src_blob, backup_blob_name: str) -> bool:
    """
    백업 blob 이 아직 없을 때만 서버사이드 복사로 최초 원본을 보존합니다.
    이미 백업이 존재하면 덮어쓰지 않고 False 를 돌려줍니다.
    """
    backup_blob = bucket.blob(backup_blob_name)
    if backup_blob.exists():
        return False
    bucket.copy_blob(src_blob, bucket, backup_blob_name)
    return True


def _dump_json_bytes(data) -> bytes:
    return json.dumps(data, ensure_ascii=False, indent=DEFAULT_JSON_INDENT).encode("utf-8")


def _list_target_blobs(bucket, prefix: str) -> list:
    blobs = []
    for blob in bucket.list_blobs(prefix=prefix):
        filename = blob.name[len(prefix):]
        if "/" in filename:
            continue
        if is_target_news_file(filename):
            blobs.append((filename, blob))
    blobs.sort(key=lambda pair: pair[0])
    return blobs


def run_convert_kst(
    bucket,
    dates: list[str],
    *,
    news_prefix: str = DEFAULT_NEWS_PREFIX,
    backup_prefix: str = DEFAULT_BACKUP_PREFIX,
    apply: bool = False,
) -> dict:
    """지정 날짜들의 GCS 뉴스 JSON 을 UTC(+00:00) 로 오프라인 변환합니다."""
    report = {
        "mode": "convert-kst",
        "apply": apply,
        "dates": dates,
        "bucket": bucket.name,
        "news_prefix": news_prefix,
        "backup_prefix": backup_prefix,
        "files_scanned": 0,
        "files_changed": 0,
        "files_uploaded": 0,
        "files_skipped_unchanged": 0,
        "backups_created": 0,
        "backups_existing": 0,
        "total_items": 0,
        "pub_converted": 0,
        "mod_converted": 0,
        "date_rollovers": 0,
        "files": [],
    }

    for ymd in dates:
        prefix = f"{news_prefix}/{ymd}/"
        for filename, blob in _list_target_blobs(bucket, prefix):
            report["files_scanned"] += 1
            generation = blob.generation
            raw_bytes = blob.download_as_bytes()
            items = json.loads(raw_bytes.decode("utf-8"))
            converted, stats = convert_items_to_utc(items, filename)
            stats["date_dir"] = ymd
            stats["generation"] = generation
            stats["action"] = "skipped_unchanged"

            report["total_items"] += stats["item_count"]
            report["pub_converted"] += stats["pub_converted"]
            report["mod_converted"] += stats["mod_converted"]
            report["date_rollovers"] += stats["date_rollovers"]

            if not stats["changed"]:
                report["files_skipped_unchanged"] += 1
            else:
                report["files_changed"] += 1
                if apply:
                    backup_name = f"{backup_prefix}/{ymd}/{filename}"
                    created = backup_blob_if_absent(bucket, blob, backup_name)
                    if created:
                        report["backups_created"] += 1
                    else:
                        report["backups_existing"] += 1
                    upload_blob = bucket.blob(blob.name)
                    upload_blob.upload_from_string(
                        _dump_json_bytes(converted),
                        content_type="application/json",
                        if_generation_match=generation,
                    )
                    report["files_uploaded"] += 1
                    stats["action"] = "uploaded"
                else:
                    stats["action"] = "would_upload"

            report["files"].append(stats)

    return report


def run_verify(
    bucket,
    dates: list[str],
    *,
    news_prefix: str = DEFAULT_NEWS_PREFIX,
    backup_prefix: str = DEFAULT_BACKUP_PREFIX,
) -> dict:
    """지정 날짜들의 GCS 뉴스 JSON 의 UTC 변환 결과와 백업 원본 대비 불변성을 검증합니다."""
    report = {
        "mode": "verify",
        "dates": dates,
        "bucket": bucket.name,
        "news_prefix": news_prefix,
        "backup_prefix": backup_prefix,
        "files_checked": 0,
        "files_with_backup": 0,
        "total_items": 0,
        "error_count": 0,
        "errors": [],
        "files": [],
    }

    for ymd in dates:
        prefix = f"{news_prefix}/{ymd}/"
        for filename, blob in _list_target_blobs(bucket, prefix):
            report["files_checked"] += 1
            items = json.loads(blob.download_as_bytes().decode("utf-8"))
            report["total_items"] += len(items) if isinstance(items, list) else 0

            backup_blob = bucket.blob(f"{backup_prefix}/{ymd}/{filename}")
            backup_items = None
            has_backup = backup_blob.exists()
            if has_backup:
                report["files_with_backup"] += 1
                backup_items = json.loads(backup_blob.download_as_bytes().decode("utf-8"))

            file_errors = verify_items_utc(items, filename, backup_items=backup_items)
            for err in file_errors:
                report["errors"].append(f"{ymd}/{err}")
            report["files"].append({
                "date_dir": ymd,
                "file": filename,
                "item_count": len(items) if isinstance(items, list) else 0,
                "has_backup": has_backup,
                "errors": file_errors,
            })

    report["error_count"] = len(report["errors"])
    return report


def run_rollback(
    bucket,
    dates: list[str],
    *,
    news_prefix: str = DEFAULT_NEWS_PREFIX,
    backup_prefix: str = DEFAULT_BACKUP_PREFIX,
    apply: bool = False,
) -> dict:
    """지정 날짜들의 백업 원본을 news_data/{YYYYMMDD}/ 로 서버사이드 복원합니다."""
    report = {
        "mode": "rollback",
        "apply": apply,
        "dates": dates,
        "bucket": bucket.name,
        "news_prefix": news_prefix,
        "backup_prefix": backup_prefix,
        "files_found": 0,
        "files_restored": 0,
        "files": [],
    }

    for ymd in dates:
        backup_dir = f"{backup_prefix}/{ymd}/"
        for filename, backup_blob in _list_target_blobs(bucket, backup_dir):
            report["files_found"] += 1
            dest_name = f"{news_prefix}/{ymd}/{filename}"
            action = "would_restore"
            if apply:
                bucket.copy_blob(backup_blob, bucket, dest_name)
                report["files_restored"] += 1
                action = "restored"
            report["files"].append({
                "date_dir": ymd,
                "file": filename,
                "dest": dest_name,
                "action": action,
            })

    return report


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="과거 뉴스 JSON 시각 메타데이터 UTC 전환 스크립트 (Track A)")
    parser.add_argument("--mode", required=True, choices=["convert-kst", "verify", "rollback"])
    parser.add_argument("--start-date", required=True, help="시작 일자 (YYYYMMDD)")
    parser.add_argument("--end-date", default=None, help="종료 일자 (YYYYMMDD, 미지정 시 --start-date 와 동일)")
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--news-prefix", default=DEFAULT_NEWS_PREFIX)
    parser.add_argument("--backup-prefix", default=DEFAULT_BACKUP_PREFIX)
    parser.add_argument("--apply", action="store_true", help="실제 GCS 쓰기 수행 (기본은 dry-run)")
    parser.add_argument("--report-json", default=None, help="결과 요약 JSON 저장 경로")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    end_date = args.end_date or args.start_date
    dates = iter_date_range(args.start_date, end_date)

    client = storage.Client()
    bucket = client.bucket(args.bucket)

    if args.mode == "convert-kst":
        report = run_convert_kst(
            bucket,
            dates,
            news_prefix=args.news_prefix,
            backup_prefix=args.backup_prefix,
            apply=args.apply,
        )
    elif args.mode == "verify":
        report = run_verify(
            bucket,
            dates,
            news_prefix=args.news_prefix,
            backup_prefix=args.backup_prefix,
        )
    else:
        report = run_rollback(
            bucket,
            dates,
            news_prefix=args.news_prefix,
            backup_prefix=args.backup_prefix,
            apply=args.apply,
        )

    output = json.dumps(report, ensure_ascii=False, indent=2)
    if args.report_json:
        with open(args.report_json, "w", encoding="utf-8") as f:
            f.write(output)
    print(output)

    if args.mode == "verify" and report["error_count"] > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
