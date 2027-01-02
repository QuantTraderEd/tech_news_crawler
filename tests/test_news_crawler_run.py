import os
import sys
import json
import logging
import datetime as dt
import subprocess
from types import SimpleNamespace
from collections import Counter

import pytz
import pytest

import news_crawler_run as runner
from src.services import (
    batch_alert,
    gemini_client,
    gcs_upload_json,
    news_summarizer,
    gcs_download_json,
    news_crawler_zdnet,
    news_crawler_common,
    news_crawler_etnews,
    news_crawler_thelec,
)
from tests.fake_gcs import FakeBucket
from src.services.gemini_config import GeminiConfigError

PROJECT_DIR = runner.PROJECT_DIR


# ============================================================
# 헬퍼
# ============================================================

def _collect_result(
    spec: runner.SectionSpec,
    work_dir: str,
    article_count: int = 2,
    empty_count: int = 0,
    *,
    content_failure_count: int = 0,
    guard_blocked: bool = False,
    list_anomaly: str = "",
):
    """크롤러 main() 대역이 돌려줄 SectionCollectResult 와 실제 JSON 파일을 만든다."""
    file_path = os.path.join(work_dir, spec.file_name)
    articles = []
    for i in range(article_count):
        if i < empty_count:
            content = ""
        elif i < empty_count + content_failure_count:
            content = "기사 내용을 찾을 수 없습니다."
        else:
            content = f"본문 {i}"
        articles.append(
            {
                "title": f"{spec.key} 기사 {i}",
                "url": f"https://example.com/{spec.key}/{i}",
                "published_date": "2026-12-30",
                "published_at": f"2026-12-30T00:{i:02d}:00+00:00",
                "modified_at": f"2026-12-30T01:{i:02d}:00+00:00" if i == 0 else None,
                "content": content,
            }
        )
    news_crawler_common.write_json_atomic(file_path, articles, indent=2)
    return news_crawler_common.SectionCollectResult(
        media=spec.media,
        section=spec.section,
        section_en=spec.section_en,
        file_name=spec.file_name,
        file_path=file_path,
        article_count=article_count,
        empty_content_count=empty_count,
        content_failure_count=content_failure_count,
        guard_blocked=guard_blocked,
        list_anomaly=list_anomaly,
    )


def _summary_result(work_dir: str, *, summarized: int = 1, reused: int = 0, failed: int = 0, missing: tuple = ()):
    return news_summarizer.SummaryRunResult(
        counts=Counter(read=summarized + reused + failed, summarized=summarized, reused=reused, failed=failed),
        output_path=os.path.join(work_dir, "summarized_news.json"),
        missing_sources=missing,
    )


def _patch_all_crawlers(
    mocker,
    *,
    fail_keys: dict | None = None,
    counts_by_key: dict | None = None,
    overrides_by_key: dict | None = None,
):
    """3개 매체 크롤러의 main() 을 대역으로 바꾼다. 호출된 (key, base_ymd, data_dir) 목록을 돌려준다."""
    fail_keys = fail_keys or {}
    counts_by_key = counts_by_key or {}
    overrides_by_key = overrides_by_key or {}
    calls = []

    def make_fake(media: str):
        by_section = {spec.section: spec for spec in runner.SECTION_REGISTRY if spec.media == media}

        def fake_main(target_section: str, base_ymd: str, data_dir: str | None = None):
            spec = by_section[target_section]
            calls.append((spec.key, base_ymd, data_dir))
            if spec.key in fail_keys:
                raise fail_keys[spec.key]
            kwargs = dict(overrides_by_key.get(spec.key, {}))
            if "article_count" not in kwargs:
                kwargs["article_count"] = counts_by_key.get(spec.key, 2)
            return _collect_result(spec, data_dir, **kwargs)

        return fake_main

    mocker.patch.object(news_crawler_zdnet, "main", side_effect=make_fake("zdnet"))
    mocker.patch.object(news_crawler_thelec, "main", side_effect=make_fake("thelec"))
    mocker.patch.object(news_crawler_etnews, "main", side_effect=make_fake("etnews"))
    return calls


# ============================================================
# 레지스트리 · 계약 일관성 검증
# ============================================================

def test_section_registry_matches_news_summarizer_source_list_in_order():
    """SECTION_REGISTRY 는 news_summarizer.NEWS_SOURCE_LIST 와 12개 키 및 순서가 완전히 일치해야 한다."""
    assert [spec.key for spec in runner.SECTION_REGISTRY] == news_summarizer.NEWS_SOURCE_LIST
    assert len(runner.SECTION_REGISTRY) == 12
    assert len(runner.SECTION_BY_KEY) == 12


def test_section_registry_file_names_and_media_mapping():
    """모든 섹션 명세는 매체 키와 기대 파일명 규칙({key}_articles.json)을 만족한다."""
    for spec in runner.SECTION_REGISTRY:
        assert spec.media in runner.MEDIA_CHOICES
        assert spec.media in runner.CRAWLER_MODULES
        assert spec.key == f"{spec.media}_{spec.section_en}"
        assert spec.file_name == f"{spec.key}_articles.json"


# ============================================================
# 일자 · 섹션 · 실행 모드 · 인자 검증
# ============================================================

def test_utc_today_uses_utc_not_kst():
    """KST 로 이미 다음 날(2026-12-31 01:00)이어도 UTC 기준 일자(20261230)를 반환하고, 00:00Z 부터 다음 날이다."""
    utc_time = dt.datetime(2026, 12, 30, 16, 0, tzinfo=pytz.UTC)
    assert runner.utc_today(utc_time) == "20261230"

    kst_next_day = dt.datetime(2026, 12, 31, 1, 0, tzinfo=dt.timezone(dt.timedelta(hours=9)))
    assert runner.utc_today(kst_next_day) == "20261230"

    utc_midnight = dt.datetime(2026, 12, 31, 0, 0, tzinfo=pytz.UTC)
    assert runner.utc_today(utc_midnight) == "20261231"

    naive_utc = dt.datetime(2026, 12, 30, 23, 59)
    assert runner.utc_today(naive_utc) == "20261230"


def test_resolve_target_date_accepts_flag_or_positional_and_rejects_both_or_invalid():
    """--date, 위치 인자, 기본값(UTC 오늘)을 해석하고 동시 지정·잘못된 형식은 UsageError 를 올린다."""
    fixed_now = dt.datetime(2026, 12, 30, 16, 0, tzinfo=pytz.UTC)  # KST 2026-12-31 01:00
    assert runner.resolve_target_date(None, None, now=fixed_now) == "20261230"
    assert runner.resolve_target_date("20261225", None, now=fixed_now) == "20261225"
    assert runner.resolve_target_date(None, "20261224", now=fixed_now) == "20261224"

    with pytest.raises(runner.UsageError, match="동시에 지정"):
        runner.resolve_target_date("20261225", "20261225")

    for bad in ("2026123", "2026-12-30", "20260230", "invalid"):
        with pytest.raises(runner.UsageError, match="날짜 형식"):
            runner.parse_date(bad)


def test_resolve_sections_filters_and_preserves_registry_order():
    """--media 와 --sections 필터는 REGISTRY 순서를 유지하며, 잘못되거나 빈 교집합은 UsageError 를 올린다."""
    assert len(runner.resolve_sections()) == 12

    thelec_only = runner.resolve_sections(media=["thelec"])
    assert [s.key for s in thelec_only] == [
        "thelec_semiconductor",
        "thelec_battery",
        "thelec_defense_energy",
        "thelec_materials_equipment",
        "thelec_display",
    ]

    picked = runner.resolve_sections(sections=["etnews_it", "zdnet_battery"])
    assert [s.key for s in picked] == ["zdnet_battery", "etnews_it"]

    intersected = runner.resolve_sections(media=["zdnet"], sections=["zdnet_computing", "etnews_it"])
    assert [s.key for s in intersected] == ["zdnet_computing"]

    with pytest.raises(runner.UsageError, match="지원하지 않는 매체"):
        runner.resolve_sections(media=["unknown"])

    with pytest.raises(runner.UsageError, match="지원하지 않는 섹션"):
        runner.resolve_sections(sections=["thelec_automotive"])

    with pytest.raises(runner.UsageError, match="동시에 해당하는 섹션이 없습니다"):
        runner.resolve_sections(media=["zdnet"], sections=["etnews_it"])


def test_build_plan_rejects_contradictory_summary_flags():
    """--only-summary + --no-summary 조합과 --only-summary 없는 --from-gcs 는 UsageError 를 올린다."""
    args_conflict = runner.parse_args(["--only-summary", "--no-summary"])
    with pytest.raises(runner.UsageError, match="--only-summary 와 --no-summary"):
        runner.build_plan(args_conflict)

    args_from_gcs = runner.parse_args(["--from-gcs"])
    with pytest.raises(runner.UsageError, match="--from-gcs 는 --only-summary"):
        runner.build_plan(args_from_gcs)


@pytest.mark.parametrize(
    "env, expected",
    [
        ({}, False),
        ({"CLOUD_RUN_JOB": "tech-news-crawler"}, True),
        ({"NEWS_BATCH_MODE": "1"}, True),
        ({"NEWS_BATCH_MODE": "true"}, True),
        ({"NEWS_BATCH_MODE": "0"}, False),
        ({"CLOUD_RUN_JOB": "  ", "NEWS_BATCH_MODE": ""}, False),
    ],
)
def test_is_batch_mode_detection(env, expected):
    assert runner.is_batch_mode(env) is expected


# ============================================================
# 작업 폴더 (batch_work_dir) 격리 검증
# ============================================================

def test_batch_work_dir_creates_and_cleans_temp_dir_in_batch_mode():
    """배치 모드(고정 경로 미지정)는 임시 작업 폴더를 만들고 정상 종료·예외 시 모두 자동 삭제한다."""
    created_paths = []

    with runner.batch_work_dir(batch_mode=True, env={}) as work_dir:
        created_paths.append(work_dir)
        assert os.path.isdir(work_dir)
        with open(os.path.join(work_dir, "sample.json"), "w", encoding="utf-8") as f:
            f.write("[]")
    assert not os.path.exists(created_paths[0])

    with pytest.raises(RuntimeError, match="boom"):
        with runner.batch_work_dir(batch_mode=True, env={}) as work_dir:
            created_paths.append(work_dir)
            assert os.path.isdir(work_dir)
            raise RuntimeError("boom")
    assert not os.path.exists(created_paths[1])


def test_batch_work_dir_priority_data_dir_then_env_then_manual_default(tmp_path):
    """--data-dir 이 BATCH_WORK_DIR 보다 우선하고, 지정 폴더는 종료 후에도 유지된다."""
    cli_dir = tmp_path / "cli_dir"
    env_dir = tmp_path / "env_dir"

    with runner.batch_work_dir(str(cli_dir), batch_mode=True, env={"BATCH_WORK_DIR": str(env_dir)}) as work_dir:
        assert work_dir == str(cli_dir)
        assert cli_dir.is_dir()
    assert cli_dir.is_dir()
    assert not env_dir.exists()

    with runner.batch_work_dir(None, batch_mode=True, env={"BATCH_WORK_DIR": str(env_dir)}) as work_dir:
        assert work_dir == str(env_dir)
        assert env_dir.is_dir()
    assert env_dir.is_dir()

    fixed_default, label = runner._resolve_fixed_work_dir(None, batch_mode=False, env={})
    assert fixed_default == runner.DEFAULT_DATA_DIR
    assert "data/" in label


# ============================================================
# --dry-run 검증
# ============================================================

def test_dry_run_logs_plan_without_invoking_crawlers_or_creating_dir(tmp_path, mocker, caplog):
    """--dry-run 은 디렉토리 생성·크롤링·GCS·요약을 일체 호출하지 않고 계획 로그 후 0 을 반환한다."""
    crawler_calls = _patch_all_crawlers(mocker)
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs")
    mock_summary = mocker.patch.object(news_summarizer, "main")
    nonexistent_dir = tmp_path / "should_not_be_created"

    caplog.set_level(logging.INFO, logger=runner.logger.name)
    code = runner.main(["--date", "20261230", "--data-dir", str(nonexistent_dir), "--dry-run"], env={})

    assert code == 0
    assert crawler_calls == []
    mock_upload.assert_not_called()
    mock_summary.assert_not_called()
    assert not nonexistent_dir.exists()
    assert any("[드라이런]" in r.getMessage() and "대상 섹션=12개" in r.getMessage() for r in caplog.records)


# ============================================================
# 전체 수집 · 업로드 · 요약 실행 및 옵션 검증
# ============================================================

def test_full_run_collects_uploads_and_summarizes_all_twelve_sections(tmp_path, mocker):
    """기본 실행은 12개 섹션 수집·개별 GCS 업로드 후 전체 12개 섹션으로 요약을 호출하고 종료 코드 0 을 돌려준다."""
    crawler_calls = _patch_all_crawlers(
        mocker,
        counts_by_key={"thelec_defense_energy": 0},  # 0건 섹션도 EMPTY 정상 처리
    )
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=22)
    )

    args = runner.parse_args(["--date", "20261230", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 0
    assert outcome.result is not None
    assert outcome.result.ok is True
    assert outcome.result.count(runner.SAVED) == 11
    assert outcome.result.count(runner.EMPTY) == 1
    assert outcome.result.count(runner.FAILED) == 0
    assert [key for key, _, _ in crawler_calls] == news_summarizer.NEWS_SOURCE_LIST
    assert mock_upload.call_count == 12
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=news_summarizer.NEWS_SOURCE_LIST,
        upload_gcs=True,
    )


def test_no_upload_gcs_and_no_summary_flags(tmp_path, mocker):
    """--no-upload-gcs 와 --no-summary 조합은 매체 필터링 수집만 로컬에 저장하고 GCS·요약을 건너뛴다."""
    crawler_calls = _patch_all_crawlers(mocker)
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mock_summary = mocker.patch.object(news_summarizer, "main")

    code = runner.main(
        ["--date", "20261230", "--media", "thelec", "--no-upload-gcs", "--no-summary", "--data-dir", str(tmp_path)],
        env={},
    )

    assert code == 0
    assert [key for key, _, _ in crawler_calls] == [
        "thelec_semiconductor",
        "thelec_battery",
        "thelec_defense_energy",
        "thelec_materials_equipment",
        "thelec_display",
    ]
    mock_upload.assert_not_called()
    mock_summary.assert_not_called()


def test_sections_filter_thelec_materials_equipment_and_display(tmp_path, mocker):
    """--sections thelec_materials_equipment thelec_display 로 신규 디일렉 2개 섹션만 필터링해 수집·요약한다."""
    crawler_calls = _patch_all_crawlers(mocker)
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=4)
    )

    code = runner.main(
        [
            "--date", "20261230",
            "--sections", "thelec_materials_equipment", "thelec_display",
            "--data-dir", str(tmp_path),
        ],
        env={},
    )

    assert code == 0
    assert crawler_calls == [
        ("thelec_materials_equipment", "20261230", str(tmp_path)),
        ("thelec_display", "20261230", str(tmp_path)),
    ]
    assert [call.kwargs["target_section"] for call in news_crawler_thelec.main.call_args_list] == [
        "소재장비",
        "디스플레이",
    ]
    news_crawler_zdnet.main.assert_not_called()
    news_crawler_etnews.main.assert_not_called()
    assert mock_upload.call_count == 2
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=["thelec_materials_equipment", "thelec_display"],
        upload_gcs=True,
    )


def test_no_upload_gcs_passes_upload_gcs_false_to_summarizer(tmp_path, mocker):
    """--no-upload-gcs 상태에서 요약이 켜져 있으면 크롤링 업로드와 요약 업로드를 모두 끈다."""
    _patch_all_crawlers(mocker)
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"])
    )

    code = runner.main(["--date", "20261230", "--sections", "zdnet_semiconductor", "--no-upload-gcs", "--data-dir", str(tmp_path)], env={})

    assert code == 0
    mock_upload.assert_not_called()
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=["zdnet_semiconductor"],
        upload_gcs=False,
    )


# ============================================================
# 부분 실패 격리 · 전 섹션 실패 보호 검증 (§5.1)
# ============================================================

def test_partial_crawl_failure_continues_remaining_eleven_and_returns_exit_1(tmp_path, mocker):
    """12개 섹션 중 1개가 수집 예외를 내도 나머지 11개 수집·업로드·요약이 완료되고 종료 코드 1 을 반환한다."""
    crawler_calls = _patch_all_crawlers(mocker, fail_keys={"thelec_battery": RuntimeError("site down")})
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=11)
    )

    args = runner.parse_args(["--date", "20261230", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert len(crawler_calls) == 12
    assert mock_upload.call_count == 11
    assert len(outcome.result.failures) == 1
    assert outcome.result.failures[0].section_key == "thelec_battery"
    assert outcome.result.failures[0].stage == "crawl"
    assert "site down" in outcome.result.failures[0].error
    expected_sources = [k for k in news_summarizer.NEWS_SOURCE_LIST if k != "thelec_battery"]
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=expected_sources,
        upload_gcs=True,
    )


@pytest.mark.parametrize("upload_failure", [2, RuntimeError("gcs broken")], ids=["nonzero_ret", "exception"])
def test_partial_upload_failure_continues_remaining_eleven_and_returns_exit_1(tmp_path, mocker, upload_failure):
    """1개 섹션이 GCS 업로드에 실패해도 나머지 11개 수집·업로드·요약이 끝까지 수행되고 종료 코드 1 을 반환한다."""
    crawler_calls = _patch_all_crawlers(mocker)

    def fake_upload(*, local_file_path, **kwargs):
        if os.path.basename(local_file_path) == "etnews_it_articles.json":
            if isinstance(upload_failure, Exception):
                raise upload_failure
            return upload_failure
        return 0

    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", side_effect=fake_upload)
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=11)
    )

    args = runner.parse_args(["--date", "20261230", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert len(crawler_calls) == 12
    assert mock_upload.call_count == 12
    assert [f.section_key for f in outcome.result.failures] == ["etnews_it"]
    assert outcome.result.failures[0].stage == "upload"
    expected_sources = [k for k in news_summarizer.NEWS_SOURCE_LIST if k != "etnews_it"]
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=expected_sources,
        upload_gcs=True,
    )


def test_all_sections_fail_skips_summary_and_preserves_existing_summarized_news(tmp_path, mocker):
    """대상 섹션이 전부 실패하면 요약을 호출하지 않고 기존 summarized_news.json 을 보존하며 종료 코드 1 을 반환한다."""
    existing = tmp_path / "summarized_news.json"
    existing.write_text('[{"title": "기존 요약"}]', encoding="utf-8")

    fail_all = {spec.key: RuntimeError("all down") for spec in runner.SECTION_REGISTRY}
    _patch_all_crawlers(mocker, fail_keys=fail_all)
    mock_summary = mocker.patch.object(news_summarizer, "main")

    args = runner.parse_args(["--date", "20261230", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert len(outcome.result.failures) == 12
    assert outcome.result.summary_result is None
    assert "성공한 섹션이 하나도 없어" in outcome.result.summary_error
    mock_summary.assert_not_called()
    assert existing.read_text(encoding="utf-8") == '[{"title": "기존 요약"}]'


def test_summary_exception_returns_exit_1(tmp_path, mocker):
    """수집은 모두 성공해도 요약 단계에서 GeminiConfigError 등이 나면 종료 코드 1 을 반환한다."""
    _patch_all_crawlers(mocker)
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(news_summarizer, "main", side_effect=GeminiConfigError("missing key"))

    args = runner.parse_args(["--date", "20261230", "--sections", "zdnet_semiconductor", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert outcome.result.failures == []
    assert "GeminiConfigError" in outcome.result.summary_error


# ============================================================
# --only-summary 동작 검증 (결정 5)
# ============================================================

def test_only_summary_manual_reads_local_data_dir_without_gcs_download(tmp_path, mocker):
    """로컬 수동 --only-summary 는 크롤러와 GCS 다운로드를 부르지 않고 --data-dir 의 기사 JSON 으로 요약한다."""
    crawler_calls = _patch_all_crawlers(mocker)
    mock_dl = mocker.patch.object(gcs_download_json, "download_news_articles_to_local")
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=3)
    )

    code = runner.main(["--date", "20261230", "--only-summary", "--data-dir", str(tmp_path)], env={})

    assert code == 0
    assert crawler_calls == []
    mock_dl.assert_not_called()
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=news_summarizer.NEWS_SOURCE_LIST,
        upload_gcs=True,
    )


def test_only_summary_manual_all_local_missing_returns_exit_1_and_protects_file(tmp_path, mocker):
    """로컬 --only-summary 시 대상 기사 파일이 모두 없으면 기존 summarized_news.json 을 유지하고 종료 코드 1 을 반환한다."""
    existing = tmp_path / "summarized_news.json"
    existing.write_text('[{"title": "keep"}]', encoding="utf-8")
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)

    code = runner.main(["--date", "20261230", "--only-summary", "--data-dir", str(tmp_path)], env={})

    assert code == 1
    assert existing.read_text(encoding="utf-8") == '[{"title": "keep"}]'
    mock_upload.assert_not_called()


def test_only_summary_from_gcs_partial_missing_summarizes_remaining_and_returns_0(tmp_path, mocker):
    """--only-summary --from-gcs 에서 일부 섹션이 GCS 에 없어도 WARNING 후 나머지를 요약하고 종료 코드 0 을 반환한다."""
    mock_dl = mocker.patch.object(
        gcs_download_json,
        "download_news_articles_to_local",
        return_value=gcs_download_json.NewsArticlesDownloadResult(
            downloaded_sources=("zdnet_semiconductor",),
            missing_sources=("thelec_battery",),
            failed_sources=(),
        ),
    )
    mock_summary = mocker.patch.object(
        news_summarizer,
        "main",
        side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=1, missing=("thelec_battery",)),
    )

    code = runner.main(
        [
            "--date", "20261230",
            "--only-summary", "--from-gcs",
            "--sections", "zdnet_semiconductor", "thelec_battery",
            "--data-dir", str(tmp_path),
        ],
        env={},
    )

    assert code == 0
    mock_dl.assert_called_once_with(
        sources=["zdnet_semiconductor", "thelec_battery"],
        date_str="20261230",
        local_file_path=str(tmp_path),
        bucket_name=runner.GCS_BUCKET_NAME,
        gcs_base_path=runner.GCS_BASE_PATH,
    )
    mock_summary.assert_called_once_with(
        base_ymd="20261230",
        data_dir=str(tmp_path),
        sources=["zdnet_semiconductor", "thelec_battery"],
        upload_gcs=True,
    )


def test_only_summary_from_gcs_historical_date_missing_new_thelec_sections_returns_0(tmp_path, mocker):
    """F2-1 배포 전 과거 일자 --only-summary --from-gcs 에서 기존 10개 섹션만 내려받고 신규 2개가 missing 이어도 정상 요약·종료 코드 0 을 반환한다."""
    new_sections = ("thelec_materials_equipment", "thelec_display")
    legacy_ten = tuple(k for k in news_summarizer.NEWS_SOURCE_LIST if k not in new_sections)
    assert len(legacy_ten) == 10

    def fake_download(*, sources, date_str, local_file_path, **kwargs):
        for key in legacy_ten:
            _collect_result(runner.SECTION_BY_KEY[key], local_file_path, article_count=1)
        return gcs_download_json.NewsArticlesDownloadResult(
            downloaded_sources=legacy_ten,
            missing_sources=new_sections,
            failed_sources=(),
        )

    mock_dl = mocker.patch.object(gcs_download_json, "download_news_articles_to_local", side_effect=fake_download)
    mocker.patch.object(news_summarizer, "load_reuse_summaries", return_value={})
    fake_client = mocker.MagicMock()
    fake_response = mocker.MagicMock()
    fake_response.text = "* 과거 일자 요약"
    fake_client.models.generate_content.return_value = fake_response
    mocker.patch.object(news_summarizer, "get_gemini_client", return_value=fake_client)
    mock_upload = mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)

    args = runner.parse_args(["--date", "20261220", "--only-summary", "--from-gcs", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 0
    assert outcome.result is not None
    assert outcome.result.ok is True
    assert outcome.result.failures == []
    assert outcome.result.download_result is not None
    assert outcome.result.download_result.downloaded_sources == legacy_ten
    assert outcome.result.download_result.missing_sources == new_sections
    assert outcome.result.download_result.failed_sources == ()
    assert outcome.result.summary_result is not None
    assert outcome.result.summary_result.missing_sources == new_sections
    assert outcome.result.summary_result.counts["summarized"] == 10
    mock_dl.assert_called_once_with(
        sources=news_summarizer.NEWS_SOURCE_LIST,
        date_str="20261220",
        local_file_path=str(tmp_path),
        bucket_name=runner.GCS_BUCKET_NAME,
        gcs_base_path=runner.GCS_BASE_PATH,
    )
    mock_upload.assert_called_once_with(
        local_file_path=str(tmp_path / "summarized_news.json"),
        date_str="20261220",
    )
    saved = json.loads((tmp_path / "summarized_news.json").read_text(encoding="utf-8"))
    assert len(saved) == 10
    assert all(item["summary"] == "* 과거 일자 요약" for item in saved)


def test_only_summary_from_gcs_all_missing_skips_summary_and_returns_1(tmp_path, mocker):
    """GCS 에서 내려받은 기사 파일이 하나도 없으면 요약을 건너뛰고 기존 파일을 유지하며 종료 코드 1 을 반환한다."""
    mocker.patch.object(
        gcs_download_json,
        "download_news_articles_to_local",
        return_value=gcs_download_json.NewsArticlesDownloadResult(
            downloaded_sources=(),
            missing_sources=("zdnet_semiconductor", "thelec_battery"),
            failed_sources=(),
        ),
    )
    mock_summary = mocker.patch.object(news_summarizer, "main")

    args = runner.parse_args(
        ["--date", "20261230", "--only-summary", "--from-gcs", "--sections", "zdnet_semiconductor", "thelec_battery", "--data-dir", str(tmp_path)]
    )
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert "내려받은 기사 JSON 파일이 하나도 없습니다" in outcome.result.summary_error
    mock_summary.assert_not_called()


def test_only_summary_from_gcs_partial_download_error_summarizes_downloaded_and_returns_1(tmp_path, mocker):
    """GCS 다운로드 중 일부 섹션에 오류(failed_sources)가 나면 받은 섹션은 요약하되 종료 코드 1 을 반환한다."""
    mocker.patch.object(
        gcs_download_json,
        "download_news_articles_to_local",
        return_value=gcs_download_json.NewsArticlesDownloadResult(
            downloaded_sources=("zdnet_semiconductor",),
            missing_sources=(),
            failed_sources=("thelec_battery",),
        ),
    )
    mock_summary = mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=1)
    )

    args = runner.parse_args(
        ["--date", "20261230", "--only-summary", "--from-gcs", "--sections", "zdnet_semiconductor", "thelec_battery", "--data-dir", str(tmp_path)]
    )
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert [f.section_key for f in outcome.result.failures] == ["thelec_battery"]
    assert outcome.result.failures[0].stage == "download"
    mock_summary.assert_called_once()


def test_only_summary_in_batch_mode_auto_downloads_from_gcs_into_temp_dir(mocker):
    """배치 모드(CLOUD_RUN_JOB)에서 --only-summary 를 실행하면 잠금 획득 후 --from-gcs 없이도 임시 폴더로 GCS 기사를 받는다."""
    bucket = FakeBucket()
    mocker.patch.object(runner, "default_bucket", return_value=bucket)
    seen_dirs = []

    def fake_download(*, sources, date_str, local_file_path, **kwargs):
        seen_dirs.append(local_file_path)
        assert os.path.isdir(local_file_path)
        assert runner.LOCK_BLOB_NAME in bucket.objects  # 실행 중 잠금 보유 확인
        return gcs_download_json.NewsArticlesDownloadResult(
            downloaded_sources=tuple(sources),
            missing_sources=(),
            failed_sources=(),
        )

    mocker.patch.object(gcs_download_json, "download_news_articles_to_local", side_effect=fake_download)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=2)
    )

    code = runner.main(
        ["--date", "20261230", "--only-summary", "--sections", "zdnet_semiconductor"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler"},
    )

    assert code == 0
    assert len(seen_dirs) == 1
    assert not os.path.exists(seen_dirs[0])  # 배치 임시 폴더 자동 정리 확인
    assert runner.LOCK_BLOB_NAME not in bucket.objects  # 잠금 정상 해제 확인


# ============================================================
# 배치 모드 잠금 · Mattermost 알림 연계 · 종료 코드 검증
# ============================================================

def test_batch_mode_returns_exit_1_on_cli_arg_error_and_unexpected_exception(mocker):
    """배치 모드는 알 수 없는 옵션·잘못된 일자·예기치 않은 예외를 모두 종료 코드 1 로 반환하고 잠금을 해제한다."""
    bucket = FakeBucket()
    mocker.patch.object(runner, "default_bucket", return_value=bucket)

    assert runner.main(["--unknown-flag"], env={"CLOUD_RUN_JOB": "tech-news-crawler"}) == 1
    assert runner.LOCK_BLOB_NAME not in bucket.objects

    assert runner.main(["--date", "invalid"], env={"NEWS_BATCH_MODE": "1"}) == 1
    assert runner.LOCK_BLOB_NAME not in bucket.objects

    mocker.patch.object(runner, "execute", side_effect=RuntimeError("unexpected crash"))
    assert runner.main(["--date", "20261230"], env={"NEWS_BATCH_MODE": "1"}) == 1
    assert runner.LOCK_BLOB_NAME not in bucket.objects


def test_batch_mode_dry_run_skips_lock_and_alert_state(mocker):
    """배치 모드에서 유효한 --dry-run 은 GCS 잠금과 알림 상태 파일에 전혀 접근하지 않고 종료 코드 0 을 반환한다."""
    mock_bucket = mocker.patch.object(runner, "default_bucket")

    code = runner.main(
        ["--date", "20261230", "--dry-run"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "MATTERMOST_WEBHOOK_URL": "https://mm.test/hooks/abcdefgh1234"},
    )

    assert code == 0
    mock_bucket.assert_not_called()


def test_batch_mode_skips_run_with_exit_0_when_lock_is_held(mocker):
    """다른 실행이 활성 잠금을 쥐고 있으면 수집·요약·알림 없이 종료 코드 0 으로 끝난다."""
    t0 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    bucket.put(
        runner.LOCK_BLOB_NAME,
        json.dumps({"run_id": "exec-running", "started_at": t0.isoformat(), "token": "tok-1"}),
        updated=t0,
    )
    crawler_calls = _patch_all_crawlers(mocker)
    sent = []

    code = runner.run_batch(
        ["--date", "20261230"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-dup"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t0 + dt.timedelta(minutes=5),
    )

    assert code == 0
    assert crawler_calls == []
    assert sent == []
    assert runner.LOCK_BLOB_NAME in bucket.objects


def test_batch_mode_takes_over_stale_lock_and_sends_abnormal_end_and_failure_recovery(mocker):
    """45분 넘은 잠금을 이어받으면 abnormal_end 알림을 보내고, 실패 후 정상 완료 시 복구 알림까지 연계한다."""
    t0 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=pytz.UTC)
    t1 = t0 + dt.timedelta(minutes=50)
    bucket = FakeBucket(clock=lambda: t1)
    bucket.put(
        runner.LOCK_BLOB_NAME,
        json.dumps({"run_id": "exec-crashed", "started_at": t0.isoformat(), "token": "old"}),
        updated=t0,
    )
    _patch_all_crawlers(mocker)
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=1)
    )
    sent = []

    # 1) 만료 잠금 이어받기 + 잘못된 인자 -> enabled, abnormal_end, failed 알림 + 종료 코드 1 + 잠금 해제
    code1 = runner.run_batch(
        ["--date", "invalid"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-2"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t1,
    )
    assert code1 == 1
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert any("[비정상 종료]" in m and "exec-crashed" in m for m in sent)
    assert any("[실패]" in m and "실행 인자 오류" in m for m in sent)

    # 2) 이어지는 정상 실행 -> recovered 알림 + 종료 코드 0
    sent.clear()
    t2 = t1 + dt.timedelta(hours=1)
    code2 = runner.run_batch(
        ["--date", "20261230", "--sections", "zdnet_semiconductor"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-3"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t2,
    )
    assert code2 == 0
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert len(sent) == 1
    assert "[복구]" in sent[0]


def test_batch_mode_lock_acquire_error_sends_immediate_alert_and_returns_1():
    """잠금 획득 중 GCS 오류가 나면 수집하지 않고 즉시 실패 알림(send_now) 후 종료 코드 1 을 반환한다."""
    t0 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    bucket.hooks.append(lambda op, name: (_ for _ in ()).throw(RuntimeError("gcs outage")))
    sent = []

    code = runner.run_batch(
        ["--date", "20261230"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-err"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t0,
    )

    assert code == 1
    assert len(sent) == 1
    assert "실행 잠금을 얻지 못했습니다" in sent[0]
    assert batch_alert.STATE_BLOB not in bucket.objects


def test_batch_mode_without_webhook_does_not_create_alert_state_file(mocker):
    """MATTERMOST_WEBHOOK_URL 미설정 시 배치는 잠금만 사용하고 알림 상태 파일은 만들지 않는다."""
    t0 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    _patch_all_crawlers(mocker)
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=1)
    )

    code = runner.run_batch(
        ["--date", "20261230", "--sections", "zdnet_semiconductor"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler"},
        bucket=bucket,
        now=lambda: t0,
    )

    assert code == 0
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert batch_alert.STATE_BLOB not in bucket.objects


def test_manual_mode_returns_exit_2_on_invalid_date():
    """수동 모드는 잘못된 일자 인자에서 종료 코드 2 를 반환한다."""
    assert runner.main(["--date", "invalid"], env={}) == 2


def test_cli_subprocess_dry_run_and_wrapper_script():
    """루트 news_crawler_run.py 와 scripts/run_news_batch.sh 가 --dry-run 및 수동 인자 오류에서 정상 동작한다."""
    proc = subprocess.run(
        [sys.executable, "news_crawler_run.py", "--date", "20261230", "--dry-run"],
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    assert "[드라이런]" in proc.stdout
    assert "대상 섹션=12개" in proc.stdout

    wrapper_env = dict(os.environ)
    wrapper_env["PATH"] = f"{os.path.dirname(sys.executable)}{os.pathsep}{wrapper_env.get('PATH', '')}"
    wrapper_proc = subprocess.run(
        ["bash", "scripts/run_news_batch.sh", "--date", "20261230", "--dry-run"],
        cwd=PROJECT_DIR,
        env=wrapper_env,
        capture_output=True,
        text=True,
    )
    assert wrapper_proc.returncode == 0, f"stdout:\n{wrapper_proc.stdout}\nstderr:\n{wrapper_proc.stderr}"
    assert "[드라이런]" in wrapper_proc.stdout
    assert "대상 섹션=12개" in wrapper_proc.stdout

    batch_dry = subprocess.run(
        [sys.executable, "news_crawler_run.py", "--date", "20261230", "--dry-run"],
        cwd=PROJECT_DIR,
        env=dict(os.environ, NEWS_BATCH_MODE="1"),
        capture_output=True,
        text=True,
    )
    assert batch_dry.returncode == 0, f"stdout:\n{batch_dry.stdout}\nstderr:\n{batch_dry.stderr}"
    assert "모드=배치" in batch_dry.stdout

    bad_manual = subprocess.run(
        [sys.executable, "news_crawler_run.py", "--date", "not-a-date"],
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    assert bad_manual.returncode == 2


def test_end_to_end_local_pipeline_with_real_summarizer_and_atomic_files(tmp_path, mocker):
    """실제 news_summarizer.main() 과 실제 원자적 파일 쓰기를 연결해 크롤링->요약->정렬 결과까지 종단 검증한다."""
    _patch_all_crawlers(mocker, counts_by_key={"zdnet_semiconductor": 2, "thelec_battery": 1})
    mocker.patch.object(news_summarizer, "load_reuse_summaries", return_value={})
    fake_client = mocker.MagicMock()
    fake_response = mocker.MagicMock()
    fake_response.text = "* 핵심 요약 문장"
    fake_client.models.generate_content.return_value = fake_response
    mocker.patch.object(news_summarizer, "get_gemini_client", return_value=fake_client)

    code = runner.main(
        [
            "--date", "20261230",
            "--sections", "zdnet_semiconductor", "thelec_battery",
            "--no-upload-gcs",
            "--data-dir", str(tmp_path),
        ],
        env={},
    )

    assert code == 0
    saved = json.loads((tmp_path / "summarized_news.json").read_text(encoding="utf-8"))
    assert len(saved) == 3
    assert all(set(item) == {"title", "date", "published_at", "modified_at", "url", "summary"} for item in saved)
    assert all(item["published_at"].startswith("2026-12-30T00:0") and item["published_at"].endswith("+00:00") for item in saved)
    assert sum(1 for item in saved if item["modified_at"] is not None) == 2
    assert all(item["summary"] == "* 핵심 요약 문장" for item in saved)
    sort_keys = [(item["date"], item["url"]) for item in saved]
    assert sort_keys == sorted(sort_keys, reverse=True)


# ============================================================
# I2-1 Stage 3: 요약 조기 중단(부분 저장 / 0건 중단) 종료 코드 및 알림 연계
# ============================================================

def test_summary_abort_with_partial_save_returns_exit_1_sends_abort_alert_and_recovers(mocker):
    """부분 저장이 완료된 요약 조기 중단은 종료 코드 1 과 요약 중단 알림(중복 경고 없음)을 보내고, 정상 실행 시 복구 알림을 보낸다."""
    t0 = dt.datetime(2026, 12, 31, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    _patch_all_crawlers(mocker)
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)

    def aborted_summary(**kw):
        return news_summarizer.SummaryRunResult(
            counts=Counter(read=19, reused=10, summarized=3, failed=1, aborted=5, no_content=0),
            output_path=os.path.join(kw["data_dir"], "summarized_news.json"),
            failed_urls=("https://zdnet.co.kr/view/?no=1",),
            aborted=True,
            abort_reason_code=gemini_client.REASON_DAILY_QUOTA_EXHAUSTED,
            abort_reason="일일 할당량 소진: 429 Daily limit reached",
        )

    mock_sum = mocker.patch.object(news_summarizer, "main", side_effect=aborted_summary)
    sent = []

    code1 = runner.run_batch(
        ["--date", "20261231", "--sections", "zdnet_semiconductor"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-abort-1"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t0,
    )

    assert code1 == 1
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    # enabled + failed(요약 조기 중단) 2건만 발송, 별도 summary_warn 없음
    assert len(sent) == 2
    assert "[알림 시작]" in sent[0]
    assert "[실패] 테크 뉴스 요약 조기 중단" in sent[1]
    assert "daily_quota_exhausted" in sent[1]
    assert "재사용 10건, 신규 3건 저장·업로드 완료 (중단 미요약 5건, 단건 실패 1건)" in sent[1]
    assert "--only-summary" in sent[1]
    assert not any("[요약 경고]" in m for m in sent)

    # 이어지는 정상 실행 -> 종료 코드 0 + 복구 알림
    sent.clear()
    mock_sum.side_effect = lambda **kw: _summary_result(kw["data_dir"], summarized=5, reused=13)
    t1 = t0 + dt.timedelta(hours=1)
    code2 = runner.run_batch(
        ["--date", "20261231", "--sections", "zdnet_semiconductor"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-ok-2"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t1,
    )

    assert code2 == 0
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert len(sent) == 1
    assert "[복구]" in sent[0]


def test_summary_abort_zero_valid_raises_circuit_error_returns_exit_1_and_alerts(mocker):
    """유효 요약 0건 중단으로 GeminiCircuitOpenError 가 전파되면 종료 코드 1 과 실패 알림을 보낸다."""
    t0 = dt.datetime(2026, 12, 31, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    _patch_all_crawlers(mocker)
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer,
        "main",
        side_effect=gemini_client.GeminiCircuitOpenError(
            gemini_client.REASON_PERMISSION_OR_BILLING,
            "403 billing disabled",
        ),
    )
    sent = []

    code = runner.run_batch(
        ["--date", "20261231", "--sections", "zdnet_semiconductor"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-zero-abort"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t0,
    )

    assert code == 1
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert any("[실패]" in m and "GeminiCircuitOpenError" in m for m in sent)


def test_run_result_summary_line_reflects_aborted_summary():
    """RunResult.summary_line() 이 요약 조기 중단 사유 코드와 미요약 건수를 포함한다."""
    summary = news_summarizer.SummaryRunResult(
        counts=Counter(reused=10, summarized=2, failed=1, aborted=7, no_content=1),
        output_path="/tmp/summarized_news.json",
        aborted=True,
        abort_reason_code="run_deadline_exceeded",
        abort_reason="시간 한도 초과",
    )
    res = runner.RunResult(date="20261231", summary_result=summary, summary_error="요약 조기 중단")
    line = res.summary_line()
    assert "요약 조기 중단(run_deadline_exceeded:" in line
    assert "미요약 7" in line


# ============================================================
# F1-2 Stage 2: ItemResult 이상 필드 전파 및 [수집 이상] WARNING 로그
# ============================================================

def test_item_result_defaults_unusable_count_and_positional_compat():
    """ItemResult 신규 필드는 기본값·위치 인자 호환을 유지하고 unusable_content_count 를 합산한다."""
    positional = runner.ItemResult(
        "zdnet_semiconductor",
        "zdnet",
        "반도체",
        runner.SAVED,
        10,
        2,
        "/tmp/zdnet_semiconductor_articles.json",
        "",
        "",
    )
    assert positional.content_failure_count == 0
    assert positional.guard_blocked is False
    assert positional.list_anomaly == ""
    assert positional.unusable_content_count == 2

    with_anomalies = runner.ItemResult(
        section_key="etnews_electronics",
        media="etnews",
        section="전자",
        status=runner.SAVED,
        article_count=18,
        empty_content_count=1,
        content_failure_count=14,
        guard_blocked=True,
        list_anomaly=news_crawler_common.LIST_ANOMALY_FETCH_FAILED,
    )
    assert with_anomalies.unusable_content_count == 15
    assert with_anomalies.guard_blocked is True
    assert with_anomalies.list_anomaly == news_crawler_common.LIST_ANOMALY_FETCH_FAILED


def test_collect_and_upload_section_propagates_anomaly_fields_across_statuses(tmp_path, mocker):
    """collect_and_upload_section() 이 SAVED·EMPTY·업로드 FAILED 모든 경로에서 이상 필드를 전파한다."""
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)

    # 1) SAVED 경로: 실패 문구 + guard_blocked
    spec_saved = runner.SECTION_BY_KEY["etnews_electronics"]
    mocker.patch.object(
        runner,
        "run_section_crawler",
        return_value=_collect_result(
            spec_saved,
            str(tmp_path),
            article_count=18,
            empty_count=2,
            content_failure_count=13,
            guard_blocked=True,
            list_anomaly="",
        ),
    )
    saved_item = runner.collect_and_upload_section(spec_saved, "20270101", str(tmp_path), upload_gcs=True)
    assert saved_item.status == runner.SAVED
    assert saved_item.article_count == 18
    assert saved_item.empty_content_count == 2
    assert saved_item.content_failure_count == 13
    assert saved_item.unusable_content_count == 15
    assert saved_item.guard_blocked is True
    assert saved_item.list_anomaly == ""

    # 2) EMPTY 경로: 0건 + list_anomaly
    spec_empty = runner.SECTION_BY_KEY["thelec_battery"]
    mocker.patch.object(
        runner,
        "run_section_crawler",
        return_value=_collect_result(
            spec_empty,
            str(tmp_path),
            article_count=0,
            empty_count=0,
            content_failure_count=0,
            guard_blocked=False,
            list_anomaly=news_crawler_common.LIST_ANOMALY_CONTAINER_MISSING,
        ),
    )
    empty_item = runner.collect_and_upload_section(spec_empty, "20270101", str(tmp_path), upload_gcs=True)
    assert empty_item.status == runner.EMPTY
    assert empty_item.article_count == 0
    assert empty_item.content_failure_count == 0
    assert empty_item.guard_blocked is False
    assert empty_item.list_anomaly == news_crawler_common.LIST_ANOMALY_CONTAINER_MISSING

    # 3) 업로드 FAILED 경로: 이상 필드 보존
    spec_failed = runner.SECTION_BY_KEY["zdnet_semiconductor"]
    mocker.patch.object(
        runner,
        "run_section_crawler",
        return_value=_collect_result(
            spec_failed,
            str(tmp_path),
            article_count=5,
            empty_count=1,
            content_failure_count=4,
            guard_blocked=True,
            list_anomaly=news_crawler_common.LIST_ANOMALY_FETCH_FAILED,
        ),
    )
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", side_effect=RuntimeError("gcs down"))
    failed_item = runner.collect_and_upload_section(spec_failed, "20270101", str(tmp_path), upload_gcs=True)
    assert failed_item.status == runner.FAILED
    assert failed_item.stage == "upload"
    assert failed_item.article_count == 5
    assert failed_item.empty_content_count == 1
    assert failed_item.content_failure_count == 4
    assert failed_item.unusable_content_count == 5
    assert failed_item.guard_blocked is True
    assert failed_item.list_anomaly == news_crawler_common.LIST_ANOMALY_FETCH_FAILED


def test_collect_and_upload_section_handles_minimal_fake_collect_result(tmp_path, mocker):
    """크롤러 대역이 신규 이상 필드가 없거나 MagicMock 속성인 객체를 반환해도 기본값으로 안전하게 처리한다."""
    spec = runner.SECTION_BY_KEY["zdnet_battery"]
    fake_result = SimpleNamespace(
        file_path=str(tmp_path / spec.file_name),
        article_count=3,
        empty_content_count=1,
    )
    mocker.patch.object(runner, "run_section_crawler", return_value=fake_result)

    item = runner.collect_and_upload_section(spec, "20270101", str(tmp_path), upload_gcs=False)
    assert item.status == runner.SAVED
    assert item.article_count == 3
    assert item.empty_content_count == 1
    assert item.content_failure_count == 0
    assert item.guard_blocked is False
    assert item.list_anomaly == ""

    mock_result = mocker.MagicMock()
    mock_result.file_path = str(tmp_path / spec.file_name)
    mock_result.article_count = 2
    mock_result.empty_content_count = 0
    mocker.patch.object(runner, "run_section_crawler", return_value=mock_result)

    mock_item = runner.collect_and_upload_section(spec, "20270101", str(tmp_path), upload_gcs=False)
    assert mock_item.content_failure_count == 0
    assert mock_item.guard_blocked is False
    assert mock_item.list_anomaly == ""


def test_execute_logs_crawl_anomaly_warnings_and_keeps_exit_0(tmp_path, mocker, caplog):
    """0건(list_anomaly 유/무)·실패 문구·guard_blocked 섹션에 [수집 이상] WARNING 을 남기되 exit_code=0 을 유지한다."""
    _patch_all_crawlers(
        mocker,
        overrides_by_key={
            "thelec_battery": {"article_count": 0, "list_anomaly": ""},
            "thelec_defense_energy": {
                "article_count": 0,
                "list_anomaly": news_crawler_common.LIST_ANOMALY_SECTION_MISMATCH,
            },
            "etnews_electronics": {
                "article_count": 18,
                "empty_count": 0,
                "content_failure_count": 15,
                "guard_blocked": True,
            },
            "zdnet_semiconductor": {
                "article_count": 10,
                "empty_count": 1,
                "content_failure_count": 0,
                "guard_blocked": True,
                "list_anomaly": news_crawler_common.LIST_ANOMALY_FETCH_FAILED,
            },
            "etnews_it": {
                "article_count": 8,
                "empty_count": 1,
                "content_failure_count": 3,
                "guard_blocked": False,
            },
        },
    )
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=5)
    )

    caplog.set_level(logging.INFO, logger=runner.logger.name)
    args = runner.parse_args(
        [
            "--date",
            "20270101",
            "--sections",
            "thelec_battery",
            "thelec_defense_energy",
            "etnews_electronics",
            "zdnet_semiconductor",
            "etnews_it",
            "--data-dir",
            str(tmp_path),
        ]
    )
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 0
    assert outcome.result is not None
    assert outcome.result.ok is True

    warning_messages = [
        r.getMessage() for r in caplog.records if r.levelno == logging.WARNING and "[수집 이상]" in r.getMessage()
    ]
    assert warning_messages == [
        "[수집 이상] zdnet_semiconductor: 비정상 본문 1/10건 (빈 본문 1, 실패 문구 0, guard_blocked=True, list_anomaly=list_fetch_failed)",
        "[수집 이상] thelec_battery: 기사 0건 (list_anomaly=none)",
        "[수집 이상] thelec_defense_energy: 기사 0건 (list_anomaly=section_mismatch)",
        "[수집 이상] etnews_electronics: 비정상 본문 15/18건 (빈 본문 0, 실패 문구 15, guard_blocked=True)",
        "[수집 이상] etnews_it: 비정상 본문 4/8건 (빈 본문 1, 실패 문구 3, guard_blocked=False)",
    ]
    info_messages = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert any(m.startswith("[배치 요약] 일자=20270101") for m in info_messages)
    assert any(m.startswith("[배치 종료] date=20270101 status=completed") for m in info_messages)


def test_execute_does_not_log_crawl_anomaly_for_normal_minor_empty_content(tmp_path, mocker, caplog):
    """소수 빈 본문만 있고 실패 문구·차단·목록 이상이 없는 정상 섹션에서는 [수집 이상] WARNING 을 출력하지 않는다."""
    _patch_all_crawlers(
        mocker,
        overrides_by_key={
            "thelec_semiconductor": {
                "article_count": 20,
                "empty_count": 1,
                "content_failure_count": 0,
                "guard_blocked": False,
                "list_anomaly": "",
            },
        },
    )
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=19)
    )

    caplog.set_level(logging.WARNING, logger=runner.logger.name)
    args = runner.parse_args(
        ["--date", "20270101", "--sections", "thelec_semiconductor", "--data-dir", str(tmp_path)]
    )
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 0
    assert outcome.result is not None
    assert outcome.result.ok is True
    assert not any("[수집 이상]" in r.getMessage() for r in caplog.records)


def test_execute_does_not_log_crawl_anomaly_in_only_summary_mode(tmp_path, mocker, caplog):
    """--only-summary 모드에서는 크롤링을 수행하지 않으므로 [수집 이상] WARNING 이 출력되지 않는다."""
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=3)
    )

    caplog.set_level(logging.WARNING, logger=runner.logger.name)
    args = runner.parse_args(["--date", "20270101", "--only-summary", "--data-dir", str(tmp_path)])
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 0
    assert not any("[수집 이상]" in r.getMessage() for r in caplog.records)


def test_execute_skips_failed_items_from_crawl_anomaly_warning(tmp_path, mocker, caplog):
    """업로드 실패로 FAILED 처리된 섹션은 [섹션 실패 요약] ERROR 만 남기고 [수집 이상] WARNING 대상에서 제외한다."""
    _patch_all_crawlers(
        mocker,
        overrides_by_key={
            "zdnet_semiconductor": {
                "article_count": 0,
                "list_anomaly": news_crawler_common.LIST_ANOMALY_FETCH_FAILED,
            },
            "thelec_battery": {"article_count": 4, "empty_count": 0},
        },
    )

    def fail_zdnet_upload(*, local_file_path, **kwargs):
        if os.path.basename(local_file_path) == "zdnet_semiconductor_articles.json":
            raise RuntimeError("upload failed")
        return 0

    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", side_effect=fail_zdnet_upload)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=4)
    )

    caplog.set_level(logging.WARNING, logger=runner.logger.name)
    args = runner.parse_args(
        [
            "--date",
            "20270101",
            "--sections",
            "zdnet_semiconductor",
            "thelec_battery",
            "--data-dir",
            str(tmp_path),
        ]
    )
    outcome = runner.execute(args, batch_mode=False, env={})

    assert outcome.exit_code == 1
    assert not any("[수집 이상]" in r.getMessage() for r in caplog.records)
    assert any("[섹션 실패 요약] zdnet_semiconductor" in r.getMessage() for r in caplog.records)


# ============================================================
# F1-2 Stage 3: run_batch() -> batch_alert [수집 경고] 통합 검증
# ============================================================

def test_run_batch_sends_crawl_warn_on_20270101_zero_article_incident_with_exit_0(mocker):
    """전 섹션 예외 없음(exit 0)이지만 0건 섹션(2027-01-01 재현) 발생 시 [수집 경고] 를 발송하고 zero_article_streaks 를 기록한다."""
    t0 = dt.datetime(2027, 1, 1, 9, 3, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    bucket.put(
        batch_alert.STATE_BLOB,
        json.dumps(
            {
                "version": 1,
                "last_run": {
                    "run_id": "exec-prev",
                    "started_at": "2026-12-31T09:00:00Z",
                    "status": "ok",
                    "signature": "ok",
                    "failed_sections": [],
                    "section_streaks": {},
                    "streak": 0,
                    "since": None,
                },
                "pending": [],
            }
        ),
    )
    _patch_all_crawlers(
        mocker,
        overrides_by_key={
            "thelec_semiconductor": {"article_count": 2},
            "thelec_battery": {"article_count": 0, "list_anomaly": ""},
            "thelec_defense_energy": {
                "article_count": 0,
                "list_anomaly": news_crawler_common.LIST_ANOMALY_CONTAINER_MISSING,
            },
        },
    )
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=16)
    )
    sent = []

    code = runner.run_batch(
        ["--date", "20270101"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "tech-news-crawler-q9dff"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t0,
    )

    assert code == 0
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert len(sent) == 1
    assert "[수집 경고]" in sent[0]
    assert "`thelec_battery`: 기사 0건 (기간 내 일치 기사 없음 — 날짜 파싱 변경 또는 휴일 확인)" in sent[0]
    assert "`thelec_defense_energy`: 기사 0건 (목록 컨테이너 미발견 — HTML 구조 변경 의심)" in sent[0]
    assert "tech-news-crawler-q9dff" in sent[0]

    saved = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved["last_run"]["status"] == "ok"
    assert saved["last_run"]["zero_article_streaks"] == {
        "thelec_battery": 1,
        "thelec_defense_energy": 1,
    }


def test_run_batch_sends_crawl_warn_on_content_failure_spike_and_guard_blocked_with_exit_0(mocker):
    """전 섹션 예외 없음(exit 0)이지만 본문 실패 문구 급증·소표본 전원 실패·guard_blocked 발생 시 [수집 경고] 를 발송한다."""
    t0 = dt.datetime(2027, 1, 2, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    bucket.put(
        batch_alert.STATE_BLOB,
        json.dumps(
            {
                "version": 1,
                "last_run": {
                    "run_id": "exec-prev",
                    "started_at": "2027-01-01T09:00:00Z",
                    "status": "ok",
                    "signature": "ok",
                    "failed_sections": [],
                    "section_streaks": {},
                    "zero_article_streaks": {"thelec_battery": 1},
                    "streak": 0,
                    "since": None,
                },
                "pending": [],
            }
        ),
    )
    _patch_all_crawlers(
        mocker,
        overrides_by_key={
            "thelec_battery": {"article_count": 5},
            "etnews_electronics": {
                "article_count": 18,
                "empty_count": 0,
                "content_failure_count": 15,
                "guard_blocked": True,
            },
            "zdnet_battery": {
                "article_count": 2,
                "empty_count": 0,
                "content_failure_count": 2,
                "guard_blocked": False,
            },
            "thelec_semiconductor": {
                "article_count": 20,
                "empty_count": 1,
                "content_failure_count": 0,
                "guard_blocked": False,
            },
        },
    )
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=10)
    )
    sent = []

    code = runner.run_batch(
        ["--date", "20270102"],
        env={"CLOUD_RUN_JOB": "tech-news-crawler", "CLOUD_RUN_EXECUTION": "exec-content-warn"},
        bucket=bucket,
        send=sent.append,
        now=lambda: t0,
    )

    assert code == 0
    assert runner.LOCK_BLOB_NAME not in bucket.objects
    assert len(sent) == 1
    assert "[수집 경고]" in sent[0]
    assert "`etnews_electronics`: 비정상 본문 15/18건 (83.3% — 빈 본문 0건, 수집 실패 문구 15건, 연속 실패 차단 발동)" in sent[0]
    assert "`zdnet_battery`: 비정상 본문 2/2건 (100.0% — 빈 본문 0건, 수집 실패 문구 2건)" in sent[0]
    assert "thelec_semiconductor" not in sent[0]
    assert "기사 0건 섹션" not in sent[0]

    saved = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved["last_run"]["status"] == "ok"
    assert saved["last_run"]["zero_article_streaks"] == {}


def test_run_batch_respects_crawler_env_tuning_in_batch_alert(mocker):
    """run_batch(env=...) 의 CRAWLER_ZERO_ARTICLE_STREAK 설정이 notify_batch_run 으로 전달되어 경고를 제어한다."""
    t0 = dt.datetime(2027, 1, 2, 9, 0, tzinfo=pytz.UTC)
    bucket = FakeBucket(clock=lambda: t0)
    bucket.put(
        batch_alert.STATE_BLOB,
        json.dumps(
            {
                "version": 1,
                "last_run": {
                    "run_id": "exec-prev",
                    "started_at": "2027-01-01T09:00:00Z",
                    "status": "ok",
                    "signature": "ok",
                    "failed_sections": [],
                    "section_streaks": {},
                    "zero_article_streaks": {},
                    "streak": 0,
                    "since": None,
                },
                "pending": [],
            }
        ),
    )
    _patch_all_crawlers(mocker, overrides_by_key={"thelec_battery": {"article_count": 0}})
    mocker.patch.object(gcs_upload_json, "upload_local_file_to_gcs", return_value=0)
    mocker.patch.object(
        news_summarizer, "main", side_effect=lambda **kw: _summary_result(kw["data_dir"], summarized=18)
    )
    sent = []

    code1 = runner.run_batch(
        ["--date", "20270102"],
        env={
            "CLOUD_RUN_JOB": "tech-news-crawler",
            "CLOUD_RUN_EXECUTION": "exec-streak-1",
            batch_alert.ENV_ZERO_ARTICLE_STREAK: "2",
        },
        bucket=bucket,
        send=sent.append,
        now=lambda: t0,
    )
    assert code1 == 0
    assert sent == []
    saved1 = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved1["last_run"]["zero_article_streaks"] == {"thelec_battery": 1}

    t1 = t0 + dt.timedelta(days=1)
    code2 = runner.run_batch(
        ["--date", "20270103"],
        env={
            "CLOUD_RUN_JOB": "tech-news-crawler",
            "CLOUD_RUN_EXECUTION": "exec-streak-2",
            batch_alert.ENV_ZERO_ARTICLE_STREAK: "2",
        },
        bucket=bucket,
        send=sent.append,
        now=lambda: t1,
    )
    assert code2 == 0
    assert len(sent) == 1
    assert "[수집 경고]" in sent[0]
    assert "`thelec_battery`: 기사 0건 (2회 연속, 기간 내 일치 기사 없음 — 날짜 파싱 변경 또는 휴일 확인)" in sent[0]
    saved2 = json.loads(bucket.objects[batch_alert.STATE_BLOB]["data"].decode("utf-8"))
    assert saved2["last_run"]["zero_article_streaks"] == {"thelec_battery": 2}
