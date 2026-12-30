import os
import logging
from unittest.mock import MagicMock

import pytest
from google.api_core.exceptions import Forbidden, PreconditionFailed

from src.services import gcs_download_json

# 실행: .venv/bin/python -m pytest tests/test_gcs_download_json.py -q
# 실제 GCS 에는 접근하지 않는다. 다운로드한 파일은 tmp_path 에만 쓴다.


# --- download_gcs_to_local (storage.Client 를 목 처리, 저장 위치는 tmp_path) ---

@pytest.fixture
def mock_storage(mocker):
    client = MagicMock()
    mocker.patch.object(gcs_download_json.storage, 'Client', return_value=client)
    return client


def test_download_returns_0_and_saves_file_under_given_directory(mock_storage, tmp_path):
    blob = mock_storage.bucket.return_value.blob.return_value
    blob.exists.return_value = True
    target_dir = tmp_path / "data"

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(target_dir))

    assert ret == 0
    mock_storage.bucket.return_value.blob.assert_called_once_with('news_data/20261115/u_posts.json')
    blob.download_to_filename.assert_called_once_with(os.path.join(str(target_dir), 'u_posts.json'))
    assert target_dir.is_dir()


def test_download_returns_1_when_blob_missing(mock_storage, tmp_path):
    blob = mock_storage.bucket.return_value.blob.return_value
    blob.exists.return_value = False

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path))

    assert ret == 1
    blob.download_to_filename.assert_not_called()


def test_download_returns_2_when_bucket_access_fails(mock_storage, tmp_path):
    mock_storage.bucket.side_effect = Exception("no access")

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path))

    assert ret == 2


def test_download_reraises_when_download_fails(mock_storage, tmp_path):
    blob = mock_storage.bucket.return_value.blob.return_value
    blob.exists.return_value = True
    blob.download_to_filename.side_effect = OSError("disk error")

    with pytest.raises(OSError):
        gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path))


# --- download_gcs_to_local: missing_ok (파일이 없는 것이 정상인 호출) ---

MISSING_MESSAGE = "GCS file 'gs://gcs-private-pjt-data/news_data/20261115/u_posts.json' does not exist!!"


def _logged(caplog):
    """이 모듈 로거의 (등급, 메시지) 목록"""
    return [(r.levelno, r.getMessage()) for r in caplog.records if r.name == gcs_download_json.logger.name]


def test_download_missing_blob_logs_info_without_error_when_missing_ok(mock_storage, tmp_path, caplog):
    """missing_ok=True 이고 파일이 없으면 1 을 돌려주고, ERROR 이상 기록 없이 INFO 기록만 남긴다."""
    blob = mock_storage.bucket.return_value.blob.return_value
    blob.exists.return_value = False
    caplog.set_level(logging.INFO, logger=gcs_download_json.logger.name)

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path),
                                                  missing_ok=True)

    assert ret == 1
    blob.download_to_filename.assert_not_called()
    assert _logged(caplog) == [(logging.INFO, MISSING_MESSAGE)]


@pytest.mark.parametrize("kwargs", [{}, {"missing_ok": False}], ids=["default", "false"])
def test_download_missing_blob_logs_error_unless_missing_ok(mock_storage, tmp_path, caplog, kwargs):
    """missing_ok 를 주지 않거나 False 이면 파일이 없을 때 지금처럼 ERROR 를 남긴다."""
    mock_storage.bucket.return_value.blob.return_value.exists.return_value = False
    caplog.set_level(logging.INFO, logger=gcs_download_json.logger.name)

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path),
                                                  **kwargs)

    assert ret == 1
    assert _logged(caplog) == [(logging.ERROR, MISSING_MESSAGE)]


@pytest.mark.parametrize("missing_ok", [False, True])
def test_download_success_is_the_same_regardless_of_missing_ok(mock_storage, tmp_path, caplog, missing_ok):
    blob = mock_storage.bucket.return_value.blob.return_value
    blob.exists.return_value = True
    caplog.set_level(logging.INFO, logger=gcs_download_json.logger.name)

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path),
                                                  missing_ok=missing_ok)

    assert ret == 0
    blob.download_to_filename.assert_called_once_with(os.path.join(str(tmp_path), 'u_posts.json'))
    assert [level for level, _ in _logged(caplog)] == [logging.INFO, logging.INFO]


@pytest.mark.parametrize("missing_ok", [False, True])
def test_download_bucket_access_error_is_the_same_regardless_of_missing_ok(mock_storage, tmp_path, caplog,
                                                                           missing_ok):
    """버킷 접근 오류는 파일 없음이 아니므로 missing_ok=True 여도 2 와 ERROR 다."""
    mock_storage.bucket.side_effect = Exception("no access")
    caplog.set_level(logging.INFO, logger=gcs_download_json.logger.name)

    ret = gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path),
                                                  missing_ok=missing_ok)

    assert ret == 2
    assert [level for level, _ in _logged(caplog)] == [logging.ERROR]


@pytest.mark.parametrize("missing_ok", [False, True])
def test_download_failure_is_reraised_regardless_of_missing_ok(mock_storage, tmp_path, caplog, missing_ok):
    """내려받기 예외는 missing_ok=True 여도 ERROR 를 남기고 그대로 올린다."""
    blob = mock_storage.bucket.return_value.blob.return_value
    blob.exists.return_value = True
    blob.download_to_filename.side_effect = OSError("disk error")
    caplog.set_level(logging.INFO, logger=gcs_download_json.logger.name)

    with pytest.raises(OSError, match="disk error"):
        gcs_download_json.download_gcs_to_local('u_posts.json', date_str='20261115', local_file_path=str(tmp_path),
                                                missing_ok=missing_ok)

    assert [level for level, _ in _logged(caplog)] == [logging.INFO, logging.ERROR]


# --- download_bytes_with_generation (로컬 파일 없이 내용과 generation 을 함께 읽기) ---

def test_download_bytes_with_generation_returns_bytes_and_generation(mock_storage):
    """조회한 generation 을 조건으로 내려받아, 내용과 generation 이 같은 시점의 것이 되게 한다."""
    bucket = mock_storage.bucket.return_value
    blob = bucket.get_blob.return_value
    blob.generation = 7
    blob.download_as_bytes.return_value = "[\"한글 🚀\"]".encode("utf-8")

    result = gcs_download_json.download_bytes_with_generation('summarized_posts_agg.json', date_str='20261115')

    assert result == ("[\"한글 🚀\"]".encode("utf-8"), 7)
    mock_storage.bucket.assert_called_once_with('gcs-private-pjt-data')
    bucket.get_blob.assert_called_once_with('news_data/20261115/summarized_posts_agg.json')
    blob.download_as_bytes.assert_called_once_with(if_generation_match=7)
    blob.download_to_filename.assert_not_called()


def test_download_bytes_with_generation_missing_returns_none_and_zero(mock_storage):
    mock_storage.bucket.return_value.get_blob.return_value = None

    assert gcs_download_json.download_bytes_with_generation(
        'x.json', bucket_name='b', gcs_base_path='base', date_str='20261115') == (None, 0)
    mock_storage.bucket.assert_called_once_with('b')
    mock_storage.bucket.return_value.get_blob.assert_called_once_with('base/20261115/x.json')


@pytest.mark.parametrize("failing_step", ["bucket", "get_blob", "download"])
def test_download_bytes_with_generation_propagates_gcs_errors(mock_storage, failing_step):
    """GCS 예외는 반환 코드나 '파일 없음'으로 바꾸지 않고 그대로 올린다 (읽는 사이 파일이 바뀐 412 도 마찬가지)."""
    bucket = mock_storage.bucket.return_value
    blob = bucket.get_blob.return_value
    blob.generation = 7
    error = Forbidden("no access")
    if failing_step == "bucket":
        mock_storage.bucket.side_effect = error
    elif failing_step == "get_blob":
        bucket.get_blob.side_effect = error
    else:
        error = PreconditionFailed("changed while reading")
        blob.download_as_bytes.side_effect = error

    with pytest.raises(type(error)) as exc_info:
        gcs_download_json.download_bytes_with_generation('x.json', date_str='20261115')

    assert exc_info.value is error


# --- download_news_articles_to_local (--only-summary GCS 기사 일괄 다운로드) ---

def test_download_news_articles_to_local_all_succeed(mocker, tmp_path):
    """지정한 모든 섹션 파일이 GCS 에 있으면 모두 내려받고 downloaded_sources 에 순서대로 기록한다."""
    mock_dl = mocker.patch.object(gcs_download_json, "download_gcs_to_local", return_value=0)
    sources = ["zdnet_semiconductor", "thelec_battery", "etnews_it"]

    result = gcs_download_json.download_news_articles_to_local(
        sources=sources,
        date_str="20261230",
        local_file_path=str(tmp_path),
        bucket_name="custom-bucket",
        gcs_base_path="custom_news",
    )

    assert result == gcs_download_json.NewsArticlesDownloadResult(
        downloaded_sources=tuple(sources),
        missing_sources=(),
        failed_sources=(),
    )
    assert [c.kwargs for c in mock_dl.call_args_list] == [
        {
            "file_name": f"{src}_articles.json",
            "bucket_name": "custom-bucket",
            "gcs_base_path": "custom_news",
            "date_str": "20261230",
            "local_file_path": str(tmp_path),
            "missing_ok": True,
        }
        for src in sources
    ]


def test_download_news_articles_to_local_classifies_missing_and_failures(mocker, tmp_path, caplog):
    """일부 섹션이 누락(1)·버킷 오류(2)·예외여도 멈추지 않고 나머지 섹션을 내려받아 결과를 분류한다."""
    outcomes = {
        "zdnet_semiconductor_articles.json": 0,
        "thelec_battery_articles.json": 1,
        "etnews_electronics_articles.json": 2,
        "etnews_software_articles.json": OSError("network broken"),
        "etnews_it_articles.json": 0,
    }

    def fake_download(*, file_name, **kwargs):
        outcome = outcomes[file_name]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    mocker.patch.object(gcs_download_json, "download_gcs_to_local", side_effect=fake_download)
    caplog.set_level(logging.WARNING, logger=gcs_download_json.logger.name)

    result = gcs_download_json.download_news_articles_to_local(
        sources=["zdnet_semiconductor", "thelec_battery", "etnews_electronics", "etnews_software", "etnews_it"],
        date_str="20261230",
        local_file_path=str(tmp_path),
    )

    assert result == gcs_download_json.NewsArticlesDownloadResult(
        downloaded_sources=("zdnet_semiconductor", "etnews_it"),
        missing_sources=("thelec_battery",),
        failed_sources=("etnews_electronics", "etnews_software"),
    )
    levels = [level for level, _ in _logged(caplog)]
    assert levels == [logging.WARNING, logging.ERROR, logging.ERROR]


def test_download_news_articles_to_local_all_missing(mocker, tmp_path):
    """모든 섹션 파일이 GCS 에 없으면 downloaded_sources 가 비어 있고 전부 missing_sources 로 기록된다."""
    mocker.patch.object(gcs_download_json, "download_gcs_to_local", return_value=1)
    sources = ["zdnet_semiconductor", "thelec_battery"]

    result = gcs_download_json.download_news_articles_to_local(
        sources=sources,
        date_str="20261230",
        local_file_path=str(tmp_path),
    )

    assert result.downloaded_sources == ()
    assert result.missing_sources == tuple(sources)
    assert result.failed_sources == ()
