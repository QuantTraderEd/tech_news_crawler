import os
import sys
import logging
from dataclasses import dataclass

from google.cloud import storage

src_path = os.path.dirname(__file__)
pjt_home_path = os.path.join(src_path, os.pardir, os.pardir)
pjt_home_path = os.path.abspath(pjt_home_path)

# 로깅 설정
logger = logging.getLogger(__file__)
formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(filename)s %(lineno)d: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger.setLevel(logging.INFO)
stream_log = logging.StreamHandler(sys.stdout)
stream_log.setFormatter(formatter)
logger.addHandler(stream_log)

def download_gcs_to_local(
    file_name: str,
    bucket_name: str ='gcs-private-pjt-data',
    gcs_base_path: str ='news_data',
    date_str: str ='20000101',
    local_file_path: str = f'{pjt_home_path}/data',
    missing_ok: bool = False):

    """
    Google Cloud Storage에서 파일을 로컬로 다운로드합니다.

    Args:
        file_name (str): 다운로드할 GCS 내의 파일 이름 (예: 'news_data.json').
        bucket_name (str): GCS 버킷 이름.
        gcs_base_path (str): GCS 버킷 내의 기본 경로 (예: 'news_data').
        date_str (str, optional): GCS 경로에 사용할 날짜 문자열 (YYYYMMDD 형식).
                                  지정하지 않으면 과거 날짜 (20000101) 를 사용합니다.
        local_file_path (str): 파일을 저장할 로컬 디렉토리 경로.
        missing_ok (bool): 파일이 없는 것이 정상인 호출이면 True. GCS에 파일이 없을 때 ERROR 대신 INFO 로 남깁니다 (반환값은 같음).

    Returns:
        int: 0: 성공, 1: GCS에 파일 없음, 2: GCS 접근 오류
    """
    storage_client = storage.Client()
    try:
        bucket = storage_client.bucket(bucket_name)
    except Exception as e:
        logger.error(f"bucket '{bucket_name}': can not access!! {e}")
        return 2

    gcs_source_path = f"{gcs_base_path}/{date_str}/{file_name}"
    blob = bucket.blob(gcs_source_path)

    if not blob.exists():
        log_level = logging.INFO if missing_ok else logging.ERROR
        logger.log(log_level, f"GCS file 'gs://{bucket_name}/{gcs_source_path}' does not exist!!")
        return 1

    # 로컬 저장 경로 확인 및 생성
    os.makedirs(local_file_path, exist_ok=True)
    destination_file_name = os.path.join(local_file_path, file_name)

    logger.info(f"start download 'gs://{bucket_name}/{gcs_source_path}' to '{destination_file_name}'...")

    try:
        blob.download_to_filename(destination_file_name)
        logger.info(f"finish to download '{file_name}' to '{destination_file_name}'!!!")
    except Exception as e:
        logger.error(f"'{file_name}' download fail!!! => {e}")
        raise

    return 0

def download_bytes_with_generation(
    file_name: str,
    bucket_name: str = 'gcs-private-pjt-data',
    gcs_base_path: str = 'news_data',
    date_str: str = '20000101') -> tuple:
    """
    GCS 파일을 로컬 파일을 거치지 않고 메모리로 읽어, 내용과 그 내용의 generation 을 함께 돌려줍니다.
    generation 은 gcs_upload_json.upload_bytes_if_generation_match 의 조건으로 쓰면, 읽은 뒤 다른 실행이 바꾼 파일을
    덮어쓰지 않습니다. 조회한 generation 을 조건으로 내려받으므로 내용과 generation 은 항상 같은 시점의 것입니다.

    Args:
        file_name (str): GCS 내의 파일 이름 (예: 'summarized_posts_agg.json').
        bucket_name (str): GCS 버킷 이름.
        gcs_base_path (str): GCS 버킷 내의 기본 경로 (예: 'news_data').
        date_str (str, optional): GCS 경로에 사용할 날짜 문자열 (YYYYMMDD 형식).
                                  지정하지 않으면 과거 날짜 (20000101) 를 사용합니다.

    Returns:
        tuple: (내용 bytes, generation int). 파일이 없으면 (None, 0)

    Raises:
        Exception: GCS 예외는 그대로 올립니다 (download_gcs_to_local 과 달리 정수 반환 코드로 바꾸지 않음).
    """
    gcs_source_path = f"{gcs_base_path}/{date_str}/{file_name}"

    try:
        blob = storage.Client().bucket(bucket_name).get_blob(gcs_source_path)
        if blob is None:
            logger.info(f"GCS file 'gs://{bucket_name}/{gcs_source_path}' does not exist.")
            return None, 0
        generation = blob.generation
        content = blob.download_as_bytes(if_generation_match=generation)
    except Exception as e:
        logger.error(f"'gs://{bucket_name}/{gcs_source_path}' read fail!!! => {e}")
        raise

    logger.info(f"finish to read 'gs://{bucket_name}/{gcs_source_path}' (generation {generation}, {len(content)} bytes)")
    return content, generation


@dataclass(frozen=True)
class NewsArticlesDownloadResult:
    """GCS news_data/{date}/ 에서 섹션별 기사 JSON 을 내려받은 결과."""

    downloaded_sources: tuple[str, ...]
    missing_sources: tuple[str, ...]
    failed_sources: tuple[str, ...]


def download_news_articles_to_local(
    sources: list[str] | tuple[str, ...],
    date_str: str,
    local_file_path: str,
    bucket_name: str = "gcs-private-pjt-data",
    gcs_base_path: str = "news_data",
) -> NewsArticlesDownloadResult:
    """
    지정한 섹션 목록의 `{source}_articles.json` 파일들을 GCS `news_data/{date_str}/` 에서 로컬 폴더로 내려받습니다.
    일부 섹션 파일이 GCS 에 없거나 내려받기에 실패해도 나머지 섹션 다운로드를 계속 시도하고,
    성공·누락·실패 섹션 목록을 NewsArticlesDownloadResult 로 돌려줍니다.
    """
    downloaded: list[str] = []
    missing: list[str] = []
    failed: list[str] = []

    for source in sources:
        file_name = f"{source}_articles.json"
        try:
            ret = download_gcs_to_local(
                file_name=file_name,
                bucket_name=bucket_name,
                gcs_base_path=gcs_base_path,
                date_str=date_str,
                local_file_path=local_file_path,
                missing_ok=True,
            )
        except Exception as exc:
            logger.error(f"기사 파일 '{file_name}' GCS 내려받기 중 예외 발생: {exc}")
            failed.append(source)
            continue

        if ret == 0:
            downloaded.append(source)
        elif ret == 1:
            logger.warning(
                f"GCS 에 기사 파일이 없어 건너뜁니다: gs://{bucket_name}/{gcs_base_path}/{date_str}/{file_name}"
            )
            missing.append(source)
        else:
            logger.error(f"기사 파일 '{file_name}' GCS 내려받기 실패 (ret={ret})")
            failed.append(source)

    return NewsArticlesDownloadResult(
        downloaded_sources=tuple(downloaded),
        missing_sources=tuple(missing),
        failed_sources=tuple(failed),
    )
