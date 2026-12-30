# 국내 테크 뉴스 수집·요약 배치 (Cloud Run Job: tech-news-crawler)
# 실행에 필요한 비밀 값은 모두 Secret Manager 환경 변수로 런타임에 주입합니다:
#   GEMINI_API_KEY, MATTERMOST_WEBHOOK_URL
# 이미지에는 config.json, .env, data/, docs/, .venv 를 넣지 않습니다 (.dockerignore 허용 목록 방식).

FROM python:3.14-slim-trixie

# Cloud Logging 즉시 출력, 읽기 전용 위치 .pyc 생성 차단, 패키지 경로 표준화
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app

WORKDIR /app

# 런타임 의존성(6개)을 먼저 설치해 소스만 변경된 빌드에서 레이어 캐시를 재사용합니다.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 비루트 실행 계정(app) 생성
RUN groupadd --system app && useradd --system -g app -m app

# 코드는 root 소유(읽기 전용)로 두고, 로컬·테스트용 작업 폴더(data/)만 app 소유로 둡니다.
COPY pyproject.toml ruff.toml news_crawler_run.py ./
COPY src/ src/
COPY scripts/ scripts/
COPY tests/ tests/
RUN mkdir -p data && chown app:app data

USER app

# 기본 실행은 KST 당일 3개 매체 10개 섹션 수집·GCS 업로드·Gemini 요약입니다.
# 특정 일자·매체 재실행은 Cloud Run Job 실행 시 --args 로 전달합니다.
# 예: gcloud run jobs execute tech-news-crawler --region=asia-northeast3 --args=--date,20261230
ENTRYPOINT ["python", "news_crawler_run.py"]
CMD []
