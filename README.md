# tech_news_crawler

국내 테크 뉴스 3개 매체(ZDNet Korea, 디일렉, ETNews) 12개 섹션의 기사를 UTC 기준으로 수집하고, Gemini(`gemini-3.5-flash-lite`)로 증분 요약해 GCS(`gs://gcs-private-pjt-data/news_data/{YYYYMMDD}/`)에 적재하는 **Cloud Run Job** 배치 파이프라인입니다.

적재된 13개 JSON 산출물은 하류 검색·RAG 서비스(`tech_news_search`)가 매일 19:00 KST에 동기화합니다.

## 동작 개요

1. **실행 잠금 획득 (배치 모드)**: `batch_state/tech_news_crawler.lock` 을 세대 조건부 쓰기로 획득합니다. 다른 실행이 만료(45분) 전 잠금을 쥐고 있으면 수집 없이 종료 코드 `0` 으로 끝납니다.
2. **작업 폴더 격리**: 배치 모드는 임시 폴더(`tempfile.TemporaryDirectory`)를 사용하고 종료 시 자동 삭제합니다. 로컬 수동 실행은 기본 `data/` 폴더를 사용합니다.
3. **3개 매체 12개 섹션 순차 수집 및 GCS 업로드**:
   - ZDNet(4): `반도체`, `자동차`, `배터리`, `컴퓨팅` (달력 3일)
   - 디일렉(5): `반도체`, `배터리`, `방산에너지`, `소재장비`, `디스플레이` (달력 3일)
   - ETNews(3): `전자`, `SW`, `IT` (달력 2일)
   - 각 기사 상세 페이지 1회 요청에서 본문과 함께 작성 시각(`published_at`)·수정 시각(`modified_at`, ISO-8601 UTC 초 단위 `+00:00`)을 JSON-LD(`NewsArticle`) → `<meta>` → DOM → 목록 시각 순으로 추출해 UTC 기준 게시 일자(`published_date`, `YYYY-MM-DD`)와 함께 저장합니다.
   - 섹션별 부분 실패를 격리해 1개 섹션이 실패해도 나머지 섹션 수집·업로드·요약을 끝까지 수행한 뒤 종료 코드 `1` 로 알립니다.
4. **Gemini 증분 요약 (`summarized_news.json`)**:
   - GCS 당일·전일 `summarized_news.json` 에서 같은 URL의 유효 요약을 재사용하고, 신규 기사만 통합 `GeminiClient` 로 호출합니다.
   - `429 RetryInfo`·`Retry-After` 기반 대기 재시도, `5xx`·전송 오류 지수 백오프, 호출당(180초)·실행당(900초) 시간 한도 및 동적 타임아웃, 치명 오류(`401`/`403`/`404`/API 키 오류/일일·장기 `429`/연속 5건 일시 장애) 시 즉시 중단(Circuit Breaker)을 적용합니다.
   - 중단 시에도 남은 섹션의 기존 재사용 요약은 계속 보존하고, 유효 요약이 1건 이상이면 원자적으로 저장·업로드한 뒤 종료 코드 `1` 과 Mattermost 요약 중단 알림을 보냅니다.
   - `(date, url)` 내림차순으로 정렬하고 6개 키(`title`, `date`, `published_at`, `modified_at`, `url`, `summary`) 스키마로 원자적 저장·업로드합니다(기존 요약 재사용 시에도 최신 기사의 `published_at`·`modified_at` 반영, 과거 스키마 입력은 `null` 호환).
   - 대상 섹션이 모두 실패하거나 기사 파일이 전량 누락되거나 중단 시 유효 요약이 0건이면 기존 `summarized_news.json` 을 덮어쓰지 않고 실패 처리합니다.
5. **Mattermost 운영 알림 (배치 모드)**: `MATTERMOST_WEBHOOK_URL` 이 설정되어 있으면 실패·부분 실패·수집 경고(`crawl_warn`)·요약 실패 경고·비정상 종료·복구·초기 활성화 알림을 전송합니다. 예외 없이 완료된 섹션에서도 섹션 기사 0건, 비정상 본문(빈 본문 + 수집 실패 문구) 비율 급증·소표본 전원 실패 문구, 연속 실패 차단 발동 같은 크롤러 구조 변경·품질 이상이 감지되면 종료 코드 `0` 을 유지한 채 `[수집 경고]` 알림을 보냅니다. VM 미가동 시간의 미전송 알림은 `batch_state/tech_news_crawler.json` 에 최대 50건·7일간 보관했다가 다음 실행에서 재전송합니다.

## 하류(`tech_news_search`) 데이터 계약

- **GCS 경로**: `gs://gcs-private-pjt-data/news_data/{YYYYMMDD}/` (UTC 기준 일자)
- **산출 파일 13개**:
  - `zdnet_{semiconductor,automotive,battery,computing}_articles.json`
  - `thelec_{semiconductor,battery,defense_energy,materials_equipment,display}_articles.json`
  - `etnews_{electronics,software,it}_articles.json`
  - `summarized_news.json`
- **JSON 스키마**:
  - `*_articles.json`: `title`, `url`, `published_date` (UTC `YYYY-MM-DD`), `published_at` (ISO-8601 UTC 초 단위 `+00:00` 또는 `null`), `modified_at` (ISO-8601 UTC 초 단위 `+00:00` 또는 `null`), `content` (`author` 선택)
  - `summarized_news.json`: `title`, `date` (UTC `YYYY-MM-DD`), `published_at`, `modified_at`, `url`, `summary` (`(date, url)` 내림차순)
- **보조 상태 경로**: `batch_state/tech_news_crawler.{lock,json}` (`news_data/` 와 분리)

## 개발 환경 설치

Python 3.14를 사용합니다.

```bash
python3.14 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
```

### 설정 및 비밀

| 항목 | 환경 변수 (우선) | 로컬 폴백 | 비고 |
| --- | --- | --- | --- |
| Gemini API 키 | `GEMINI_API_KEY` | 프로젝트 루트 `config.json` 의 `"GEMINI_API_KEY"` | 최초 Gemini 호출 시 지연 로드 |
| Mattermost 웹훅 | `MATTERMOST_WEBHOOK_URL` | 없음 (미설정 시 무동작) | 배치 모드 전용 |
| Gemini 실행 예산/타임아웃 (선택) | `GEMINI_RUN_BUDGET_SEC` (`900`, `0`=무제한), `GEMINI_CALL_TIMEOUT_SEC` (`180`), `GEMINI_REQUEST_TIMEOUT_SEC` (`120`), `GEMINI_MAX_RETRY_DELAY_SEC` (`65`), `GEMINI_CONSECUTIVE_FAILURE_LIMIT` (`5`) | 기본값 자동 적용 | 긴급 운영 튜닝용 선택 변수 |
| 크롤러 이상 경고 임계치 (선택) | `CRAWLER_ZERO_ARTICLE_STREAK` (`1`, `0`=비활성화), `CRAWLER_UNUSABLE_CONTENT_RATIO` (`0.30`, `0`=비활성화), `CRAWLER_UNUSABLE_MIN_ARTICLES` (`3`), `CRAWLER_UNUSABLE_MIN_COUNT` (`2`) | 기본값 자동 적용 | 배치 모드 `[수집 경고]` 튜닝용 선택 변수 |

`config.json` 과 `.env` 는 저장소·컨테이너 이미지·로그에 절대 포함하지 않습니다.

## 실행 방법

### 로컬 수동 실행

```bash
# UTC 오늘 12개 섹션 수집·업로드·요약
.venv/bin/python news_crawler_run.py
# 또는 래퍼 스크립트 사용
./scripts/run_news_batch.sh

# 실행 계획만 확인 (외부 요청·폴더 생성 없음)
.venv/bin/python news_crawler_run.py --dry-run

# 특정 일자, GCS 업로드 없이 로컬 data/ 에만 저장
.venv/bin/python news_crawler_run.py --date 20261230 --no-upload-gcs

# 특정 매체만 재수집 (요약 생략)
.venv/bin/python news_crawler_run.py --media thelec --no-summary

# 요약 단계만 실행 (로컬은 --data-dir 우선, --from-gcs 지정 시 GCS에서 다운로드)
.venv/bin/python news_crawler_run.py --date 20261230 --only-summary
.venv/bin/python news_crawler_run.py --date 20261230 --only-summary --from-gcs
```

### CLI 옵션

| 옵션 | 기본값 | 설명 |
| --- | --- | --- |
| `--date`, `-d`, 위치 인자 | UTC 오늘 (`YYYYMMDD`) | 수집·요약 기준 일자 |
| `--media MEDIA [...]` | 전체 (`zdnet`, `thelec`, `etnews`) | 지정한 매체만 처리 |
| `--sections SECTION [...]` | 전체 12개 섹션 | 지정한 섹션 키만 처리 (예: `zdnet_semiconductor thelec_battery`) |
| `--upload-gcs` / `--no-upload-gcs` | `--upload-gcs` | 수집 JSON 및 `summarized_news.json` 의 GCS 업로드 여부 |
| `--summary` / `--no-summary` | `--summary` | 뉴스 요약 단계 실행 여부 |
| `--only-summary` | `False` | 크롤링을 건너뛰고 요약만 실행 (배치 모드는 GCS 자동 다운로드) |
| `--from-gcs` | `False` | `--only-summary` 수동 실행 시 GCS `news_data/{date}/` 에서 기사 JSON 다운로드 |
| `--data-dir PATH` | 배치: 임시 폴더 / 수동: `data/` | 중간 JSON 작업 폴더 지정 (`BATCH_WORK_DIR` 환경 변수도 지원) |
| `--dry-run` | `False` | 대상 일자·섹션·모드·작업 폴더 계획만 출력하고 종료 |

### 종료 코드

- `0`: 대상 섹션 수집·업로드 및 요약 정상 완료 (또는 `--dry-run` 완료, 다른 배치가 잠금을 보유 중이라 건너뜀)
- `1`: 1개 이상 섹션 수집·업로드·다운로드 실패, 요약 치명 오류, 잠금 획득 GCS 오류, 예기치 않은 예외 (배치 모드는 인자 오류 포함)
- `2`: 수동 실행 시 CLI 인자 오류

## Cloud Run Job 운영

| 항목 | 설정 |
| --- | --- |
| Job 이름 / 리전 | `tech-news-crawler` / `asia-northeast3` |
| 스케줄러 | `tech-news-crawler-scheduler-trigger` (`0 18 * * *`, `Asia/Seoul`) |
| 리소스 / 제한 | `1 vCPU`, `2 GiB`, `--tasks=1`, `--parallelism=1`, `--max-retries=0`, `--task-timeout=30m` |
| 실행 계정 | `sa-pvt-pjt-cloudrun-tncrawl` (`gcs-private-pjt-data` `roles/storage.objectUser` + 두 비밀 `secretAccessor`) |
| 비밀 연결 | `GEMINI_API_KEY=gemini-api-key:latest`, `MATTERMOST_WEBHOOK_URL=tech-news-crawler-mattermost-webhook-url:latest` |
| CI/CD | `cloudbuild.yml` — `Build → Test(ruff+pytest) → Push(불변 태그+latest) → Deploy(불변 태그)` |

### 자주 쓰는 운영 명령

```bash
# 즉시 실행
gcloud run jobs execute tech-news-crawler --region=asia-northeast3 --wait

# 드라이런 확인 (잠금·알림·외부 요청 없음)
gcloud run jobs execute tech-news-crawler --region=asia-northeast3 --args=--dry-run --wait

# 특정 일자 재수집·재요약
gcloud run jobs execute tech-news-crawler --region=asia-northeast3 --args=--date,20261230 --wait

# 특정 매체만 재수집 (요약 제외)
gcloud run jobs execute tech-news-crawler --region=asia-northeast3 --args=--media,thelec,--no-summary --wait

# GCS 기사 파일로 요약만 재실행
gcloud run jobs execute tech-news-crawler --region=asia-northeast3 --args=--date,20261230,--only-summary --wait

# 보관 중인 알림 상태 확인
gcloud storage cat gs://gcs-private-pjt-data/batch_state/tech_news_crawler.json
```

## 프로젝트 구조

```text
tech_news_crawler/
├── news_crawler_run.py              # 통합 CLI 진입점 (Cloud Run Job ENTRYPOINT + 로컬 수동 실행)
├── pyproject.toml                   # 패키지·pytest 설정
├── requirements.txt                 # 런타임 의존성 6개
├── requirements-dev.txt             # 개발·테스트 의존성 (pytest, pytest-mock, ruff)
├── ruff.toml                        # Python 3.14 린트 설정
├── Dockerfile                       # python:3.14-slim-trixie 슬림 이미지 (비루트 app)
├── .dockerignore                    # 허용 목록 방식 (비밀·데이터·문서 차단)
├── cloudbuild.yml                   # 4단계 Cloud Build CI/CD 파이프라인
├── scripts/
│   └── run_news_batch.sh            # 로컬 실행 래퍼 스크립트
├── src/services/
│   ├── news_crawler_common.py       # 데스크톱 UA, HTTP 재시도, 원자적 JSON 저장, 시각 추출·정규화, 본문 유효성·이상 계측, 연속 실패 차단, 집계 로그
│   ├── news_crawler_zdnet.py        # ZDNet Korea 4개 섹션 크롤러
│   ├── news_crawler_thelec.py       # 디일렉 5개 섹션 크롤러
│   ├── news_crawler_etnews.py       # ETNews 3개 섹션 크롤러
│   ├── news_summarizer.py           # 12개 섹션 Gemini 증분 요약기 (재사용 보존·중단 보호)
│   ├── gemini_client.py             # 통합 GeminiClient (429 RetryInfo·시간 한도·Circuit Breaker)
│   ├── gemini_config.py             # GEMINI_API_KEY 환경 변수 우선 + config.json 폴백 로더
│   ├── gcs_upload_json.py           # GCS 업로드 및 generation 조건부 쓰기
│   ├── gcs_download_json.py         # GCS 다운로드·generation 읽기·기사 일괄 다운로드
│   ├── run_lock.py                  # GCS 실행 잠금 (batch_state/tech_news_crawler.lock)
│   └── batch_alert.py               # Mattermost 알림·크롤러 이상 판정·오프라인 보관 (batch_state/tech_news_crawler.json)
└── tests/                           # 단위·통합 테스트 (conftest.py 가 네트워크·GCS·data/ 쓰기 자동 차단)
```

## 테스트 및 린트

```bash
# 전체 단위 테스트 (네트워크·GCS·data/ 쓰기 자동 차단)
.venv/bin/python -m pytest -q

# 린트 검사 (Cloud Build Test 단계와 동일 기준)
.venv/bin/ruff check --no-cache --select E,F,I,W --ignore E501 --line-length 120 --target-version py314 .
```

### 로컬 Docker 이미지 빌드 및 검증

```bash
docker build -t tech-news-crawler:local .
docker run --rm tech-news-crawler:local --dry-run
```
