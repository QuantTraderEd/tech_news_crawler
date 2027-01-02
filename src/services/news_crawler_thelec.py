import os
import re
import sys
import time  # noqa: F401 - 요청 대기와 재시도 대기는 news_crawler_common 이 한다. 테스트가 이 모듈 이름으로 time.sleep 을 바꾸므로 남겨 둔다.
import logging
import datetime as dt
import traceback

import requests
from bs4 import BeautifulSoup
from fake_useragent import UserAgent

from src.services import news_crawler_common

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

utc_timezone = dt.timezone.utc

# 날짜 파싱 실패 시 반환하는 값. 충분히 오래된 날짜라 수집 기간 필터에서 제외된다.
PARSE_FAILED_DATETIME = dt.datetime(1970, 1, 1)

# 목록을 읽는 최대 쪽수
THELEC_MAX_PAGES = 3
# 목록 쪽 요청이 이만큼 이어서 실패하면 목록 읽기를 멈춘다.
MAX_CONSECUTIVE_PAGE_FAILURES = 2
# 요청 타임아웃(초)
THELEC_REQUEST_TIMEOUT_SEC = 15

class ThelecNewsCrawler:
    """
    디일렉(thelec.kr) 뉴스 웹사이트에서 기사를 크롤링하는 클래스.
    target_section 으로 지정한 섹션(기본값: 반도체)의 뉴스를 가져옵니다.
    """

    def __init__(self, base_url: str, target_section: str = "반도체"):
        self.base_url = base_url
        self.target_section = target_section  # 목록 화면이 이 섹션의 것인지 확인하는 데 쓴다
        self.ua = UserAgent(platforms=news_crawler_common.UA_PLATFORMS)
        self._update_headers()
        self._guard = news_crawler_common.FailureGuard()  # 기사 요청의 연속 실패 차단
        self.last_list_anomaly: str = ""
        self._last_page_read_count: int | None = None
        self._date_only_urls: set[str] = set()  # 목록에 시간 없이 YYYY-MM-DD 만 적혀 상세 시각 재검증이 필요한 URL

        self.end_date = dt.datetime.now(utc_timezone)
        self.start_date = self.end_date - dt.timedelta(days=3)
        logger.info(f"ThelecNewsCrawler initialized for base URL: {self.base_url}")
        logger.info(f"Target section: {self.target_section}")

    def set_target_date_range(self, start_date: dt.datetime, end_date: dt.datetime):
        """
        뉴스 기사 필터링 일자 설정 함수
        """
        self.start_date = start_date
        self.end_date = end_date
        logger.info(f"start_date=> {start_date}")
        logger.info(f"end_date=> {end_date}")

    def _update_headers(self):
        """랜덤한 데스크톱 User-Agent를 사용하여 헤더를 업데이트합니다."""
        self.headers = news_crawler_common.build_headers(
            news_crawler_common.pick_desktop_user_agent(self.ua))

    def _get_with_retry(self, url: str) -> requests.Response:
        """
        개발 VM 에서는 요청 직전에 잠시 쉬고(운영에서는 쉬지 않음), 새 데스크톱 헤더로 GET 요청합니다.
        한 요청의 재시도는 같은 헤더로 하며, 재시도 사이에는 요청 대기를 더하지 않습니다.
        """
        news_crawler_common.wait_before_request()
        self._update_headers()
        return news_crawler_common.get_with_retry(url, self.headers, timeout=THELEC_REQUEST_TIMEOUT_SEC)

    def _parse_date(self, datetime_str: str) -> dt.datetime:
        """
        날짜 문자열을 datetime 객체로 파싱합니다.
        디일렉 날짜 형식:YYYY-MM-DD HH:MM (예: 2025-05-29 08:52)
        """
        try:
            # 시간 정보가 포함된 경우
            if ':' in datetime_str:
                return dt.datetime.strptime(datetime_str.strip(), "%Y-%m-%d %H:%M")
            # 날짜만 있는 경우
            else:
                return dt.datetime.strptime(datetime_str.strip(), "%Y-%m-%d")
        except ValueError as e:
            logger.error(f"Failed to parse date string '{datetime_str}': {e}")
            return PARSE_FAILED_DATETIME  # 파싱 실패 시 매우 오래된 날짜 반환하여 필터링되도록 함

    def _resolve_list_datetime(self, text: str) -> dt.datetime | None:
        """
        목록에 적힌 게시 시각을 KST(+09:00)로 해석한 뒤 UTC datetime 으로 바꿉니다.
          - "MM-DD HH:MM" (올해 기사, 예: "01-01 15:44"): end_date(KST) 기준 연도를 붙여 해석
          - "YYYY-MM-DD HH:MM" (예: "2026-12-31 15:44"): 그대로 해석
          - "YYYY-MM-DD" (디일렉 연초 작년 기사 표기, 예: "2026-12-31"): KST 해당 일자 00:00 으로 해석
        형식이 다르거나 없는 날짜면 None 을 돌려줍니다.
        """
        text = text.strip()
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2})?', text):
            published_datetime = self._parse_date(text)
            if published_datetime == PARSE_FAILED_DATETIME:
                return None
            return published_datetime.replace(tzinfo=news_crawler_common.KST_OFFSET).astimezone(utc_timezone)

        if not re.fullmatch(r'\d{2}-\d{2} \d{2}:\d{2}', text):
            return None

        end_date_utc = (
            self.end_date.replace(tzinfo=utc_timezone)
            if self.end_date.tzinfo is None
            else self.end_date.astimezone(utc_timezone)
        )
        end_date_kst = end_date_utc.astimezone(news_crawler_common.KST_OFFSET)
        for year in (end_date_kst.year, end_date_kst.year - 1):
            published_datetime = self._parse_date(f"{year}-{text}")
            if published_datetime == PARSE_FAILED_DATETIME:
                return None
            published_datetime = published_datetime.replace(tzinfo=news_crawler_common.KST_OFFSET).astimezone(utc_timezone)
            if published_datetime <= end_date_utc + dt.timedelta(days=1):
                break
        return published_datetime

    def _is_requested_section(self, soup) -> bool:
        """
        목록 화면이 요청한 섹션의 것인지 화면 제목("반도체 < 기사목록 - 디일렉(THE ELEC)")으로 확인합니다.
        없는 섹션 코드 등에는 사이트가 "전체 < 기사목록" 화면을 주므로, 다른 섹션의 기사가 섞이지 않게 합니다.
        가운뎃점 표기("방산‧에너지")가 달라도 맞도록 글자·숫자만 남겨 견줍니다.
        """
        page_title = soup.title.get_text(strip=True) if soup.title else ""
        page_section = re.sub(r'[\W_]+', '', page_title.split('<', 1)[0])
        if page_section and page_section == re.sub(r'[\W_]+', '', self.target_section):
            return True

        logger.error(f"디일렉 목록이 요청한 섹션이 아닙니다: 요청 {self.target_section}, 응답 {page_title or '(제목 없음)'}")
        return False

    def _extract_section_from_page(self, soup, page_url: str | None = None) -> list[dict]:
        """
        목록 화면(#section-list)에서 수집 기간(start_date ~ end_date) 안의 기사를 뽑습니다.
        제목 링크나 게시 시각이 없는 항목은 건너뜁니다.
        :param page_url: 항목을 하나도 읽지 못했을 때 로그에 남길 주소 (없으면 base_url)
        """
        articles = []
        read_count = 0

        for element in soup.select('#section-list li.altlist-webzine-item'):
            title_link = element.select_one('h2.altlist-subject a')
            info_items = element.select('div.altlist-info-item')
            if not title_link or not info_items:
                continue

            title = ' '.join(title_link.get_text(separator=' ').split())
            if len(title) < 5:
                continue

            article_id_match = re.search(r'idxno=(\d+)', title_link.get('href', ''))
            if not article_id_match:
                continue
            article_url = f"https://www.thelec.kr/news/articleView.html?idxno={article_id_match.group(1)}"

            date_text = info_items[-1].get_text().strip()
            published_datetime = self._resolve_list_datetime(date_text)
            if not published_datetime:
                logger.debug(f"Skipping article (no date found): {title}")
                continue

            is_date_only = bool(re.fullmatch(r'\d{4}-\d{2}-\d{2}', date_text))
            if is_date_only:
                # 목록에 시간 없이 YYYY-MM-DD 만 표기된 경우(연초 작년 기사) KST 하루 전체가 수집 기간과
                # 겹치는지 검사해 UTC 경계 누락을 막고, main() 에서 상세 시각으로 최종 검증한다.
                day_end_utc = published_datetime + dt.timedelta(days=1) - dt.timedelta(microseconds=1)
                in_range = day_end_utc >= self.start_date and published_datetime <= self.end_date
            else:
                in_range = self.start_date <= published_datetime <= self.end_date

            read_count += 1
            if in_range:
                author = info_items[0].get_text() if len(info_items) > 1 else ""
                if is_date_only:
                    self._date_only_urls.add(article_url)
                    published_date = date_text
                    published_at = None
                else:
                    published_date = news_crawler_common.format_utc_date(published_datetime)
                    published_at = news_crawler_common.format_utc_iso(published_datetime)
                articles.append({
                    "title": title,
                    "url": article_url,
                    "published_date": published_date,
                    "published_at": published_at,
                    "modified_at": None,
                    "author": news_crawler_common.strip_reporter_suffix(author),
                    "content": ""
                })
                logger.info(f"Found target section article: {title}")
            else:
                logger.debug(f"Skipping old article: {title} ({published_datetime})")

        self._last_page_read_count = read_count
        if read_count == 0:
            logger.warning(f"디일렉 목록에서 기사 항목을 찾지 못했습니다(화면 구조가 바뀌었을 수 있음): {page_url or self.base_url}")
        return articles

    def fetch_articles(self, pages: int = THELEC_MAX_PAGES) -> list[dict]:
        """
        뉴스 목록을 1쪽부터 최대 pages 쪽까지 읽어 수집 기간(start_date ~ end_date) 안의 기사를 돌려줍니다.
        수집 기간 안의 새 기사가 없는 쪽을 만나거나, 요청한 섹션의 화면이 아니면 거기서 멈춥니다.
        1쪽 요청이 실패하면 빈 목록을 돌려주고, 그 뒤의 쪽은 실패가 이어질 때만 멈춥니다.
        """
        self.last_list_anomaly = ""
        news_list = []
        seen_urls = set()
        self._date_only_urls = set()
        consecutive_failures = 0

        str_start_date = self.start_date.strftime('%Y-%m-%d')
        str_end_date = self.end_date.strftime('%Y-%m-%d')

        logger.info(f"Fetching articles from {self.base_url}")
        logger.info(f"Filtering for section: {self.target_section} published from {str_start_date} to {str_end_date}")

        for page in range(1, pages + 1):
            if 'page=' in self.base_url:
                url = re.sub(r'page=\d+', f'page={page}', self.base_url)
            else:
                url = self.base_url + (f"&page={page}" if "?" in self.base_url else f"?page={page}")

            logger.info(f"Fetching page {page}: {url}")
            try:
                response = self._get_with_retry(url)
                response.encoding = 'utf-8'
                soup = BeautifulSoup(response.text, 'html.parser')

                if not self._is_requested_section(soup):
                    if page == 1:
                        self.last_list_anomaly = news_crawler_common.LIST_ANOMALY_SECTION_MISMATCH
                    break
                self._last_page_read_count = None
                page_articles = self._extract_section_from_page(soup, url)
                if page == 1 and self._last_page_read_count == 0:
                    self.last_list_anomaly = news_crawler_common.LIST_ANOMALY_CONTAINER_MISSING

            except Exception as e:
                msg = traceback.format_exc()
                logger.error(msg)
                logger.error(f"Error fetching page {page}: {e}")
                consecutive_failures += 1
                if page == 1:
                    self.last_list_anomaly = news_crawler_common.LIST_ANOMALY_FETCH_FAILED
                    break
                if consecutive_failures >= MAX_CONSECUTIVE_PAGE_FAILURES:
                    break
                continue

            consecutive_failures = 0
            news_list.extend(page_articles)

            # 기간 안의 기사가 없거나, 모두 앞 쪽에서 본 기사면(쪽 번호를 무시하는 목록 등) 더 읽지 않는다.
            page_urls = {article['url'] for article in page_articles}
            if page_urls <= seen_urls:
                break
            seen_urls |= page_urls

            if page == pages:
                logger.warning(f"쪽수 상한({pages}쪽)에 닿았습니다. 수집 기간의 기사가 더 있을 수 있습니다: {url}")

        unique_articles = news_crawler_common.dedupe_by_url(news_list)
        logger.info(f"Found {len(unique_articles)} unique articles in target section")
        return unique_articles

    def _request_article(self, article_url: str) -> requests.Response:
        """
        기사 화면을 요청하고 결과를 연속 실패 차단 장치에 넣습니다.
        재시도까지 하고도 실패한 요청만 실패로 셉니다. 403·404 처럼 재시도하지 않는 오류는 곧바로 돌아와 세지 않습니다.
        """
        try:
            response = self._get_with_retry(article_url)
        except Exception as e:
            self._guard.record(not news_crawler_common.is_retryable_failure(e))
            if self._guard.blocked:
                logger.error(f"기사 요청이 {self._guard.limit}번 이어서 실패해 이 섹션의 남은 기사는 요청하지 않습니다: {self.target_section}")
            raise
        self._guard.record(True)
        return response

    @staticmethod
    def _extract_dom_timestamps(soup) -> tuple[str | None, str | None]:
        """디일렉 상세 화면 ul.breadcrumbs / li.info-update 에서 입력·업데이트 시각 문자열을 보조 추출합니다."""
        dom_pub: str | None = None
        dom_mod: str | None = None

        update_li = soup.select_one('ul.breadcrumbs li.info-update') or soup.select_one('li.info-update')
        if update_li:
            origin_div = update_li.select_one('div.info-update-origin')
            if origin_div:
                m_pub = re.search(
                    r"입력\s*:?\s*(\d{4}[./-]\d{1,2}[./-]\d{1,2}\s+\d{1,2}:\d{2}(?::\d{2})?)",
                    origin_div.get_text(" ", strip=True),
                )
                if m_pub:
                    dom_pub = m_pub.group(1)
            m_mod = re.search(
                r"(?:업데이트|수정)\s*:?\s*(\d{4}[./-]\d{1,2}[./-]\d{1,2}\s+\d{1,2}:\d{2}(?::\d{2})?)",
                update_li.get_text(" ", strip=True),
            )
            if m_mod:
                dom_mod = m_mod.group(1)

        if dom_pub is None:
            for li in soup.select('ul.breadcrumbs li'):
                m_pub = re.search(
                    r"입력\s*:?\s*(\d{4}[./-]\d{1,2}[./-]\d{1,2}\s+\d{1,2}:\d{2}(?::\d{2})?)",
                    li.get_text(" ", strip=True),
                )
                if m_pub:
                    dom_pub = m_pub.group(1)
                    break

        return dom_pub, dom_mod

    def fetch_article_detail(self, article_url: str) -> news_crawler_common.ArticleDetail:
        """
        개별 기사 상세 페이지를 1회 요청해 본문과 작성·수정 시각 메타데이터를 함께 추출합니다.
        회원 전용 기사는 content="" 를 돌려주되, HTML 에 포함된 작성·수정 시각은 그대로 추출합니다.
        본문을 받지 못하면 그 이유를 적은 문구를 content 에 담고 시각은 None 으로 돌려줍니다.
        (실패 문구를 바꾸면 news_summarizer.has_usable_content() 의 판별 값도 함께 바꿔야 한다)
        """
        if self._guard.blocked:
            return news_crawler_common.ArticleDetail(content="네트워크 오류: 연속 실패로 요청을 건너뜀")

        logger.info(f"Fetching content for article: {article_url}")

        try:
            response = self._request_article(article_url)
            response.encoding = 'utf-8'
            soup = BeautifulSoup(response.text, 'html.parser')

            dom_pub, dom_mod = self._extract_dom_timestamps(soup)
            timestamps = news_crawler_common.extract_article_timestamps(
                soup, dom_published_at=dom_pub, dom_modified_at=dom_mod
            )

            content_area = (soup.select_one('#article-view-content-div')
                            or soup.select_one('[itemprop="articleBody"]'))
            if not content_area:
                logger.warning(f"Could not find article content for {article_url}")
                content = "기사 내용을 찾을 수 없습니다."
            else:
                for unwanted in content_area(["script", "style", "iframe", "figure", "figcaption"]):
                    unwanted.extract()
                lines = news_crawler_common.extract_block_texts(content_area)

                has_login_link = content_area.select_one('a[href*="/member/login.html"]') is not None
                if has_login_link or (lines and lines[0].startswith("회원전용기사")):
                    logger.info(f"회원 전용 기사라 본문을 받지 못했습니다: {article_url}")
                    content = ""
                else:
                    logger.info(f"Successfully fetched content for {article_url}")
                    content = '\n'.join(lines)

            return news_crawler_common.ArticleDetail(
                content=content,
                published_at=timestamps.published_at,
                modified_at=timestamps.modified_at,
            )

        except requests.RequestException as e:
            msg = traceback.format_exc()
            logger.error(msg)
            logger.error(f"Network error fetching {article_url}: {e}")
            return news_crawler_common.ArticleDetail(content=f"네트워크 오류: {e}")
        except Exception as e:
            msg = traceback.format_exc()
            logger.error(msg)
            logger.error(f"Error parsing content from {article_url}: {e}")
            return news_crawler_common.ArticleDetail(content=f"파싱 오류: {e}")

    def fetch_article_content(self, article_url: str) -> str:
        """
        개별 기사의 본문을 문단마다 한 줄로 가져옵니다. (fetch_article_detail 호환 래퍼)
        """
        return self.fetch_article_detail(article_url).content


def main(
    target_section: str,
    base_ymd: str,
    data_dir: str | None = None,
) -> news_crawler_common.SectionCollectResult:
    """
    thelec 뉴스 수집 메인 배치 함수.
    예외 발생 시 프로세스를 종료(sys.exit)하지 않고 호출자로 전파해 상위 배치의 부분 실패 격리를 지원합니다.
    :param str target_section: 뉴스 수집 대상 색션 (반도체, 배터리, 방산에너지, 소재장비, 디스플레이)
    :param str base_ymd: 뉴스 수집 기준 일자 (yyyymmdd, UTC), 수집 기간은 전전일 00:00Z ~ 당일 24:00Z (달력 3일)
    :param str | None data_dir: 출력 JSON 저장 디렉토리 (None 이면 기본 {pjt_home_path}/data)
    :return: SectionCollectResult 수집 결과 객체
    """

    section_url_dict = {
        "반도체": "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N2&view_type=sm",
        "배터리": "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N9&view_type=sm",
        "방산에너지": "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N6&view_type=sm",
        "소재장비": "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N3&view_type=sm",
        "디스플레이": "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N4&view_type=sm",
    }

    target_section_en_dict = {
        "반도체": "semiconductor",
        "배터리": "battery",
        "방산에너지": "defense_energy",
        "소재장비": "materials_equipment",
        "디스플레이": "display",
    }

    target_section_en = target_section_en_dict[target_section]
    THELEC_URL = section_url_dict[target_section]

    end_date = dt.datetime.strptime(base_ymd, "%Y%m%d").replace(tzinfo=utc_timezone) + dt.timedelta(hours=24)
    start_date = end_date - dt.timedelta(days=3)

    # 타겟 섹션만 크롤링하도록 설정
    crawler = ThelecNewsCrawler(THELEC_URL, target_section=target_section)
    crawler.set_target_date_range(start_date, end_date)

    if news_crawler_common.request_delay_enabled():
        min_delay, max_delay = news_crawler_common.DEV_VM_REQUEST_DELAY_RANGE_SEC
        logger.info(f"개발 VM 요청 대기: 요청마다 {min_delay:g}~{max_delay:g}초를 쉽니다 "
                    f"({news_crawler_common.REQUEST_DELAY_ENV} 로 끌 수 있음)")

    logger.info(f"--- Fetching recent {target_section_en} articles from {THELEC_URL} ---")
    articles = crawler.fetch_articles(pages=THELEC_MAX_PAGES)

    if articles:
        logger.info(f"Found {len(articles)} recent {target_section_en} articles.")
        raw_date_only = getattr(crawler, '_date_only_urls', None)
        date_only_urls = raw_date_only if isinstance(raw_date_only, set) else set()
        collected_articles = []
        for i, article in enumerate(articles):
            logger.info(f"\n--- Article {i + 1} ---")
            logger.info(f"Title: {article['title']}")
            logger.info(f"URL: {article['url']}")
            logger.info(f"Published Date: {article['published_date']}")

            detail = crawler.fetch_article_detail(article['url'])
            logger.info(f"Content Snippet (first 100 chars): {detail.content[:100]}...")
            article['content'] = detail.content
            if detail.published_at:
                if article['url'] in date_only_urls:
                    detail_dt = dt.datetime.fromisoformat(detail.published_at)
                    if detail_dt.tzinfo is None:
                        detail_dt = detail_dt.replace(tzinfo=utc_timezone)
                    if detail_dt < start_date or detail_dt > end_date:
                        logger.info(
                            f"상세 게시 시각이 수집 기간 밖이라 제외합니다: {article['url']} ({detail.published_at})"
                        )
                        continue
                article['published_at'] = detail.published_at
                article['published_date'] = detail.published_at[:10]
            else:
                article.setdefault('published_at', None)
            article['modified_at'] = detail.modified_at
            collected_articles.append(article)
        articles = collected_articles

    # 뉴스 데이터 json 파일로 원자적 저장
    output_dir = data_dir if data_dir is not None else os.path.join(pjt_home_path, "data")
    file_name = f"thelec_{target_section_en}_articles.json"
    output_path = os.path.join(output_dir, file_name)
    news_crawler_common.write_json_atomic(output_path, articles, indent=2)
    logger.info(f"Articles saved to {file_name}")
    empty_count = news_crawler_common.log_collect_summary(logger, file_name, articles)
    _, content_failure_count = news_crawler_common.count_content_issues(articles)
    guard_blocked, list_anomaly = news_crawler_common.extract_crawler_signals(crawler)

    return news_crawler_common.SectionCollectResult(
        media="thelec",
        section=target_section,
        section_en=target_section_en,
        file_name=file_name,
        file_path=output_path,
        article_count=len(articles),
        empty_content_count=empty_count,
        content_failure_count=content_failure_count,
        guard_blocked=guard_blocked,
        list_anomaly=list_anomaly,
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="thelec 뉴스 수집 메인 배치 함수"
    )

    # target_section 인자 추가
    parser.add_argument(
        "target_section",
        type=str,
        default="반도체",
        choices=["반도체", "배터리", "방산에너지", "소재장비", "디스플레이"],
        help="뉴스 수집 대상 색션 [%(choices)s] default=[%(default)s]",
        metavar='target_section',
        nargs='?'
    )

    # base_ymd 인자 추가
    parser.add_argument(
        "base_ymd",
        type=str,
        default=dt.datetime.now(utc_timezone).strftime("%Y%m%d"), # 기본값은 UTC 현재 날짜
        help="뉴스 수집 기준 일자 (yyyymmdd), 미입력 시 UTC 현재 날짜가 기본값",
        nargs='?'
    )

    parser.add_argument(
        "--data-dir",
        type=str,
        default=None,
        help="출력 JSON 저장 디렉토리 (미입력 시 기본 data/ 폴더)",
    )

    args = parser.parse_args()

    # base_ymd 유효성 검증
    try:
        dt.datetime.strptime(args.base_ymd, "%Y%m%d")
    except ValueError:
        parser.error(f"잘못된 날짜 형식입니다: {args.base_ymd}. yyyymmdd 형식으로 입력해주세요.")

    try:
        main(target_section=args.target_section, base_ymd=args.base_ymd, data_dir=args.data_dir)
    except Exception:
        logger.error(traceback.format_exc())
        sys.exit(1)

