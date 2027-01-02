import os
import sys
import json
import runpy
import logging
import datetime as dt
from unittest.mock import MagicMock, call, patch

import pytz
import pytest
import requests
from bs4 import BeautifulSoup

from src.services import news_crawler_common, news_crawler_thelec
from src.services.news_crawler_thelec import (
    THELEC_MAX_PAGES,
    PARSE_FAILED_DATETIME,
    ThelecNewsCrawler,
)
from src.services.news_crawler_thelec import (
    main as thelec_main,
)

src_path = os.path.dirname(__file__)
pjt_home_path = os.path.join(src_path, os.pardir)
pjt_home_path = os.path.abspath(pjt_home_path)

# Constants
BASE_URL = "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N2"
TARGET_SECTION = "반도체"
KST = pytz.timezone('Asia/Seoul')

# --- Fixtures ---

@pytest.fixture
def mock_user_agent(mocker):
    """Fixture to mock UserAgent."""
    mock = mocker.patch('src.services.news_crawler_thelec.UserAgent')
    mock.return_value.random = 'test-user-agent'
    return mock

@pytest.fixture
def crawler(mock_user_agent):
    """Fixture to create a ThelecNewsCrawler instance."""
    return ThelecNewsCrawler(base_url=BASE_URL, target_section=TARGET_SECTION)

@pytest.fixture
def ranged_crawler(crawler):
    """수집 기간이 2026-12-22 00:00 ~ 12-25 00:00 (기준 일자 20261224) 인 크롤러"""
    crawler.set_target_date_range(KST.localize(dt.datetime(2026, 12, 22)), KST.localize(dt.datetime(2026, 12, 25)))
    return crawler

@pytest.fixture
def mock_get(mocker):
    """requests.get 대역"""
    return mocker.patch('src.services.news_crawler_thelec.requests.get')

@pytest.fixture(autouse=True)
def mock_sleep(mocker):
    """재시도 대기(time.sleep)로 테스트가 느려지지 않도록 목 처리한다."""
    return mocker.patch('src.services.news_crawler_thelec.time.sleep')

@pytest.fixture
def crawler_log(caplog):
    """크롤러 로그를 INFO 부터 받는 caplog"""
    caplog.set_level("INFO", logger=news_crawler_thelec.logger.name)
    return caplog

# --- Helpers ---
# 화면은 디일렉 실제 화면의 태그·id·class 구조만 옮기고 글은 지어낸 것이다.

ARTICLE_URL = "https://www.thelec.kr/news/articleView.html?idxno="
SEMI_TITLE = "반도체 < 기사목록 - 디일렉(THE ELEC)"
IN_RANGE = "12-24 09:30"
OUT_OF_RANGE = "12-21 23:59"

# 제목 링크와 날짜가 없는 빈 항목 (실제 목록의 맨 끝에 있다)
BLANK_ITEM = """
<li id="sample" class="altlist-webzine-item blind">
  <a href="" class="altlist-image thumb linked"><img src="" class="replace-thumb" alt=""></a>
  <div class="altlist-webzine-content">
    <h2 class="altlist-subject"><a href="" class="linked replace-titles"></a></h2>
    <div class="altlist-info">
      <div class="altlist-info-item replace-name"></div>
      <div class="altlist-info-item replace-date"></div>
    </div>
  </div>
</li>
"""

def list_item(idxno, date=IN_RANGE, title=None, author="홍길동 기자", href=None):
    """목록 항목 하나. author 가 None 이면 기자 칸이 없다."""
    href = href or f"{ARTICLE_URL}{idxno}"
    author_item = "" if author is None else f'<div class="altlist-info-item">{author}</div>'
    return f"""
    <li class="altlist-webzine-item">
      <a href="{href}" class="altlist-image" target="_top"><img src="thumb.jpg" alt="사진"></a>
      <div class="altlist-webzine-content">
        <h2 class="altlist-subject"><a href="{href}" target="_top">{title or f"지어낸 기사 제목 {idxno}"}</a></h2>
        <p class="altlist-summary">지어낸 요약 문장이다.</p>
        <div class="altlist-info">{author_item}<div class="altlist-info-item">{date}</div></div>
      </div>
    </li>
    """

def list_page(*items, title=SEMI_TITLE):
    """목록 화면. 옆 칸의 기사 상자(auto-article)와 맨 끝의 빈 항목은 늘 있다. title 이 None 이면 <title> 이 없다."""
    title_tag = "" if title is None else f"<title>{title}</title>"
    return f"""
    <html><head>{title_tag}</head><body>
      <header><em>UPDATE 2026-12-24 13:05</em></header>
      <section class="grid body"><div id="sections" class="altlist">
        <article id="section-list" class="altlist-body"><ul class="altlist-webzine">
          {''.join(items)}{BLANK_ITEM}
        </ul></article>
      </div></section>
      <aside class="grid side">
        <div class="auto-article auto-a1"><ul>
          <li class="item"><a href="/news/articleView.html?idxno=901">옆 칸의 인기 기사 하나</a><em>12-24 08:00</em></li>
          <li class="item"><a href="/news/articleView.html?idxno=902">옆 칸의 인기 기사 둘</a><em>12-24 08:10</em></li>
        </ul></div>
      </aside>
    </body></html>
    """

def make_response(html="", status_code=200):
    """본문과 상태 코드를 채운 진짜 Response"""
    response = requests.Response()
    response.status_code = status_code
    response._content = html.encode('utf-8')
    return response

def connection_errors(count=3):
    """ConnectionError 를 count 개 만든다. 3개면 재시도까지 모두 실패하는 요청 하나다."""
    return [requests.exceptions.ConnectionError("connection refused")] * count

def requested_urls(mock_get):
    return [c.args[0] for c in mock_get.call_args_list]

def idxnos(articles):
    return [int(article['url'].removeprefix(ARTICLE_URL)) for article in articles]

def messages(crawler_log, level):
    return [r.getMessage() for r in crawler_log.records if r.levelname == level]

# --- Test Cases for ThelecNewsCrawler Class ---

def test_init(crawler):
    """Test crawler initialization."""
    assert crawler.base_url == BASE_URL
    assert crawler.target_section == TARGET_SECTION
    assert "User-Agent" in crawler.headers
    assert isinstance(crawler.start_date, dt.datetime)

def test_parse_date(crawler):
    """Test parsing of TheLec's specific date formats."""
    assert crawler._parse_date("2025-05-29 08:52") == dt.datetime(2025, 5, 29, 8, 52)
    assert crawler._parse_date("2025-05-30") == dt.datetime(2025, 5, 30)
    assert crawler._parse_date("invalid-date") == PARSE_FAILED_DATETIME

# --- T-1, T-2: 목록 화면 ---

def test_fetch_articles_reads_section_list(mock_get, ranged_crawler):
    """섹션 목록의 기간 내 기사만 제목·주소·게시일·기자까지 읽는다. 옆 칸의 기사와 빈 항목은 넣지 않는다."""
    title = '<strong class="user-point" style="font-size: 80%;">단독</strong>&nbsp;&nbsp;가나전자, 새 공장  착공'
    mock_get.side_effect = [
        make_response(list_page(
            list_item(101, "12-24 12:50", title=title, author="문가나 기자"),
            list_item(102, "12-22 00:00", title="다라소재 시제품 공개", author="편집부"),
            list_item(103, OUT_OF_RANGE),
        )),
        make_response(list_page()),
    ]

    articles = ranged_crawler.fetch_articles()

    assert articles == [
        {"title": "단독 가나전자, 새 공장 착공", "url": "https://www.thelec.kr/news/articleView.html?idxno=101",
         "published_date": "2026-12-24", "published_at": "2026-12-24T03:50:00+00:00", "modified_at": None,
         "author": "문가나", "content": ""},
        {"title": "다라소재 시제품 공개", "url": "https://www.thelec.kr/news/articleView.html?idxno=102",
         "published_date": "2026-12-21", "published_at": "2026-12-21T15:00:00+00:00", "modified_at": None,
         "author": "편집부", "content": ""},
    ]
    # 날짜·섹션을 확인하려고 기사 화면을 따로 받지 않는다
    assert requested_urls(mock_get) == [BASE_URL + "&page=1", BASE_URL + "&page=2"]
    assert all(c.kwargs['timeout'] == 15 for c in mock_get.call_args_list)

@pytest.mark.parametrize("author, expected", [(None, ""), ("홍길동 전문기자", "홍길동")],
                         ids=["no_author_item", "senior_reporter"])
def test_list_item_author(ranged_crawler, author, expected):
    """기자 칸이 없으면 author 는 빈 문자열이고(날짜 칸을 기자로 읽지 않는다), "전문기자" 직함도 뗀다."""
    soup = BeautifulSoup(list_page(list_item(101, author=author)), 'html.parser')
    articles = ranged_crawler._extract_section_from_page(soup)
    assert [(a['author'], a['published_date']) for a in articles] == [(expected, "2026-12-24")]

@pytest.mark.parametrize("item", [
    list_item(101, title="네글자다"),
    list_item(101, href="/news/articleList.html?page=2"),
    list_item(101, date="어제"),
], ids=["short_title", "no_article_id", "unknown_date_format"])
def test_list_item_that_cannot_be_read_is_skipped(ranged_crawler, item):
    """제목이 5자 미만이거나 기사 번호·날짜를 읽지 못하는 항목은 건너뛰고 나머지는 읽는다."""
    soup = BeautifulSoup(list_page(item, list_item(102)), 'html.parser')
    assert idxnos(ranged_crawler._extract_section_from_page(soup)) == [102]

@pytest.mark.parametrize("html", [
    list_page(),
    f'<html><head><title>{SEMI_TITLE}</title></head><body><div class="list-item">'
    '<a href="/news/articleView.html?idxno=1">예전 구조의 기사 제목</a>2026-12-24 10:00</div></body></html>',
], ids=["no_item", "no_section_list"])
def test_fetch_articles_warns_when_list_has_no_item(mock_get, ranged_crawler, crawler_log, html):
    """목록에서 항목을 읽지 못하면 빈 목록과 WARNING 을 남기고 기사 화면은 요청하지 않는다."""
    mock_get.return_value = make_response(html)

    assert ranged_crawler.fetch_articles() == []

    assert messages(crawler_log, "WARNING") == [
        f"디일렉 목록에서 기사 항목을 찾지 못했습니다(화면 구조가 바뀌었을 수 있음): {BASE_URL}&page=1"]
    assert requested_urls(mock_get) == [BASE_URL + "&page=1"]

def test_list_with_only_old_items_does_not_warn(mock_get, ranged_crawler, crawler_log):
    """읽은 항목이 모두 기간 밖이면 화면 구조 문제가 아니므로 WARNING 을 남기지 않는다."""
    mock_get.return_value = make_response(list_page(list_item(101, OUT_OF_RANGE)))
    assert ranged_crawler.fetch_articles() == []
    assert messages(crawler_log, "WARNING") == []

# --- T-3: 목록의 게시 시각 ---

@pytest.mark.parametrize("end_date, text, expected", [
    (dt.datetime(2026, 12, 25), "12-24 12:50", dt.datetime(2026, 12, 24, 12, 50)),
    (dt.datetime(2026, 12, 25), " 12-24 12:50\n", dt.datetime(2026, 12, 24, 12, 50)),
    (dt.datetime(2027, 1, 2), "12-31 23:10", dt.datetime(2026, 12, 31, 23, 10)),
    (dt.datetime(2027, 1, 2), "01-01 09:00", dt.datetime(2027, 1, 1, 9, 0)),
    (dt.datetime(2027, 1, 1), "12-31 23:10", dt.datetime(2026, 12, 31, 23, 10)),
    (dt.datetime(2026, 12, 25), "12-26 00:00", dt.datetime(2026, 12, 26)),
    (dt.datetime(2026, 12, 25), "12-26 00:01", dt.datetime(2025, 12, 26, 0, 1)),
    (dt.datetime(2026, 12, 25), "어제", None),
    (dt.datetime(2026, 12, 25), "", None),
    (dt.datetime(2026, 12, 25), "13-40 10:00", None),
    (dt.datetime(2026, 12, 25), "2026-12-24 12:50", dt.datetime(2026, 12, 24, 12, 50)),
    (dt.datetime(2027, 1, 1), "2026-12-31", dt.datetime(2026, 12, 31, 0, 0)),
    (dt.datetime(2027, 1, 1), "2026-12-30", dt.datetime(2026, 12, 30, 0, 0)),
    (dt.datetime(2027, 1, 1), "2026-13-40", None),
    (dt.datetime(2028, 1, 2), "02-29 10:00", None),
], ids=["same_year", "surrounding_spaces", "last_year", "new_year", "year_end_run", "end_plus_one_day",
        "after_end_plus_one_day", "word", "empty", "invalid_date", "with_year_time",
        "date_only_dec31", "date_only_dec30", "invalid_date_only", "leap_day_not_in_last_year"])
def test_resolve_list_datetime(crawler, end_date, text, expected):
    """목록 날짜(MM-DD HH:MM, YYYY-MM-DD HH:MM, YYYY-MM-DD)를 KST 로 해석해 UTC datetime 으로 돌려준다. 읽지 못하면 None 이다."""
    crawler.end_date = KST.localize(end_date)
    resolved = crawler._resolve_list_datetime(text)
    if expected is None:
        assert resolved is None
    else:
        assert resolved == KST.localize(expected).astimezone(dt.timezone.utc)
        assert resolved.tzinfo == dt.timezone.utc


def test_resolve_list_datetime_utc_year_boundary_uses_kst_year(crawler):
    """UTC 로는 아직 12월 31일(20:00Z)이지만 KST 로는 이미 새해(01-01 05:00)일 때 01-01 기사의 연도를 새해로 푼다."""
    crawler.end_date = dt.datetime(2026, 12, 31, 20, 0, tzinfo=dt.timezone.utc)
    resolved = crawler._resolve_list_datetime("01-01 04:00")
    assert resolved == dt.datetime(2026, 12, 31, 19, 0, tzinfo=dt.timezone.utc)

# --- T-4: 쪽 넘김 ---

def test_paging_stops_at_page_without_article_in_range(mock_get, ranged_crawler, crawler_log):
    """기간 내 기사가 없는 쪽을 읽으면 멈춘다."""
    mock_get.side_effect = [make_response(list_page(list_item(101))),
                            make_response(list_page(list_item(102, OUT_OF_RANGE)))]

    assert idxnos(ranged_crawler.fetch_articles()) == [101]

    assert requested_urls(mock_get) == [BASE_URL + "&page=1", BASE_URL + "&page=2"]
    assert messages(crawler_log, "WARNING") == []

def test_paging_stops_at_default_limit_with_warning(mock_get, ranged_crawler, crawler_log):
    """기간 내 기사가 계속 나오면 상한(THELEC_MAX_PAGES)에서 멈추고 WARNING 을 남긴다."""
    assert THELEC_MAX_PAGES == 3
    mock_get.side_effect = [make_response(list_page(list_item(100 + page))) for page in range(1, 6)]

    assert idxnos(ranged_crawler.fetch_articles()) == [101, 102, 103]

    assert requested_urls(mock_get) == [f"{BASE_URL}&page={page}" for page in (1, 2, 3)]
    assert messages(crawler_log, "WARNING") == [
        f"쪽수 상한(3쪽)에 닿았습니다. 수집 기간의 기사가 더 있을 수 있습니다: {BASE_URL}&page=3"]

def test_paging_stops_when_page_repeats(mock_get, ranged_crawler):
    """쪽 번호를 무시하고 같은 화면을 주는 목록에서도 멈추고, 같은 URL 은 한 번만 남긴다."""
    html = list_page(list_item(101), list_item(102))
    mock_get.side_effect = [make_response(html) for _ in range(3)]

    assert idxnos(ranged_crawler.fetch_articles()) == [101, 102]
    assert mock_get.call_count == 2

def test_paging_keeps_first_of_same_url(mock_get, ranged_crawler):
    """쪽 사이에 글이 밀려 같은 URL 이 다시 나와도 새 기사가 있으면 계속 읽고, 먼저 나온 항목을 남긴다."""
    mock_get.side_effect = [
        make_response(list_page(list_item(101), list_item(102, title="먼저 나온 제목"))),
        make_response(list_page(list_item(102, title="나중에 나온 제목"), list_item(103))),
        make_response(list_page(list_item(104, OUT_OF_RANGE))),
    ]

    articles = ranged_crawler.fetch_articles()

    assert idxnos(articles) == [101, 102, 103]
    assert articles[1]['title'] == "먼저 나온 제목"

def test_first_page_failure_returns_empty_list(mock_get, ranged_crawler):
    """1쪽 요청이 재시도까지 실패하면 2쪽을 요청하지 않고 빈 목록을 돌려준다."""
    mock_get.side_effect = connection_errors() + [make_response(list_page(list_item(102)))]

    assert ranged_crawler.fetch_articles() == []
    assert requested_urls(mock_get) == [BASE_URL + "&page=1"] * 3

def test_failed_page_is_skipped(mock_get, ranged_crawler):
    """2쪽 요청만 실패하면 건너뛰고 3쪽을 읽는다."""
    mock_get.side_effect = [make_response(list_page(list_item(101))), *connection_errors(),
                            make_response(list_page(list_item(103)))]

    assert idxnos(ranged_crawler.fetch_articles()) == [101, 103]

def test_paging_stops_after_two_failed_pages(mock_get, ranged_crawler):
    """실패가 두 쪽 이어지면 상한이 남아 있어도 멈춘다. 중간에 성공하면 다시 센다."""
    mock_get.side_effect = [
        make_response(list_page(list_item(101))), *connection_errors(),
        make_response(list_page(list_item(103))), *connection_errors(), *connection_errors(),
        make_response(list_page(list_item(106))),
    ]

    assert idxnos(ranged_crawler.fetch_articles(pages=7)) == [101, 103]
    assert requested_urls(mock_get)[-1] == BASE_URL + "&page=5"

def test_relative_href_becomes_absolute_url(mock_get, ranged_crawler):
    """상대 주소와 덧붙은 인자가 있는 주소도 같은 형태의 절대 주소가 된다."""
    mock_get.return_value = make_response(list_page(
        list_item(101, href="/news/articleView.html?idxno=101"),
        list_item(102, href="/news/articleView.html?idxno=102&amp;page=2"),
    ))

    articles = ranged_crawler.fetch_articles(pages=1)

    assert [article['url'] for article in articles] == [
        "https://www.thelec.kr/news/articleView.html?idxno=101",
        "https://www.thelec.kr/news/articleView.html?idxno=102",
    ]

# --- T-11: 섹션 확인 ---

def test_other_section_page_is_rejected(mock_get, ranged_crawler, crawler_log):
    """요청한 섹션이 아닌 "전체" 화면의 기사는 넣지 않고 다음 쪽도 요청하지 않는다."""
    title = "전체 < 기사목록 - 디일렉(THE ELEC)"
    mock_get.return_value = make_response(list_page(list_item(101), title=title))

    assert ranged_crawler.fetch_articles() == []

    assert messages(crawler_log, "ERROR") == [f"디일렉 목록이 요청한 섹션이 아닙니다: 요청 반도체, 응답 {title}"]
    assert requested_urls(mock_get) == [BASE_URL + "&page=1"]

def test_section_check_ignores_middle_dot(mock_get, ranged_crawler):
    """사이트 표기의 가운뎃점(U+2027)은 섹션 확인에 영향을 주지 않는다."""
    ranged_crawler.target_section = "방산에너지"
    mock_get.return_value = make_response(
        list_page(list_item(101), title="방산\u2027에너지 < 기사목록 - 디일렉(THE ELEC)"))

    assert idxnos(ranged_crawler.fetch_articles(pages=1)) == [101]

@pytest.mark.parametrize("title", [None, "", "반도체장비 < 기사목록 - 디일렉(THE ELEC)"],
                         ids=["no_title", "empty_title", "partly_same_name"])
def test_page_with_missing_or_different_title_is_rejected(mock_get, ranged_crawler, crawler_log, title):
    """화면 제목이 없거나 섹션 이름이 일부만 같아도 받지 않는다."""
    mock_get.return_value = make_response(list_page(list_item(101), title=title))

    assert ranged_crawler.fetch_articles() == []

    errors = messages(crawler_log, "ERROR")
    assert len(errors) == 1 and errors[0].startswith("디일렉 목록이 요청한 섹션이 아닙니다: 요청 반도체, 응답 ")
    assert mock_get.call_count == 1

def test_section_is_checked_on_every_page(mock_get, ranged_crawler):
    """2쪽이 다른 섹션이면 1쪽 결과만 돌려주고 멈춘다."""
    mock_get.side_effect = [
        make_response(list_page(list_item(101))),
        make_response(list_page(list_item(102), title="전체 < 기사목록 - 디일렉(THE ELEC)")),
        make_response(list_page(list_item(103))),
    ]

    assert idxnos(ranged_crawler.fetch_articles()) == [101]
    assert mock_get.call_count == 2

# --- T-5 ~ T-7: 기사 본문 ---

ARTICLE_BODY = """
<article id="article-view-content-div" class="article-veiw-body view-page" itemprop="articleBody">
  <div style="text-align:center"><figure class="photo-layout image"><div class="IMGFLOATING"><img src="p.jpg" alt="사진"></div>
    <figcaption>지어낸 사진 설명</figcaption></figure></div>
  <style>.ad-template { margin: 0 }</style>
  <div id="AD1" class="ad-template"><div class="col"><div class="ad-view"><div><a href="https://ad.example"><img src="ad.png"></a></div></div></div></div>
  <p>첫 문단이다. <a href="/news/articleView.html?idxno=55">링크 글</a>도 문장의 일부다.</p>
  <p>둘째&nbsp;문단이다.</p>
  <p>셋째 문단이다.</p>
  <script>var adScript = 1;</script>
</article>
"""
ARTICLE_TEXT = "첫 문단이다. 링크 글도 문장의 일부다.\n둘째 문단이다.\n셋째 문단이다."
# 데스크톱 화면: 화면 전체를 감싼 영역(off-canvas-content)의 class 에 content 가 들어 있다
DESKTOP_ARTICLE_HTML = f"""
<html><body><div class="off-canvas-content"><nav><ul><li>메뉴 글</li></ul><a href="/member/login.html">로그인</a></nav>
  <section id="articleViewCon" class="article-view-content"><div class="article-body">{ARTICLE_BODY}</div></section>
  <footer>회사 소개 글</footer></div></body></html>
"""
# 모바일 화면: 본문 앞에 기자 소개 칸(article-writer-content)이 있다
MOBILE_ARTICLE_HTML = f"""
<html><body><div id="user-wrap" class="user-wrap mobile"><a href="/member/login.html">로그인</a>
  <div class="article-writer-content"><strong>홍길동 기자</strong><p>기자의 다른 기사</p></div>
  <section id="articleViewCon" class="article-view-content"><div class="article-body">{ARTICLE_BODY}</div></section>
  </div></body></html>
"""

@pytest.mark.parametrize("html", [DESKTOP_ARTICLE_HTML, MOBILE_ARTICLE_HTML], ids=["desktop", "mobile"])
def test_fetch_article_content(mock_get, crawler, html):
    """두 화면 모두 본문 문단만 한 줄씩 한 번 나온다. 메뉴·사진 설명·광고·스크립트·기자 소개는 없다."""
    mock_get.return_value = make_response(html)

    assert crawler.fetch_article_content(ARTICLE_URL + "101") == ARTICLE_TEXT

    assert requested_urls(mock_get) == [ARTICLE_URL + "101"]
    assert mock_get.call_args.kwargs['timeout'] == 15

def test_fetch_article_content_falls_back_to_itemprop(mock_get, crawler):
    """본문 영역의 id 가 없으면 itemprop="articleBody" 로 찾는다."""
    mock_get.return_value = make_response(DESKTOP_ARTICLE_HTML.replace('id="article-view-content-div" ', ''))
    assert crawler.fetch_article_content(ARTICLE_URL + "101") == ARTICLE_TEXT

@pytest.mark.parametrize("body", [
    '<div class="panel"><h5><strong>회원전용기사</strong></h5><p class="lead">로그인 또는 회원가입을 해주세요.</p></div>',
    '<div class="panel"><p class="lead">가입한 분만 볼 수 있다.</p><a href="/member/login.html">로그인</a></div>',
], ids=["notice_text", "login_link"])
def test_members_only_article_returns_empty_content(mock_get, crawler, crawler_log, body):
    """회원 전용 기사는 안내 글을 본문으로 저장하지 않고 "" 를 돌려준다."""
    mock_get.return_value = make_response(
        f'<html><body><article id="article-view-content-div">{body}<script>var a;</script></article></body></html>')

    assert crawler.fetch_article_content(ARTICLE_URL + "101") == ""
    assert f"회원 전용 기사라 본문을 받지 못했습니다: {ARTICLE_URL}101" in messages(crawler_log, "INFO")

def test_article_mentioning_members_only_in_text_is_kept(mock_get, crawler):
    """회원전용기사라는 말이 첫 줄의 시작이 아니면 일반 기사다."""
    mock_get.return_value = make_response('<html><body><article id="article-view-content-div">'
                                          '<p>첫 문단이다.</p><p>회원전용기사 제도가 바뀐다.</p></article></body></html>')
    assert crawler.fetch_article_content(ARTICLE_URL + "101") == "첫 문단이다.\n회원전용기사 제도가 바뀐다."

@pytest.mark.parametrize("outcome, expected", [
    ({"return_value": make_response('<html><body><main><div class="content">본문 영역이 아닌 글</div></main></body></html>')},
     "기사 내용을 찾을 수 없습니다."),
    ({"side_effect": requests.exceptions.ConnectionError("connection refused")}, "네트워크 오류: connection refused"),
    ({"side_effect": AttributeError("no attribute")}, "파싱 오류: no attribute"),
], ids=["no_body_area", "connection_error", "other_exception"])
def test_fetch_article_content_failure_texts(mock_get, crawler, outcome, expected):
    """본문을 받지 못했을 때의 문구는 그대로다."""
    mock_get.configure_mock(**outcome)
    assert crawler.fetch_article_content(ARTICLE_URL + "101") == expected

# --- T-8: 연속 실패 차단 ---

SKIPPED_TEXT = "네트워크 오류: 연속 실패로 요청을 건너뜀"

@pytest.mark.parametrize("outcomes", [connection_errors(9), [make_response(status_code=503)] * 9],
                         ids=["connection_error", "http_503"])
def test_article_requests_stop_after_three_failures(mock_get, crawler, crawler_log, outcomes):
    """재시도까지 실패한 기사가 3건 이어지면 그 뒤로는 요청하지 않고, 차단했다는 ERROR 는 한 번만 남긴다."""
    mock_get.side_effect = outcomes

    for i in range(3):
        content = crawler.fetch_article_content(ARTICLE_URL + str(i))
        assert content.startswith("네트워크 오류: ") and content != SKIPPED_TEXT
    assert mock_get.call_count == 9   # 기사마다 3번 시도

    assert [crawler.fetch_article_content(ARTICLE_URL + str(i)) for i in (3, 4)] == [SKIPPED_TEXT] * 2
    assert mock_get.call_count == 9
    assert len([m for m in messages(crawler_log, "ERROR") if "남은 기사는 요청하지 않습니다" in m]) == 1

def test_article_success_resets_failure_count(mock_get, crawler):
    """실패 2건 뒤에 성공하면 다시 3건이 이어져야 차단한다."""
    ok = make_response(DESKTOP_ARTICLE_HTML)
    mock_get.side_effect = [*connection_errors(6), ok, *connection_errors(6), ok, *connection_errors(9)]

    contents = [crawler.fetch_article_content(ARTICLE_URL + str(i)) for i in range(10)]

    failed = "네트워크 오류: connection refused"
    assert contents == [failed, failed, ARTICLE_TEXT, failed, failed, ARTICLE_TEXT, failed, failed, failed, SKIPPED_TEXT]

def test_http_404_does_not_block_article_requests(mock_get, crawler):
    """재시도하지 않는 오류(404)는 3건이 이어져도 다음 기사를 요청한다."""
    mock_get.side_effect = [*[make_response(status_code=404) for _ in range(3)], make_response(DESKTOP_ARTICLE_HTML)]

    contents = [crawler.fetch_article_content(ARTICLE_URL + str(i)) for i in range(4)]

    assert all(content.startswith("네트워크 오류: 404") for content in contents[:3])
    assert contents[3] == ARTICLE_TEXT

# --- Test Cases for main Function ---

@patch('src.services.news_crawler_thelec.ThelecNewsCrawler')
@patch('src.services.news_crawler_common.write_json_atomic')
def test_main_success(mock_write_json, MockCrawler, mock_user_agent):
    """data_dir 미지정 시 기본 data/ 경로로 원자적 저장하고 SectionCollectResult 를 반환한다."""
    mock_crawler_instance = MagicMock()
    mock_crawler_instance.fetch_articles.return_value = [
        {'title': 'Test Article', 'url': 'http://fake.url', 'published_date': '2024-01-01',
         'published_at': '2024-01-01T01:00:00+00:00', 'modified_at': None, 'content': ''}
    ]
    mock_crawler_instance.fetch_article_detail.return_value = news_crawler_common.ArticleDetail(
        content="Full article content.",
        published_at="2024-01-01T01:00:23+00:00",
        modified_at="2024-01-01T01:03:22+00:00",
    )
    MockCrawler.return_value = mock_crawler_instance

    result = thelec_main(target_section="반도체", base_ymd="20240101")

    MockCrawler.assert_called_once_with(
        "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N2&view_type=sm",
        target_section="반도체"
    )
    mock_crawler_instance.set_target_date_range.assert_called_once()
    mock_crawler_instance.fetch_articles.assert_called_once_with(pages=THELEC_MAX_PAGES)
    mock_crawler_instance.fetch_article_detail.assert_called_once_with('http://fake.url')

    expected_filepath = os.path.join(pjt_home_path, 'data', 'thelec_semiconductor_articles.json')
    expected_data = [{
        'title': 'Test Article',
        'url': 'http://fake.url',
        'published_date': '2024-01-01',
        'published_at': '2024-01-01T01:00:23+00:00',
        'modified_at': '2024-01-01T01:03:22+00:00',
        'content': 'Full article content.',
    }]
    mock_write_json.assert_called_once_with(expected_filepath, expected_data, indent=2)
    assert result == news_crawler_common.SectionCollectResult(
        media="thelec",
        section="반도체",
        section_en="semiconductor",
        file_name="thelec_semiconductor_articles.json",
        file_path=expected_filepath,
        article_count=1,
        empty_content_count=0,
    )

@patch('src.services.news_crawler_thelec.ThelecNewsCrawler')
@patch('sys.exit')
def test_main_exception(mock_exit, MockCrawler, mock_user_agent):
    """서비스 main() 은 예외 발생 시 sys.exit(1) 하지 않고 호출자로 예외를 그대로 전파한다."""
    mock_crawler_instance = MagicMock()
    mock_crawler_instance.fetch_articles.side_effect = RuntimeError("Test exception")
    MockCrawler.return_value = mock_crawler_instance

    with pytest.raises(RuntimeError, match="Test exception"):
        thelec_main(target_section="반도체", base_ymd="20240101")

    mock_exit.assert_not_called()

def test_main_content_snippet_log_is_first_100_chars(mocker, caplog, mock_user_agent, tmp_path):
    """100자를 넘는 본문은 로그에 앞 100자까지만 찍고, 저장되는 content 는 전체 본문이다."""
    content = "A" * 100 + "B" * 250
    MockCrawler = mocker.patch('src.services.news_crawler_thelec.ThelecNewsCrawler')
    MockCrawler.return_value.fetch_articles.return_value = [
        {'title': 'Test Article', 'url': 'http://fake.url', 'published_date': '2024-01-01', 'content': ''}
    ]
    MockCrawler.return_value.fetch_article_detail.return_value = news_crawler_common.ArticleDetail(content=content)
    caplog.set_level("INFO", logger=news_crawler_thelec.logger.name)

    result = thelec_main(target_section="반도체", base_ymd="20240101", data_dir=str(tmp_path))

    snippets = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Content Snippet")]
    assert snippets == ["Content Snippet (first 100 chars): " + "A" * 100 + "..."]
    saved = json.loads((tmp_path / result.file_name).read_text(encoding="utf-8"))
    assert saved[0]['content'] == content

# --- T-9: main 의 저장 항목과 수집 집계 로그 ---

@pytest.fixture
def run_main(tmp_path, mock_user_agent):
    """임시 폴더(data_dir)로 main("반도체", "20261224") 를 부른 뒤 저장된 JSON 항목을 돌려준다."""
    def run():
        result = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))
        return json.loads((tmp_path / result.file_name).read_text(encoding="utf-8"))
    return run

def test_main_saves_articles_and_logs_summary(mock_get, run_main, crawler_log):
    """목록부터 본문까지 채운 항목을 저장하고, 본문이 빈 기사 수를 집계 로그에 남긴다."""
    pages = {"1": list_page(list_item(101), list_item(102, "12-22 09:00"), list_item(103, OUT_OF_RANGE)),
             "2": list_page(list_item(104, OUT_OF_RANGE))}
    members_only = '<article id="article-view-content-div"><p>회원전용기사</p></article>'

    def fake_get(url, **kwargs):
        if "articleList" in url:
            return make_response(pages[url.rsplit("page=", 1)[1]])
        return make_response(DESKTOP_ARTICLE_HTML if url.endswith("101") else members_only)
    mock_get.side_effect = fake_get

    saved = run_main()

    assert saved == [
        {"title": "지어낸 기사 제목 101", "url": ARTICLE_URL + "101", "published_date": "2026-12-24",
         "published_at": "2026-12-24T00:30:00+00:00", "modified_at": None,
         "author": "홍길동", "content": ARTICLE_TEXT},
        {"title": "지어낸 기사 제목 102", "url": ARTICLE_URL + "102", "published_date": "2026-12-22",
         "published_at": "2026-12-22T00:00:00+00:00", "modified_at": None,
         "author": "홍길동", "content": ""},
    ]
    summaries = [(r.levelname, r.getMessage()) for r in crawler_log.records if r.getMessage().startswith("[수집 집계]")]
    assert summaries == [
        ("INFO", "[수집 집계] thelec_semiconductor_articles.json: 기간 내 기사 2건, 본문 빈 기사 1건")]

def test_main_warns_when_no_article(mock_get, run_main, crawler_log):
    """기간 내 기사가 없으면 빈 목록을 저장하고 집계 로그를 WARNING 으로 남긴다."""
    mock_get.return_value = make_response(list_page(list_item(101, OUT_OF_RANGE)))

    assert run_main() == []
    assert messages(crawler_log, "WARNING") == [
        "[수집 집계] thelec_semiconductor_articles.json: 기간 내 기사 0건, 본문 빈 기사 0건"]

# --- T-10: 섹션별 주소와 저장 파일 ---

def test_main_defense_energy_section(mocker, mock_get, mock_user_agent):
    """방산에너지 섹션은 S1N6 목록을 읽어 thelec_defense_energy_articles.json 에 쓴다."""
    mock_write_json = mocker.patch('src.services.news_crawler_common.write_json_atomic')
    title = "방산\u2027에너지 < 기사목록 - 디일렉(THE ELEC)"
    mock_get.side_effect = [
        make_response(list_page(list_item(101), title=title)),
        make_response(list_page(list_item(102, OUT_OF_RANGE), title=title)),
        make_response(DESKTOP_ARTICLE_HTML),
    ]

    result = thelec_main(target_section="방산에너지", base_ymd="20261224")

    list_url = "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N6&view_type=sm"
    assert requested_urls(mock_get) == [list_url + "&page=1", list_url + "&page=2", ARTICLE_URL + "101"]
    expected_path = os.path.join(pjt_home_path, 'data', 'thelec_defense_energy_articles.json')
    assert mock_write_json.call_args.args[0] == expected_path
    assert idxnos(mock_write_json.call_args.args[1]) == [101]
    assert result.section_en == "defense_energy"
    assert result.article_count == 1

def test_main_materials_equipment_section(mocker, mock_get, mock_user_agent):
    """소재장비 섹션은 S1N3 목록을 읽어 thelec_materials_equipment_articles.json 에 쓴다."""
    mock_write_json = mocker.patch('src.services.news_crawler_common.write_json_atomic')
    title = "소재장비 < 기사목록 - 디일렉(THE ELEC)"
    mock_get.side_effect = [
        make_response(list_page(list_item(101), title=title)),
        make_response(list_page(list_item(102, OUT_OF_RANGE), title=title)),
        make_response(DESKTOP_ARTICLE_HTML),
    ]

    result = thelec_main(target_section="소재장비", base_ymd="20261224")

    list_url = "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N3&view_type=sm"
    assert requested_urls(mock_get) == [list_url + "&page=1", list_url + "&page=2", ARTICLE_URL + "101"]
    expected_path = os.path.join(pjt_home_path, 'data', 'thelec_materials_equipment_articles.json')
    assert mock_write_json.call_args.args[0] == expected_path
    assert idxnos(mock_write_json.call_args.args[1]) == [101]
    assert result.section_en == "materials_equipment"
    assert result.file_name == "thelec_materials_equipment_articles.json"
    assert result.article_count == 1

def test_main_display_section(mocker, mock_get, mock_user_agent):
    """디스플레이 섹션은 S1N4 목록을 읽어 thelec_display_articles.json 에 쓴다."""
    mock_write_json = mocker.patch('src.services.news_crawler_common.write_json_atomic')
    title = "디스플레이 < 기사목록 - 디일렉(THE ELEC)"
    mock_get.side_effect = [
        make_response(list_page(list_item(101), title=title)),
        make_response(list_page(list_item(102, OUT_OF_RANGE), title=title)),
        make_response(DESKTOP_ARTICLE_HTML),
    ]

    result = thelec_main(target_section="디스플레이", base_ymd="20261224")

    list_url = "https://www.thelec.kr/news/articleList.html?sc_section_code=S1N4&view_type=sm"
    assert requested_urls(mock_get) == [list_url + "&page=1", list_url + "&page=2", ARTICLE_URL + "101"]
    expected_path = os.path.join(pjt_home_path, 'data', 'thelec_display_articles.json')
    assert mock_write_json.call_args.args[0] == expected_path
    assert idxnos(mock_write_json.call_args.args[1]) == [101]
    assert result.section_en == "display"
    assert result.file_name == "thelec_display_articles.json"
    assert result.article_count == 1

def test_main_raises_for_removed_automotive_section(mocker, mock_get, mock_user_agent):
    """자동차는 디일렉에 없는 섹션이라 요청도 파일 쓰기도 없이 KeyError 를 올린다."""
    mock_write_json = mocker.patch('src.services.news_crawler_common.write_json_atomic')

    with pytest.raises(KeyError):
        thelec_main(target_section="자동차", base_ymd="20261224")

    mock_get.assert_not_called()
    mock_write_json.assert_not_called()

# --- 검토 중점 보강 (I3-2 단계 2 독립 검증) ---

LIST_URL = "https://www.thelec.kr/news/articleList.html?sc_section_code={}&view_type=sm"
DEFENSE_TITLE = "방산\u2027에너지 < 기사목록 - 디일렉(THE ELEC)"
ALL_TITLE = "전체 < 기사목록 - 디일렉(THE ELEC)"


@pytest.fixture
def capture_saved(mocker, mock_user_agent):
    """main() 의 원자적 파일 쓰기를 대역으로 바꾼다. write_json_atomic 대역을 돌려준다."""
    return mocker.patch('src.services.news_crawler_common.write_json_atomic')


# --- 옆 칸·목록 영역 밖의 글 ---

OUTSIDE_BOX = ('<aside><ul class="altlist-webzine">' + list_item(901, title="목록 밖 상자의 기사 제목")
               + '</ul></aside>')

def test_items_outside_section_list_are_ignored(ranged_crawler):
    """옆 칸이 목록과 같은 항목 구조를 써도 #section-list 밖의 글은 넣지 않는다."""
    html = list_page(list_item(101)).replace('<aside class="grid side">', OUTSIDE_BOX + '<aside class="grid side">')
    soup = BeautifulSoup(html, 'html.parser')

    assert len(soup.select('li.altlist-webzine-item')) == 3   # 목록 1, 목록의 빈 항목 1, 밖 1
    assert idxnos(ranged_crawler._extract_section_from_page(soup)) == [101]

def test_items_without_section_list_are_not_read(ranged_crawler, crawler_log):
    """#section-list 가 없으면 다른 상자에 같은 구조의 항목이 있어도 읽지 않고 WARNING 을 남긴다."""
    soup = BeautifulSoup(f'<html><body>{OUTSIDE_BOX}</body></html>', 'html.parser')

    assert ranged_crawler._extract_section_from_page(soup) == []
    assert len(messages(crawler_log, "WARNING")) == 1


# --- 연말·연초 (다음 해 1월에 실행) ---

YEAR_END_ITEMS = [
    (1, "01-03 09:00"), (2, "01-02 00:01"), (3, "01-02 00:00"), (4, "01-01 09:00"), (5, "01-01 00:00"),
    (6, "12-31 23:10"), (7, "12-30 00:00"), (8, "12-29 23:59"), (9, "12-29 00:00"), (10, "12-28 23:59"),
]
# 기준 12-31 실행 때는 1월 글이 아직 없으므로 12월 글만 둔다.
DEC31_ITEMS = [(6, "12-31 23:10"), *YEAR_END_ITEMS[6:]]

@pytest.mark.parametrize("base_ymd, items, expected", [
    # 수집 기간 필터는 UTC 달력 3일([base_ymd-2d 00:00Z, base_ymd+1d 00:00Z]), 저장 published_date 는 UTC 기준 일자
    ("20261231", DEC31_ITEMS, {6: "2026-12-31", 7: "2026-12-29", 8: "2026-12-29"}),
    ("20270101", YEAR_END_ITEMS,
     {2: "2027-01-01", 3: "2027-01-01", 4: "2027-01-01", 5: "2026-12-31", 6: "2026-12-31"}),
    ("20270102", YEAR_END_ITEMS,
     {1: "2027-01-03", 2: "2027-01-01", 3: "2027-01-01", 4: "2027-01-01", 5: "2026-12-31", 6: "2026-12-31"}),
    ("20270103", YEAR_END_ITEMS,
     {1: "2027-01-03", 2: "2027-01-01", 3: "2027-01-01", 4: "2027-01-01"}),
], ids=["dec31", "jan1", "jan2", "jan3"])
def test_main_resolves_year_across_new_year(mock_get, capture_saved, base_ymd, items, expected):
    """연도 없는 날짜를 연말·연초 실행에서 맞는 해로 풀고, 달력 3일(끝 시각 포함) 안의 글만 저장한다."""
    page = make_response(list_page(*[list_item(idx, date) for idx, date in items]))
    mock_get.side_effect = lambda url, **kwargs: page if "articleList" in url else make_response(DESKTOP_ARTICLE_HTML)

    thelec_main(target_section="반도체", base_ymd=base_ymd)

    saved = capture_saved.call_args.args[1]
    assert {int(a['url'].removeprefix(ARTICLE_URL)): a['published_date'] for a in saved} == expected
    assert len(saved) == len(expected)


def test_main_new_year_mixed_date_formats_and_date_only_boundary(mock_get, capture_saved, crawler_log):
    """
    연초(2027-01-01) 목록에서 올해(MM-DD HH:MM)와 작년(YYYY-MM-DD) 표기가 섞여 나와도 모두 파싱하고,
    날짜만 있는 경계일(2026-12-30)은 상세 페이지 게시 시각(published_at)으로 UTC 수집 기간 포함 여부를 정확히 확정한다.
    """
    list_html = list_page(
        list_item(1, "01-01 15:44", title="신정 반도체 기사 하나"),
        list_item(2, "2026-12-31", title="작년 마지막 날 기사"),
        list_item(3, "2026-12-30", title="경계일 UTC 포함 기사"),
        list_item(4, "2026-12-30", title="경계일 UTC 제외 기사"),
        list_item(5, "2026-12-29", title="기간 밖 작년 기사"),
    )
    detail_times = {
        "1": "2027-01-01T15:44:00+09:00",  # UTC 2027-01-01T06:44Z (포함)
        "2": "2026-12-31T14:20:00+09:00",  # UTC 2026-12-31T05:20Z (포함)
        "3": "2026-12-30T10:30:00+09:00",  # UTC 2026-12-30T01:30Z (포함)
        "4": "2026-12-30T07:00:00+09:00",  # UTC 2026-12-29T22:00Z (제외)
    }

    def article_html(idx):
        return (
            f'<html><head><meta property="article:published_time" content="{detail_times[idx]}"></head>'
            f'<body><article id="article-view-content-div"><p>본문 {idx}</p></article></body></html>'
        )

    def fake_get(url, **kwargs):
        if "articleList" in url:
            return make_response(list_html if "page=1" in url else list_page(list_item(6, "2026-12-22")))
        idx = url.rsplit("idxno=", 1)[1]
        return make_response(article_html(idx))

    mock_get.side_effect = fake_get

    thelec_main(target_section="반도체", base_ymd="20270101")

    saved = capture_saved.call_args.args[1]
    assert {int(a['url'].removeprefix(ARTICLE_URL)): a['published_date'] for a in saved} == {
        1: "2027-01-01",
        2: "2026-12-31",
        3: "2026-12-30",
    }
    assert all("목록에서 기사 항목을 찾지 못했습니다" not in m for m in messages(crawler_log, "WARNING"))


def test_main_date_only_page_without_current_year_articles_does_not_warn(mock_get, capture_saved, crawler_log):
    """배터리/방산에너지처럼 1쪽에 작년(YYYY-MM-DD) 기사만 있어도 정상 수집되고 오탐 WARNING 이 나지 않는다."""
    page1 = list_page(
        list_item(11, "2026-12-31", title="배터리 작년 말 기사"),
        list_item(12, "2026-12-29", title="배터리 기간 밖 기사"),
        title="배터리 < 기사목록 - 디일렉(THE ELEC)",
    )
    page2 = list_page(
        list_item(13, "2026-12-22", title="배터리 이전 기사"),
        title="배터리 < 기사목록 - 디일렉(THE ELEC)",
    )
    detail_html = (
        '<html><head><meta property="article:published_time" content="2026-12-31T16:00:00+09:00"></head>'
        '<body><article id="article-view-content-div"><p>배터리 본문</p></article></body></html>'
    )

    def fake_get(url, **kwargs):
        if "articleList" in url:
            return make_response(page1 if "page=1" in url else page2)
        return make_response(detail_html)

    mock_get.side_effect = fake_get

    result = thelec_main(target_section="배터리", base_ymd="20270101")

    saved = capture_saved.call_args.args[1]
    assert result.article_count == 1
    assert saved[0]["published_date"] == "2026-12-31"
    assert saved[0]["published_at"] == "2026-12-31T07:00:00+00:00"
    assert messages(crawler_log, "WARNING") == []


def test_main_date_only_fallback_keeps_list_date_when_detail_has_no_timestamp(mock_get, capture_saved):
    """날짜만 있는 기사의 상세 페이지에 시각 메타가 없어도 목록 날짜(YYYY-MM-DD)와 published_at=None 으로 보존된다."""
    page1 = list_page(list_item(21, "2026-12-31", title="시각 메타 없는 작년 기사"))
    page2 = list_page(list_item(22, "2026-12-22", title="이전 기사"))
    mock_get.side_effect = lambda url, **kwargs: make_response(
        (page1 if "page=1" in url else page2) if "articleList" in url else DESKTOP_ARTICLE_HTML
    )

    thelec_main(target_section="반도체", base_ymd="20270101")

    saved = capture_saved.call_args.args[1]
    assert len(saved) == 1
    assert saved[0]["published_date"] == "2026-12-31"
    assert saved[0]["published_at"] is None


# --- 쪽 넘김의 끝 ---

def test_paging_stops_when_in_range_items_are_all_seen_even_with_new_old_items(mock_get, ranged_crawler, crawler_log):
    """기간 안 항목이 모두 앞 쪽에서 본 것이면, 기간 밖의 새 글이 섞여 있어도 멈춘다."""
    mock_get.side_effect = [
        make_response(list_page(list_item(101), list_item(102))),
        make_response(list_page(list_item(101), list_item(103, OUT_OF_RANGE))),
        make_response(list_page(list_item(104))),
    ]

    assert idxnos(ranged_crawler.fetch_articles()) == [101, 102]

    assert mock_get.call_count == 2
    assert messages(crawler_log, "WARNING") == []

@pytest.mark.parametrize("last_page", [
    [make_response(list_page(list_item(102)))],
    [make_response(list_page(list_item(103, OUT_OF_RANGE)))],
    connection_errors(),
], ids=["no_new_item", "out_of_range_only", "request_failed"])
def test_no_limit_warning_when_last_page_gives_nothing_new(mock_get, ranged_crawler, crawler_log, last_page):
    """상한 쪽에서 새 기간 안 항목을 얻지 못하면 상한 WARNING 을 남기지 않는다."""
    mock_get.side_effect = [make_response(list_page(list_item(101))), make_response(list_page(list_item(102))),
                            *last_page]

    assert idxnos(ranged_crawler.fetch_articles()) == [101, 102]

    assert [m for m in messages(crawler_log, "WARNING") if "상한" in m] == []

def test_limit_warning_after_skipped_page(mock_get, ranged_crawler, crawler_log):
    """2쪽을 건너뛰고 상한 쪽에서 새 항목을 얻으면 상한 WARNING 을 남긴다."""
    mock_get.side_effect = [make_response(list_page(list_item(101))), *connection_errors(),
                            make_response(list_page(list_item(103)))]

    ranged_crawler.fetch_articles()

    assert [m for m in messages(crawler_log, "WARNING") if "상한" in m] == [
        f"쪽수 상한(3쪽)에 닿았습니다. 수집 기간의 기사가 더 있을 수 있습니다: {BASE_URL}&page=3"]

@pytest.mark.parametrize("failing_page, expected, expected_calls", [
    (1, [], 1),
    (2, [101, 103], 3),
], ids=["first_page", "second_page"])
def test_page_that_cannot_be_parsed_counts_as_failed_page(
        mocker, mock_get, ranged_crawler, failing_page, expected, expected_calls):
    """요청은 됐지만 목록을 읽다가 예외가 난 쪽도 실패한 쪽이다(1쪽이면 끝, 그 밖에는 건너뜀)."""
    mock_get.side_effect = [make_response(list_page(list_item(100 + page))) for page in (1, 2, 3)]
    read_page = ranged_crawler._extract_section_from_page

    def extract(soup, url):
        if url.endswith(f"page={failing_page}"):
            raise ValueError("unexpected markup")
        return read_page(soup, url)
    mocker.patch.object(ranged_crawler, "_extract_section_from_page", side_effect=extract)

    assert idxnos(ranged_crawler.fetch_articles()) == expected
    assert mock_get.call_count == expected_calls


# --- 사이트가 응답하지 않거나 5xx 를 이어서 주는 날 ---

@pytest.mark.parametrize("failure", [
    requests.exceptions.ReadTimeout("read timed out"),
    requests.exceptions.ConnectionError("connection refused"),
    make_response(status_code=503),
], ids=["read_timeout", "connection_error", "http_503"])
def test_main_wait_time_is_bounded_when_site_keeps_failing(mock_get, capture_saved, mock_sleep, failure):
    """목록 2쪽과 기사가 모두 실패하는 날에도 대기는 (목록 2쪽 + 기사 3건) x (2초 + 4초) 를 넘지 않는다."""
    first_page = make_response(list_page(*[list_item(100 + i) for i in range(1, 9)]))

    def fake_get(url, **kwargs):
        if url.endswith("page=1") and "articleList" in url:
            return first_page
        if isinstance(failure, Exception):
            raise failure
        return failure
    mock_get.side_effect = fake_get

    thelec_main(target_section="반도체", base_ymd="20261224")

    assert [c.args[0] for c in mock_sleep.call_args_list] == [2, 4] * 5
    assert sum(c.args[0] for c in mock_sleep.call_args_list) == 30
    assert mock_get.call_count == 1 + 2 * 3 + 3 * 3   # 1쪽, 실패한 목록 2쪽, 차단 전 기사 3건
    assert all(c.kwargs['timeout'] == 15 for c in mock_get.call_args_list)
    saved = capture_saved.call_args.args[1]
    assert len(saved) == 8
    assert all(a['content'].startswith("네트워크 오류: ") for a in saved)
    assert [a['content'] == SKIPPED_TEXT for a in saved] == [False] * 3 + [True] * 5

def test_main_writes_empty_file_when_first_list_page_fails(mock_get, capture_saved, mock_sleep, crawler_log):
    """1쪽이 실패해도 빈 목록 파일은 쓴다."""
    mock_get.side_effect = requests.exceptions.ConnectionError("connection refused")

    thelec_main(target_section="방산에너지", base_ymd="20261224")

    assert capture_saved.call_args.args[1] == []
    assert sum(c.args[0] for c in mock_sleep.call_args_list) == 6
    assert mock_get.call_count == 3
    assert "[수집 집계] thelec_defense_energy_articles.json: 기간 내 기사 0건, 본문 빈 기사 0건" in messages(crawler_log, "WARNING")


# --- 다른 섹션의 기사 ---

SITE_TITLES = {
    "반도체": SEMI_TITLE,
    "배터리": "배터리 < 기사목록 - 디일렉(THE ELEC)",
    "방산에너지": DEFENSE_TITLE,
    "소재장비": "소재장비 < 기사목록 - 디일렉(THE ELEC)",
    "디스플레이": "디스플레이 < 기사목록 - 디일렉(THE ELEC)",
}

@pytest.mark.parametrize("section, code, file_name", [
    ("반도체", "S1N2", "thelec_semiconductor_articles.json"),
    ("배터리", "S1N9", "thelec_battery_articles.json"),
    ("방산에너지", "S1N6", "thelec_defense_energy_articles.json"),
    ("소재장비", "S1N3", "thelec_materials_equipment_articles.json"),
    ("디스플레이", "S1N4", "thelec_display_articles.json"),
], ids=["semiconductor", "battery", "defense_energy", "materials_equipment", "display"])
def test_main_accepts_only_its_own_section(mock_get, capture_saved, crawler_log, section, code, file_name):
    """섹션마다 정해진 주소를 읽어 정해진 파일에 쓰고, 사이트 표기의 그 섹션 화면만 받는다."""
    def fake_get(url, **kwargs):
        if "articleList" not in url:
            return make_response(DESKTOP_ARTICLE_HTML)
        return make_response(list_page(list_item(101), title=SITE_TITLES[section]))
    mock_get.side_effect = fake_get

    thelec_main(target_section=section, base_ymd="20261224")

    assert requested_urls(mock_get)[0] == LIST_URL.format(code) + "&page=1"
    assert capture_saved.call_args.args[0] == os.path.join(pjt_home_path, "data", file_name)
    assert idxnos(capture_saved.call_args.args[1]) == [101]
    assert messages(crawler_log, "ERROR") == []

@pytest.mark.parametrize("section", list(SITE_TITLES))
@pytest.mark.parametrize("page_section", ["전체", *SITE_TITLES])
def test_main_saves_nothing_from_another_section_page(mock_get, capture_saved, crawler_log, section, page_section):
    """다른 섹션이나 "전체" 화면이 오면 빈 파일을 쓰고 기사 화면은 요청하지 않는다."""
    title = SITE_TITLES.get(page_section, ALL_TITLE)
    mock_get.side_effect = lambda url, **kwargs: make_response(
        list_page(list_item(101), title=title) if "articleList" in url else DESKTOP_ARTICLE_HTML)

    thelec_main(target_section=section, base_ymd="20261224")

    saved = capture_saved.call_args.args[1]
    if page_section == section:
        assert idxnos(saved) == [101]
    else:
        assert saved == []
        assert mock_get.call_count == 1
        assert messages(crawler_log, "ERROR") == [f"디일렉 목록이 요청한 섹션이 아닙니다: 요청 {section}, 응답 {title}"]


# --- 본문: 지우는 요소와 회원 전용 판별 ---

def test_article_body_drops_iframe_and_lone_figcaption(mock_get, crawler):
    """figure 밖의 figcaption 과 iframe 의 글도 본문에 넣지 않는다."""
    mock_get.return_value = make_response(
        '<html><body><article id="article-view-content-div"><p>첫 문단이다.</p><iframe src="v">영상 대체 글</iframe>'
        '<div><figcaption>떨어진 사진 설명</figcaption></div><p>둘째 문단이다.</p></article></body></html>')

    assert crawler.fetch_article_content(ARTICLE_URL + "101") == "첫 문단이다.\n둘째 문단이다."

@pytest.mark.parametrize("body", [
    '<figure><img src="p.jpg"><figcaption>지어낸 사진 설명</figcaption></figure><h5>회원전용기사</h5><p>로그인해 주세요.</p>',
    '<div><p>회원전용기사 로그인 또는 회원가입을 해주세요.</p></div>',
    '<p>안내 글</p><div><a href="https://www.thelec.kr/member/login.html?return_url=x">로그인</a></div>',
], ids=["notice_after_photo", "notice_in_one_line", "absolute_login_link"])
def test_members_only_variants(mock_get, crawler, body):
    """사진 뒤의 안내 문구, 한 줄 안내, 절대 주소 로그인 링크도 회원 전용으로 본다."""
    mock_get.return_value = make_response(f'<html><body><article id="article-view-content-div">{body}</article></body></html>')
    assert crawler.fetch_article_content(ARTICLE_URL + "101") == ""


# --- 명령줄 인자: scripts/start_batch.sh 와 argparse choices ---

def _run_as_script(monkeypatch, capsys, section):
    """
    모듈을 명령줄처럼 실행한다. 날짜를 일부러 틀리게 주므로 argparse 단계에서 끝나고 main() 은 부르지 않는다.
    섹션이 choices 에 있으면 날짜 오류가, 없으면 invalid choice 오류가 난다.
    """
    path = news_crawler_thelec.__file__
    module_logger = logging.getLogger(path)
    monkeypatch.setattr(module_logger, "handlers", list(module_logger.handlers))   # 실행이 더한 핸들러를 되돌린다
    monkeypatch.setattr(sys, "argv", [path, section, "not-a-date"])
    with pytest.raises(SystemExit) as exc_info:
        runpy.run_path(path, run_name="__main__")
    assert exc_info.value.code == 2
    return capsys.readouterr().err

def test_thelec_cli_accepts_five_sections(monkeypatch, capsys):
    """디일렉 CLI 의 argparse 는 다섯 섹션(반도체·배터리·방산에너지·소재장비·디스플레이)을 모두 받는다."""
    sections = ["반도체", "배터리", "방산에너지", "소재장비", "디스플레이"]
    for section in sections:
        error = _run_as_script(monkeypatch, capsys, section)
        assert "잘못된 날짜 형식" in error and "invalid choice" not in error

def test_script_rejects_removed_automotive_section(monkeypatch, capsys):
    """자동차는 명령줄에서도 받지 않는다."""
    assert "invalid choice" in _run_as_script(monkeypatch, capsys, "자동차")

# --- 개발 VM 요청 대기 ---

DELAY_LOG = "개발 VM 요청 대기: 요청마다 3~5초를 쉽니다 (NEWS_CRAWLER_REQUEST_DELAY 로 끌 수 있음)"

@pytest.fixture
def dev_vm(tmp_path, monkeypatch):
    """제품 이름이 GCE 이고 Cloud Run 표지와 대기 설정이 없는 장비(자동 판정으로 대기가 켜지는 개발 VM)"""
    path = tmp_path / "product_name"
    path.write_text("Google Compute Engine\n", encoding="utf-8")
    monkeypatch.setattr(news_crawler_common, "GCE_PRODUCT_NAME_FILE", str(path))
    for name in ("K_SERVICE", "CLOUD_RUN_JOB", "NEWS_CRAWLER_REQUEST_DELAY"):
        monkeypatch.delenv(name, raising=False)

@pytest.fixture
def delays(mocker):
    """무작위 대기 시간 대역. 뽑을 때마다 3.01, 3.02, ... 로 달라진다."""
    values = [round(3 + i / 100, 2) for i in range(1, 21)]
    mocker.patch('src.services.news_crawler_common.random.uniform', side_effect=values)
    return values

def test_each_request_waits_just_before_it_on_dev_vm(mock_get, mock_sleep, ranged_crawler, dev_vm, delays):
    """목록 쪽 요청과 기사 요청마다 요청 직전에 새로 뽑은 시간만큼 한 번 쉰다."""
    pages = {
        BASE_URL + "&page=1": list_page(list_item(101)),
        BASE_URL + "&page=2": list_page(list_item(102, OUT_OF_RANGE)),
        ARTICLE_URL + "101": DESKTOP_ARTICLE_HTML,
    }
    events = []
    mock_sleep.side_effect = lambda seconds: events.append(("sleep", seconds))

    def fake_get(url, **kwargs):
        events.append(("get", url))
        return make_response(pages[url])

    mock_get.side_effect = fake_get

    ranged_crawler.fetch_articles()
    ranged_crawler.fetch_article_content(ARTICLE_URL + "101")
    ranged_crawler.fetch_article_content(ARTICLE_URL + "101")

    urls = [BASE_URL + "&page=1", BASE_URL + "&page=2", ARTICLE_URL + "101", ARTICLE_URL + "101"]
    assert events == [event for delay, url in zip(delays, urls) for event in (("sleep", delay), ("get", url))]

@pytest.mark.parametrize("fetch", [
    lambda crawler: crawler.fetch_articles(pages=1),
    lambda crawler: crawler.fetch_article_content(ARTICLE_URL + "101"),
], ids=["list", "article"])
def test_retry_adds_no_request_delay_on_dev_vm(mock_get, mock_sleep, ranged_crawler, dev_vm, delays, fetch):
    """재시도에는 요청 대기를 더하지 않는다. 첫 요청 전에 한 번 쉰 뒤에는 재시도의 2초·4초만 쉰다."""
    mock_get.side_effect = connection_errors(2) + [make_response(list_page(list_item(101)))]

    fetch(ranged_crawler)

    assert mock_get.call_count == 3
    assert mock_sleep.call_args_list == [call(delays[0]), call(2), call(4)]

def test_blocked_article_does_not_wait_on_dev_vm(mock_get, mock_sleep, crawler, dev_vm, delays):
    """연속 실패로 차단된 뒤의 기사는 요청도 대기도 없이 실패 문구를 돌려준다."""
    mock_get.side_effect = connection_errors(9)
    for i in range(3):
        crawler.fetch_article_content(ARTICLE_URL + str(i))
    assert mock_sleep.call_count == 9   # 기사마다 요청 대기 1번 + 재시도 대기 2번
    mock_sleep.reset_mock()

    assert crawler.fetch_article_content(ARTICLE_URL + "3") == SKIPPED_TEXT

    mock_sleep.assert_not_called()
    assert mock_get.call_count == 9

def test_main_logs_request_delay_once_on_dev_vm(mock_get, mock_sleep, run_main, crawler_log, dev_vm, delays):
    """main 한 번(섹션 하나)에 대기 안내는 INFO 로 한 번 남고, 대기 횟수는 요청 수와 같다."""
    list_url = LIST_URL.format("S1N2")
    pages = {
        list_url + "&page=1": list_page(list_item(101), list_item(102)),
        list_url + "&page=2": list_page(list_item(103, OUT_OF_RANGE)),
        ARTICLE_URL + "101": DESKTOP_ARTICLE_HTML,
        ARTICLE_URL + "102": DESKTOP_ARTICLE_HTML,
    }
    mock_get.side_effect = lambda url, **kwargs: make_response(pages[url])

    assert idxnos(run_main()) == [101, 102]

    assert mock_get.call_count == 4
    assert mock_sleep.call_args_list == [call(delay) for delay in delays[:4]]
    assert [(r.levelname, r.getMessage()) for r in crawler_log.records if "요청 대기" in r.getMessage()] == [
        ("INFO", DELAY_LOG)]

@pytest.mark.parametrize("env", [
    {"NEWS_CRAWLER_REQUEST_DELAY": "off"},
    {"K_SERVICE": "tech-news"},
    {"CLOUD_RUN_JOB": "tech-news-job"},
], ids=["off", "cloud_run_service", "cloud_run_job"])
def test_main_without_delay_keeps_sleeps_and_logs(mock_get, mock_sleep, run_main, crawler_log, dev_vm, monkeypatch, env):
    """대기가 꺼진 장비(운영)에서는 쉬는 시간이 재시도 2초뿐이고, 로그가 대기를 넣기 전과 한 줄도 다르지 않다."""
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    list_url = LIST_URL.format("S1N2")
    article_url = ARTICLE_URL + "101"
    mock_get.side_effect = [
        make_response(list_page(list_item(101))),
        make_response(list_page(list_item(102, OUT_OF_RANGE))),
        make_response(status_code=503),
        make_response(DESKTOP_ARTICLE_HTML),
    ]

    assert idxnos(run_main()) == [101]

    assert requested_urls(mock_get) == [list_url + "&page=1", list_url + "&page=2", article_url, article_url]
    assert mock_sleep.call_args_list == [call(2)]
    assert [(r.levelname, r.getMessage()) for r in crawler_log.records] == [
        ("INFO", f"ThelecNewsCrawler initialized for base URL: {list_url}"),
        ("INFO", "Target section: 반도체"),
        ("INFO", "start_date=> 2026-12-22 00:00:00+00:00"),
        ("INFO", "end_date=> 2026-12-25 00:00:00+00:00"),
        ("INFO", f"--- Fetching recent semiconductor articles from {list_url} ---"),
        ("INFO", f"Fetching articles from {list_url}"),
        ("INFO", "Filtering for section: 반도체 published from 2026-12-22 to 2026-12-25"),
        ("INFO", f"Fetching page 1: {list_url}&page=1"),
        ("INFO", "Found target section article: 지어낸 기사 제목 101"),
        ("INFO", f"Fetching page 2: {list_url}&page=2"),
        ("INFO", "Found 1 unique articles in target section"),
        ("INFO", "Found 1 recent semiconductor articles."),
        ("INFO", "\n--- Article 1 ---"),
        ("INFO", "Title: 지어낸 기사 제목 101"),
        ("INFO", f"URL: {article_url}"),
        ("INFO", "Published Date: 2026-12-24"),
        ("INFO", f"Fetching content for article: {article_url}"),
        ("WARNING", f"Request attempt 1/3 failed for {article_url}: HTTP 503. Retrying in 2s..."),
        ("INFO", f"Successfully fetched content for {article_url}"),
        ("INFO", f"Content Snippet (first 100 chars): {ARTICLE_TEXT[:100]}..."),
        ("INFO", "Articles saved to thelec_semiconductor_articles.json"),
        ("INFO", "[수집 집계] thelec_semiconductor_articles.json: 기간 내 기사 1건, 본문 빈 기사 0건"),
    ]


# --- F4-1: 디일렉 작성·수정 시각 추출(회원 전용 포함) 및 폴백 ---

def test_fetch_article_detail_member_only_still_extracts_timestamps(mock_get, crawler):
    """회원 전용 기사(content=='')라도 상세 HTML 의 JSON-LD 작성·수정 시각을 정상 추출한다."""
    html = """
    <html><head>
      <script type="application/ld+json">
        {"@type": "NewsArticle", "datePublished": "2026-12-15T17:00:23+09:00", "dateModified": "2026-12-15T17:03:22+09:00"}
      </script>
    </head><body>
      <ul class="breadcrumbs">
        <li class="info-update">업데이트 2026.12.15 17:03<div class="info-update-origin">입력 2026.12.15 17:00</div></li>
      </ul>
      <article id="article-view-content-div"><p>회원전용기사입니다.</p><a href="/member/login.html">로그인</a></article>
    </body></html>
    """
    mock_get.return_value = make_response(html)

    detail = crawler.fetch_article_detail(ARTICLE_URL + "65744")

    assert detail == news_crawler_common.ArticleDetail(
        content="",
        published_at="2026-12-15T08:00:23+00:00",
        modified_at="2026-12-15T08:03:22+00:00",
    )
    assert mock_get.call_count == 1


def test_fetch_article_detail_dom_fallback_updated_and_plain(mock_get, crawler):
    """JSON-LD 가 없을 때 li.info-update 와 일반 입력 li 에서 DOM 작성·수정 시각을 UTC 로 추출한다."""
    html_updated = """
    <html><body>
      <ul class="breadcrumbs">
        <li class="info-name">문슬예 기자</li>
        <li class="info-update">업데이트 2026.12.24 12:53<div class="info-update-origin">입력 2026.12.24 12:50</div></li>
      </ul>
      <article id="article-view-content-div"><p>업데이트 본문</p></article>
    </body></html>
    """
    html_plain = """
    <html><body>
      <ul class="breadcrumbs">
        <li>입력 2026.12.22 15:45</li>
      </ul>
      <article id="article-view-content-div"><p>일반 본문</p></article>
    </body></html>
    """
    mock_get.side_effect = [make_response(html_updated), make_response(html_plain)]

    assert crawler.fetch_article_detail(ARTICLE_URL + "1") == news_crawler_common.ArticleDetail(
        content="업데이트 본문",
        published_at="2026-12-24T03:50:00+00:00",
        modified_at="2026-12-24T03:53:00+00:00",
    )
    assert crawler.fetch_article_detail(ARTICLE_URL + "2") == news_crawler_common.ArticleDetail(
        content="일반 본문",
        published_at="2026-12-22T06:45:00+00:00",
        modified_at=None,
    )


def test_main_preserves_list_published_at_on_detail_request_failure(mock_get, run_main):
    """상세 요청이 네트워크 오류로 실패해도 목록에서 얻은 UTC published_at 은 유지되고 modified_at 은 None 이다."""
    def fake_get(url, **kwargs):
        if "articleList" in url:
            if url.endswith("page=1"):
                return make_response(list_page(list_item(101, "12-24 12:50")))
            return make_response(list_page(list_item(102, OUT_OF_RANGE)))
        raise requests.exceptions.ConnectionError("connection refused")

    mock_get.side_effect = fake_get

    saved = run_main()

    assert saved[0]["published_date"] == "2026-12-24"
    assert saved[0]["published_at"] == "2026-12-24T03:50:00+00:00"
    assert saved[0]["modified_at"] is None
    assert saved[0]["content"].startswith("네트워크 오류:")


# --- F1-2: 디일렉 목록 이상 · 빈 본문 vs 실패 문구 · 연속 실패 차단 계측 ---

def test_main_reports_section_mismatch_and_ignores_second_page_mismatch(mock_get, mock_user_agent, ranged_crawler, tmp_path):
    """1쪽 섹션 제목이 불일치하면 section_mismatch 를 기록하고, 2쪽 불일치에서는 설정하지 않는다."""
    mock_get.return_value = make_response(list_page(list_item(101), title=ALL_TITLE))

    result = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert result.article_count == 0
    assert result.list_anomaly == news_crawler_common.LIST_ANOMALY_SECTION_MISMATCH
    assert result.guard_blocked is False

    # 1쪽 정상, 2쪽 섹션 불일치 -> list_anomaly 미설정
    mock_get.side_effect = [
        make_response(list_page(list_item(101))),
        make_response(list_page(list_item(102), title=ALL_TITLE)),
    ]
    assert idxnos(ranged_crawler.fetch_articles()) == [101]
    assert ranged_crawler.last_list_anomaly == ""


def test_main_reports_list_container_missing_only_on_first_page(mock_get, mock_user_agent, tmp_path):
    """1쪽에서 기사 항목을 0건 읽으면 list_container_missing 이고, 2쪽이 비어 있을 때는 설정하지 않는다."""
    mock_get.return_value = make_response(
        f'<html><head><title>{SEMI_TITLE}</title></head><body><div class="renamed-list"></div></body></html>'
    )
    missing_res = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert missing_res.article_count == 0
    assert missing_res.list_anomaly == news_crawler_common.LIST_ANOMALY_CONTAINER_MISSING

    # 1쪽 정상(1건), 2쪽 항목 0건 -> list_anomaly 는 ""
    mock_get.side_effect = [
        make_response(list_page(list_item(101))),
        make_response(list_page()),
        make_response(DESKTOP_ARTICLE_HTML),
    ]
    ok_res = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert ok_res.article_count == 1
    assert ok_res.list_anomaly == ""


def test_main_reports_list_fetch_failed_on_first_page_exception(mock_get, mock_user_agent, tmp_path):
    """1쪽 목록 요청이 예외로 실패하면 list_fetch_failed 를 기록한다."""
    mock_get.side_effect = requests.exceptions.ConnectionError("connection refused")

    result = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert result.article_count == 0
    assert result.list_anomaly == news_crawler_common.LIST_ANOMALY_FETCH_FAILED
    assert result.guard_blocked is False


def test_main_out_of_range_zero_articles_has_no_list_anomaly(mock_get, mock_user_agent, tmp_path):
    """1쪽에서 기사를 읽었지만 모두 수집 기간 밖이라 0건이면 list_anomaly 는 빈 문자열이다."""
    mock_get.return_value = make_response(list_page(list_item(101, OUT_OF_RANGE)))

    result = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert result.article_count == 0
    assert result.list_anomaly == ""


def test_main_separates_members_only_empty_and_selector_missing_failure(mock_get, mock_user_agent, crawler_log, tmp_path):
    """회원 전용 기사(empty_content_count)와 본문 셀렉터 미발견(content_failure_count)을 분리 집계한다."""
    page1 = list_page(list_item(101), list_item(102), list_item(103))
    page2 = list_page(list_item(104, OUT_OF_RANGE))
    members_only_html = '<article id="article-view-content-div"><p>회원전용기사</p></article>'
    missing_body_html = '<html><body><div class="renamed-body"><p>본문</p></div></body></html>'

    def fake_get(url, **kwargs):
        if "articleList" in url:
            return make_response(page1 if "page=1" in url else page2)
        if url.endswith("101"):
            return make_response(DESKTOP_ARTICLE_HTML)
        if url.endswith("102"):
            return make_response(members_only_html)
        return make_response(missing_body_html)

    mock_get.side_effect = fake_get

    result = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert result.article_count == 3
    assert result.empty_content_count == 1
    assert result.content_failure_count == 1
    assert result.unusable_content_count == 2
    assert result.guard_blocked is False
    assert result.list_anomaly == ""
    assert "[수집 집계] thelec_semiconductor_articles.json: 기간 내 기사 3건, 본문 빈 기사 1건" in messages(
        crawler_log, "INFO"
    )


def test_main_reports_guard_blocked_after_consecutive_detail_failures(mock_get, mock_user_agent, tmp_path):
    """상세 요청 3연속 실패로 FailureGuard 가 차단되면 guard_blocked=True 와 content_failure_count 를 반환한다."""
    page1 = list_page(list_item(101), list_item(102), list_item(103), list_item(104))
    page2 = list_page(list_item(105, OUT_OF_RANGE))

    def fake_get(url, **kwargs):
        if "articleList" in url:
            return make_response(page1 if "page=1" in url else page2)
        raise requests.exceptions.ConnectionError("connection refused")

    mock_get.side_effect = fake_get

    result = thelec_main(target_section="반도체", base_ymd="20261224", data_dir=str(tmp_path))

    assert result.article_count == 4
    assert result.empty_content_count == 0
    assert result.content_failure_count == 4
    assert result.unusable_content_count == 4
    assert result.guard_blocked is True
    assert result.list_anomaly == ""
