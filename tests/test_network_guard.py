"""
tests/conftest.py 의 외부 접속 안전장치(네트워크·운영 GCS·프로젝트 data/ 쓰기 차단)를 확인합니다.

이 시험 자체도 안전장치가 고장 나 있을 때 실제 외부에 닿지 않게 이중으로 막습니다.
  - 시도하기 전에 차단 함수가 원래 자리에 걸려 있는지 확인하고, 걸려 있지 않으면 시도하지 않고 실패합니다 (guard 픽스처).
  - 차단 함수가 허용할 때 부르는 원래 함수 표(external_guard.originals)를 "기록 후 예외" 가짜로 바꾼 뒤 시도합니다
    (OriginalSpies). 허용 판정은 안전장치와 따로 둔 좁은 목록(127.0.0.1·::1·localhost, data/ 밖)만 씁니다.
  - 대상 주소는 문서용 예약 주소(192.0.2.1, 2001:db8::1)와 .invalid 이름만 씁니다.
"""
import io
import os
import sys
import json
import shutil
import socket
import pathlib
import tempfile
import threading
import subprocess
import http.server
import urllib.request
from unittest.mock import patch

import pytest
import requests

from src.services import gcs_upload_json, gcs_download_json

src_path = os.path.dirname(__file__)
pjt_home_path = os.path.abspath(os.path.join(src_path, os.pardir))

# 이 모듈을 import 하는 시점(수집 단계)에 이미 차단이 걸려 있었는지
GUARD_ACTIVE_AT_IMPORT = all(getattr(fn, "_external_guard", None) for fn in (
    socket.getaddrinfo, socket.create_connection, socket.socket.connect, open))

CONFTEST_PATH = os.path.join(src_path, "conftest.py")
TEST_NET_V4 = "192.0.2.1"            # RFC 5737 문서용 주소 (실제 호스트 없음)
TEST_NET_V6 = "2001:db8::1"          # RFC 3849 문서용 주소
INVALID_NAME = "example.invalid"     # RFC 2606 (해석되지 않는 이름)
SAFE_LOCAL_HOSTS = ("127.0.0.1", "::1", "localhost")   # 이중 차단의 허용 목록 (안전장치 판정과 따로 둔다)


class SpyReached(AssertionError):
    """이중 차단: 안전장치를 지나 원래 함수에 닿음 (원래 함수는 부르지 않고 멈춘다)"""


# ============================================================
# 픽스처와 도우미
# ============================================================

@pytest.fixture
def guard(external_guard):
    """차단이 모두 걸려 있을 때만 시험한다 (걸려 있지 않으면 아무것도 시도하지 않고 실패)"""
    missing = [name for name, ok in external_guard.installed_status().items() if not ok]
    if missing:
        pytest.fail(f"안전장치가 걸려 있지 않아 시험하지 않습니다: {missing}")
    return external_guard


def _data_roots(guard) -> tuple:
    roots = {os.path.realpath(os.path.join(pjt_home_path, "data"))}
    roots.update(os.path.realpath(path) for path in guard.data_dirs)
    return tuple(sorted(roots))


def _touches(roots, path) -> bool:
    if path is None or isinstance(path, int):
        return False
    try:
        real = os.path.realpath(os.fspath(path))
    except TypeError:
        return False
    return any(real == root or real.startswith(root + os.sep) for root in roots)


def _safe_host(host) -> bool:
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    return host in SAFE_LOCAL_HOSTS


def _safe_sock_address(sock, address) -> bool:
    if sock.family not in (socket.AF_INET, socket.AF_INET6):
        return True
    return isinstance(address, tuple) and bool(address) and _safe_host(address[0])


class OriginalSpies:
    """차단 함수가 허용할 때 부르는 원래 함수를 가짜로 바꾼다. allow 가 참이면 원래 함수, 아니면 기록 후 SpyReached"""

    def __init__(self, guard, monkeypatch):
        self.guard = guard
        self.monkeypatch = monkeypatch
        self.reached = []

    def install(self, name, allow=None):
        real = self.guard.originals[name]

        def spy(*args, **kwargs):
            if allow is not None and allow(*args, **kwargs):
                return real(*args, **kwargs)
            self.reached.append(name)
            raise SpyReached(f"안전장치를 지나 원래 함수에 닿았습니다: {name}")

        self.monkeypatch.setitem(self.guard.originals, name, spy)

    def network(self):
        self.install("socket.socket.connect", lambda sock, address: _safe_sock_address(sock, address))
        self.install("socket.socket.connect_ex", lambda sock, address: _safe_sock_address(sock, address))
        self.install("socket.socket.sendto", lambda sock, data, *args: bool(args) and _safe_sock_address(sock, args[-1]))
        self.install("socket.create_connection", lambda address, *a, **k: _safe_host(address[0]))
        self.install("socket.getaddrinfo", lambda host, *a, **k: _safe_host(host))
        self.install("socket.gethostbyname", lambda host: _safe_host(host))
        self.install("socket.gethostbyname_ex", lambda host: _safe_host(host))
        return self

    def gcs(self):
        self.install("google.cloud.storage.Client.__init__")
        return self

    def data(self):
        roots = _data_roots(self.guard)
        write_flags = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
        for name in ("builtins.open", "io.open"):
            self.install(name, lambda file, mode="r", *a, **k: not _touches(roots, file)
                         or not any(ch in mode for ch in "wax+"))
        self.install("os.open", lambda path, flags, *a, **k: not _touches(roots, path) or not flags & write_flags)
        for name in ("os.remove", "os.unlink", "os.rmdir", "os.truncate", "os.utime", "shutil.rmtree"):
            self.install(name, lambda path, *a, **k: not _touches(roots, path))
        for name in ("os.replace", "os.rename", "os.link", "os.symlink"):
            self.install(name, lambda src, dst, *a, **k: not _touches(roots, src) and not _touches(roots, dst))
        self.install("os.mkdir", lambda path, *a, **k: not _touches(roots, path) or os.path.lexists(path))
        return self


@pytest.fixture
def spies(guard, monkeypatch):
    return OriginalSpies(guard, monkeypatch)


def snapshot(dirs) -> dict:
    """폴더 안 모든 항목의 (크기, 수정 시각 ns). 폴더 자체의 수정 시각도 넣는다"""
    result = {}
    for directory in sorted({os.path.realpath(path) for path in dirs}):
        if not os.path.isdir(directory):
            continue
        stat = os.lstat(directory)
        result[directory] = (None, stat.st_mtime_ns)
        for root, subdirs, files in os.walk(directory):
            for name in subdirs + files:
                path = os.path.join(root, name)
                stat = os.lstat(path)
                result[path] = (stat.st_size, stat.st_mtime_ns)
    return result


def _assert_blocked(guard, kind, expected_count=None, contains=None):
    blocked = guard.take_blocked()
    assert blocked, "막은 기록이 없습니다"
    assert all(record["kind"] == kind for record in blocked), blocked
    if expected_count is not None:
        assert len(blocked) == expected_count, blocked
    if contains is not None:
        assert all(contains in record["target"] for record in blocked), blocked
    return blocked


# ============================================================
# 수집 단계와 설치 상태
# ============================================================

def test_guard_is_installed_before_test_modules_are_imported(external_guard):
    """conftest.py 가 import 될 때 차단을 걸므로, 테스트 모듈을 import 하는 수집 단계에도 이미 걸려 있다."""
    assert GUARD_ACTIVE_AT_IMPORT
    status = external_guard.installed_status()
    assert status and all(status.values()), status
    for name in ("socket.socket.connect", "socket.getaddrinfo", "socket.create_connection",
                 "google.cloud.storage.Client.__init__", "builtins.open", "os.replace"):
        assert name in status


# ============================================================
# 네트워크
# ============================================================

def _tcp(family=socket.AF_INET, kind=socket.SOCK_STREAM):
    return socket.socket(family, kind)


def _with_socket(action, family=socket.AF_INET, kind=socket.SOCK_STREAM):
    def run():
        sock = _tcp(family, kind)
        try:
            return action(sock)
        finally:
            sock.close()
    return run


def _session_get(url):
    session = requests.Session()
    session.trust_env = False
    try:
        return session.get(url, timeout=1)
    finally:
        session.close()


NETWORK_CASES = {
    "socket.connect": (_with_socket(lambda s: s.connect((TEST_NET_V4, 80))), f"{TEST_NET_V4}:80"),
    "socket.connect_ex": (_with_socket(lambda s: s.connect_ex((TEST_NET_V4, 80))), f"{TEST_NET_V4}:80"),
    "socket.connect 이름": (_with_socket(lambda s: s.connect((INVALID_NAME, 443))), f"{INVALID_NAME}:443"),
    "socket.connect IPv6": (_with_socket(lambda s: s.connect((TEST_NET_V6, 80, 0, 0)), family=socket.AF_INET6),
                            f"{TEST_NET_V6}:80"),
    "socket.sendto UDP": (_with_socket(lambda s: s.sendto(b"x", (TEST_NET_V4, 53)), kind=socket.SOCK_DGRAM),
                          f"{TEST_NET_V4}:53"),
    "create_connection": (lambda: socket.create_connection((TEST_NET_V4, 80), timeout=1), f"{TEST_NET_V4}:80"),
    "create_connection 이름": (lambda: socket.create_connection((INVALID_NAME, 443), timeout=1), f"{INVALID_NAME}:443"),
    "getaddrinfo 이름": (lambda: socket.getaddrinfo(INVALID_NAME, 443), f"{INVALID_NAME}:443"),
    "getaddrinfo 주소": (lambda: socket.getaddrinfo(TEST_NET_V4, 80), f"{TEST_NET_V4}:80"),
    "gethostbyname": (lambda: socket.gethostbyname(INVALID_NAME), INVALID_NAME),
    "gethostbyname_ex": (lambda: socket.gethostbyname_ex(INVALID_NAME), INVALID_NAME),
    "requests.get 주소": (lambda: requests.get(f"http://{TEST_NET_V4}/", timeout=1), f"{TEST_NET_V4}:80"),
    "requests.get 이름": (lambda: requests.get(f"https://{INVALID_NAME}/", timeout=1), f"{INVALID_NAME}:443"),
    "requests.Session trust_env=False": (lambda: _session_get(f"https://{INVALID_NAME}/x"), f"{INVALID_NAME}:443"),
    "urllib.request.urlopen": (lambda: urllib.request.urlopen(f"http://{TEST_NET_V4}/", timeout=1), f"{TEST_NET_V4}:80"),
}


@pytest.mark.parametrize("case", list(NETWORK_CASES))
def test_non_loopback_network_access_is_blocked_before_any_packet(guard, spies, case):
    """루프백이 아닌 주소·이름으로의 접속은 원래 소켓 함수를 부르기 전에 ExternalAccessBlocked 로 막힌다."""
    action, target = NETWORK_CASES[case]
    if "IPv6" in case and not socket.has_ipv6:
        pytest.skip("IPv6 소켓을 만들 수 없는 환경")
    spies.network()

    with pytest.raises(guard.ExternalAccessBlocked, match="테스트에서 실제 네트워크 접속을 막았습니다") as exc:
        action()

    assert target in str(exc.value)
    assert spies.reached == []
    _assert_blocked(guard, guard.KIND_NETWORK, expected_count=1, contains=target)


def test_swallowed_block_is_still_recorded(guard, spies):
    """코드가 예외를 삼켜도 막은 기록이 남는다 (conftest 가 그 테스트를 끝날 때 실패로 표시하는 근거)."""
    spies.network()
    try:
        socket.getaddrinfo(INVALID_NAME, 80)
    except Exception:
        pass

    assert spies.reached == []
    _assert_blocked(guard, guard.KIND_NETWORK, expected_count=1, contains=f"{INVALID_NAME}:80")


@pytest.mark.parametrize("host", [None, "", "localhost", "LOCALHOST.", "app.localhost", "127.0.0.1", "127.8.9.10",
                                  "::1", "[::1]", "::ffff:127.0.0.1", "0.0.0.0", b"127.0.0.1"])
def test_loopback_hosts_are_local(external_guard, host):
    assert external_guard.is_local_host(host) is True


@pytest.mark.parametrize("host", [TEST_NET_V4, TEST_NET_V6, INVALID_NAME, "zdnet.co.kr", "storage.googleapis.com",
                                  "169.254.169.254", "metadata.google.internal", "10.0.0.1", "::ffff:192.0.2.1",
                                  "localhost.example.com", "127.0.0.1.example.com"])
def test_non_loopback_hosts_are_not_local(external_guard, host):
    assert external_guard.is_local_host(host) is False


def test_loopback_connections_are_allowed(guard, spies):
    """테스트 안에서 연 로컬 서버(루프백)와 유닉스 소켓에는 접속할 수 있다."""
    spies.network()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen()
    port = server.getsockname()[1]
    try:
        socket.create_connection(("127.0.0.1", port), timeout=5).close()
        socket.create_connection(("localhost", port), timeout=5).close()
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            client.connect(("127.0.0.1", port))
        finally:
            client.close()
        assert socket.getaddrinfo("localhost", port)
    finally:
        server.close()

    left, right = socket.socketpair()
    left.close()
    right.close()
    assert spies.reached == []
    assert guard.take_blocked() == []


def test_loopback_unix_socket_connect_is_allowed(guard, spies, tmp_path):
    spies.network()
    path = str(tmp_path / "guard.sock")
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(path)
    server.listen()
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        client.connect(path)
    finally:
        client.close()
        server.close()
    assert guard.take_blocked() == []


def test_loopback_http_server_is_reachable_with_requests(guard, spies):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    spies.network()
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        resp = _session_get(f"http://127.0.0.1:{server.server_address[1]}/")
        assert resp.status_code == 200 and resp.text == "ok"
    finally:
        server.shutdown()
        server.server_close()
    assert spies.reached == []
    assert guard.take_blocked() == []


# ============================================================
# 운영 GCS
# ============================================================

def test_gcs_client_creation_is_blocked(guard, spies):
    from google.cloud import storage
    spies.gcs()
    spies.network()

    for build in (lambda: storage.Client(), lambda: storage.Client(project="sample-project")):
        with pytest.raises(guard.ExternalAccessBlocked, match="실제 GCS 클라이언트 생성을 막았습니다"):
            build()

    assert spies.reached == []
    _assert_blocked(guard, guard.KIND_GCS, expected_count=2)


def test_repository_gcs_entry_functions_are_blocked(guard, spies, tmp_path):
    """이 저장소의 GCS 업로드·다운로드 진입 함수도 실제 클라이언트를 만들지 못한다 (로컬 파일은 tmp_path)."""
    spies.gcs()
    spies.network()
    local = tmp_path / "sample_articles.json"
    local.write_text("[]", encoding="utf-8")

    with pytest.raises(guard.ExternalAccessBlocked):
        gcs_upload_json.upload_local_file_to_gcs(str(local), date_str="20000101")
    with pytest.raises(guard.ExternalAccessBlocked):
        gcs_download_json.download_gcs_to_local("sample_articles.json", date_str="20000101", local_file_path=str(tmp_path))

    assert spies.reached == []
    _assert_blocked(guard, guard.KIND_GCS, expected_count=2)


def test_test_replacement_of_gcs_client_still_works(guard):
    from google.cloud import storage
    with patch("google.cloud.storage.Client") as fake_client:
        assert storage.Client() is fake_client.return_value
    assert guard.take_blocked() == []


# ============================================================
# 프로젝트 data/ 쓰기
# ============================================================

PROBE_NAME = "__external_guard_probe__.json"


@pytest.fixture
def data_env(guard, spies, tmp_path):
    """data/ 쓰기 시험 준비: 이중 차단을 걸고, 쓰려는 이름이 data/ 에 없는지 확인한다"""
    data_dir = os.path.join(pjt_home_path, "data")
    if not os.path.isdir(data_dir):
        pytest.skip("프로젝트 data/ 폴더가 없는 환경")
    probe = os.path.join(data_dir, PROBE_NAME)
    new_dir = os.path.join(data_dir, "__external_guard_probe_dir__")
    for path in (probe, new_dir):
        if os.path.lexists(path):
            pytest.fail(f"시험용 이름이 이미 data/ 에 있어 시험하지 않습니다: {path}")
    source = tmp_path / "source.json"
    source.write_text("[]", encoding="utf-8")
    before = snapshot(guard.data_dirs)
    spies.data()
    yield {"data_dir": data_dir, "probe": probe, "new_dir": new_dir, "source": str(source)}
    assert spies.reached == []
    assert snapshot(guard.data_dirs) == before


DATA_WRITE_CASES = {
    "open w": lambda e: open(e["probe"], "w", encoding="utf-8"),
    "open a": lambda e: open(e["probe"], "a", encoding="utf-8"),
    "open x 키워드": lambda e: open(e["probe"], mode="x"),
    "open r+": lambda e: open(e["probe"], "r+"),
    "io.open wb": lambda e: io.open(e["probe"], "wb"),
    "Path.write_text": lambda e: pathlib.Path(e["probe"]).write_text("{}", encoding="utf-8"),
    "Path.touch": lambda e: pathlib.Path(e["probe"]).touch(),
    "os.open": lambda e: os.open(e["probe"], os.O_WRONLY | os.O_CREAT, 0o644),
    "NamedTemporaryFile": lambda e: tempfile.NamedTemporaryFile(dir=e["data_dir"]),
    "mkstemp": lambda e: tempfile.mkstemp(dir=e["data_dir"]),
    "json.dump": lambda e: json.dump({}, open(e["probe"], "w", encoding="utf-8")),
    "shutil.copy": lambda e: shutil.copy(e["source"], e["probe"]),
    "os.replace": lambda e: os.replace(e["source"], e["probe"]),
    "os.rename": lambda e: os.rename(e["source"], e["probe"]),
    "os.link": lambda e: os.link(e["source"], e["probe"]),
    "os.symlink": lambda e: os.symlink(e["source"], e["probe"]),
    "os.mkdir": lambda e: os.mkdir(e["new_dir"]),
    "os.makedirs": lambda e: os.makedirs(os.path.join(e["new_dir"], "sub"), exist_ok=True),
    "os.remove": lambda e: os.remove(e["probe"]),
    "os.unlink": lambda e: os.unlink(e["probe"]),
    "os.rmdir": lambda e: os.rmdir(e["new_dir"]),
    "os.truncate": lambda e: os.truncate(e["probe"], 0),
    "os.utime": lambda e: os.utime(e["probe"]),
    "shutil.rmtree": lambda e: shutil.rmtree(e["new_dir"]),
}


@pytest.mark.parametrize("case", list(DATA_WRITE_CASES))
def test_writing_project_data_dir_is_blocked(guard, data_env, case):
    """프로젝트 data/ 안에 만들거나 고치거나 지우는 동작은 원래 함수를 부르기 전에 막힌다 (data/ 는 그대로)."""
    with pytest.raises(guard.ExternalAccessBlocked, match="프로젝트 data/ 쓰기를 막았습니다"):
        DATA_WRITE_CASES[case](data_env)

    _assert_blocked(guard, guard.KIND_DATA)
    assert not os.path.lexists(data_env["probe"]) and not os.path.lexists(data_env["new_dir"])


def test_reading_project_data_dir_is_allowed(guard, data_env):
    names = os.listdir(data_env["data_dir"])
    os.makedirs(data_env["data_dir"], exist_ok=True)
    gitkeep = os.path.join(data_env["data_dir"], ".gitkeep")
    if ".gitkeep" in names:
        with open(gitkeep, "r", encoding="utf-8") as f:
            f.read()
        with open(gitkeep, "rb") as f:
            f.read()
    assert guard.take_blocked() == []


def test_writing_outside_project_data_dir_is_allowed(guard, data_env, tmp_path):
    target = tmp_path / "data" / "x_articles.json"
    target.parent.mkdir()
    with open(target, "w", encoding="utf-8") as f:
        f.write("[]")
    os.replace(target, tmp_path / "y_articles.json")
    os.remove(tmp_path / "y_articles.json")
    assert guard.take_blocked() == []


# ============================================================
# 예외 파일 (tests/test_gemini_api_call.py)
# ============================================================

def test_exemption_applies_only_to_gemini_test_file_path(external_guard, tmp_path, monkeypatch):
    """차단을 푸는 조건은 tests/test_gemini_api_call.py 경로 하나뿐이다 (그 파일은 실행하지 않고 조건 함수만 부름)."""
    exempt = external_guard.exempt_test_file
    assert exempt == os.path.join(pjt_home_path, "tests", "test_gemini_api_call.py")
    assert external_guard.is_exempt_path(exempt) is True
    assert external_guard.is_exempt_path(pathlib.Path(exempt)) is True

    same_name_elsewhere = tmp_path / "tests" / "test_gemini_api_call.py"
    same_name_elsewhere.parent.mkdir()
    same_name_elsewhere.write_text("", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    for path in (__file__, os.path.join(src_path, "test_news_crawler_run.py"), str(same_name_elsewhere),
                 "test_gemini_api_call.py", os.path.join("tests", "test_gemini_api_call.py"),
                 exempt + "x", None, "", 123):
        assert external_guard.is_exempt_path(path) is False, path


def test_this_module_runs_with_guard_installed(external_guard):
    assert all(external_guard.installed_status().values())


FAKE_FIRST = """
import socket

ACTIVE_AT_IMPORT = bool(getattr(socket.getaddrinfo, "_external_guard", None))


def test_guard_active_before_exempt_file():
    assert ACTIVE_AT_IMPORT and getattr(socket.getaddrinfo, "_external_guard", None)
"""

FAKE_GEMINI = """
import socket
import builtins

LIFTED_AT_IMPORT = not any(hasattr(fn, "_external_guard") for fn in (socket.getaddrinfo, socket.socket.connect, open))


def test_guard_was_lifted_while_importing():
    assert LIFTED_AT_IMPORT


def test_guard_is_lifted_while_running():
    for fn in (socket.getaddrinfo, socket.create_connection, socket.socket.connect, builtins.open):
        assert not hasattr(fn, "_external_guard"), fn
"""

FAKE_OTHER = """
import socket


def test_guard_is_back_after_exempt_file():
    assert getattr(socket.getaddrinfo, "_external_guard", None)


def test_swallowed_block_fails_at_teardown():
    assert getattr(socket.getaddrinfo, "_external_guard", None)
    try:
        socket.getaddrinfo("example.invalid", 80)
    except Exception:
        pass
"""


def test_exemption_and_teardown_failure_in_separate_pytest_run(tmp_path):
    """
    conftest.py 를 복사한 임시 폴더에서 pytest 를 따로 돌려 확인한다 (네트워크 없음).
    - 같은 이름의 가짜 test_gemini_api_call.py 는 import·실행하는 동안 차단이 풀려 있고, 그 뒤의 파일에서는 다시 걸린다.
    - 코드가 삼킨 차단도 그 테스트를 끝날 때 실패(ERROR)로 만들고, 실행 끝 요약에 대상이 나온다.
    """
    tests_dir = tmp_path / "tests"
    tests_dir.mkdir()
    shutil.copy(CONFTEST_PATH, tests_dir / "conftest.py")
    (tests_dir / "test_a_first.py").write_text(FAKE_FIRST, encoding="utf-8")
    (tests_dir / "test_gemini_api_call.py").write_text(FAKE_GEMINI, encoding="utf-8")
    (tests_dir / "test_other.py").write_text(FAKE_OTHER, encoding="utf-8")
    (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")

    out = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-c", str(tmp_path / "pytest.ini"),
                          str(tests_dir)], cwd=tmp_path, capture_output=True, text=True, timeout=300)

    summary = out.stdout.strip().splitlines()[-1]
    assert "5 passed" in summary and "1 error" in summary and "failed" not in summary, out.stdout + out.stderr
    assert "ERROR at teardown of test_swallowed_block_fails_at_teardown" in out.stdout
    assert "외부 접속 안전장치가 막은 시도" in out.stdout
    assert "example.invalid:80" in out.stdout
