"""
테스트 전체에 거는 외부 접속 안전장치 (사고 재발 방지)

테스트 대상 코드가 잘못되거나 바뀌어도 단위 테스트가 실제 외부(네트워크·운영 GCS·프로젝트 data/)에 닿지 못하게,
이 파일이 import 될 때 아래 차단을 겁니다.
pytest 는 테스트 모듈을 import 하기 전에 이 파일을 불러오므로 수집 단계(테스트 모듈 import)도 막힙니다.
테스트가 patch·monkeypatch·mocker 로 자기 가짜를 넣는 것은 그대로 동작합니다(차단은 원래 구현 자리에만 겁니다).

차단 대상 (부르면 ExternalAccessBlocked 예외. RuntimeError 의 하위 클래스)
  1. 네트워크: 루프백이 아닌 주소로의 socket.socket.connect·connect_ex·sendto 와 socket.create_connection,
     루프백·로컬이 아닌 이름의 socket.getaddrinfo·gethostbyname·gethostbyname_ex.
     허용: 127.0.0.0/8, ::1, localhost(·*.localhost), 0.0.0.0·:: (리눅스에서 자기 장비), 유닉스 소켓.
  2. 운영 GCS: google.cloud.storage.Client 생성 (소켓 차단이 1차, 이것이 2차).
  3. 프로젝트 data/ 쓰기: 이 체크아웃의 data/ (git worktree 면 메인 작업 폴더의 data/ 도) 안에 파일·폴더를 만들거나
     고치거나 지우는 것 (open 쓰기 모드, os.open 쓰기 플래그, os.replace·rename·remove·unlink·rmdir·mkdir·truncate·
     utime·link·symlink, shutil.rmtree). 읽기와 이미 있는 폴더에 대한 os.makedirs(exist_ok=True) 는 허용합니다.

막은 시도는 기록하고, 시도가 난 테스트는 끝날 때(teardown) 실패로 표시합니다 (코드가 예외를 삼켜도 드러나게).
수집 단계나 테스트 밖에서 막은 시도는 실행 끝의 요약 절("외부 접속 안전장치가 막은 시도")에 적습니다.

예외: tests/test_gemini_api_call.py (실제 Gemini API 를 부르는 수동 테스트) 를 수집·실행하는 동안에만 위 차단을 모두 풀어
  원래 함수로 되돌립니다. 푸는 조건은 그 파일 경로 하나뿐(_is_exempt_path)이고, 테스트가 차단을 풀 수 있는 함수는 두지 않습니다.
"""
import io
import os
import shutil
import socket
import builtins
import functools
import ipaddress
import threading
import contextlib

import pytest

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
PJT_HOME = os.path.dirname(TESTS_DIR)
EXEMPT_TEST_FILE = os.path.join(TESTS_DIR, "test_gemini_api_call.py")   # 차단을 푸는 유일한 테스트 파일

KIND_NETWORK = "network"
KIND_GCS = "gcs"
KIND_DATA = "data"
KIND_LABELS = {
    KIND_NETWORK: "실제 네트워크 접속",
    KIND_GCS: "실제 GCS 클라이언트 생성",
    KIND_DATA: "프로젝트 data/ 쓰기",
}
_OBJECT_PARTICLES = {KIND_DATA: "를"}   # 예외 메시지의 목적격 조사 (나머지는 "을")
OUTSIDE_TEST = "(수집 단계 또는 테스트 밖)"

# 테스트 실행 셸의 환경 변수가 단위 테스트 판정에 섞이지 않도록 기본으로 지운다.
# 각 동작을 검증하는 테스트는 monkeypatch.setenv 로 명시적으로 설정한다.
os.environ.pop("BATCH_WORK_DIR", None)
os.environ.pop("MATTERMOST_WEBHOOK_URL", None)
os.environ.pop("GEMINI_API_KEY", None)
os.environ.pop("GEMINI_RUN_BUDGET_SEC", None)
os.environ.pop("GEMINI_CALL_TIMEOUT_SEC", None)
os.environ.pop("GEMINI_REQUEST_TIMEOUT_SEC", None)
os.environ.pop("GEMINI_MAX_RETRY_DELAY_SEC", None)
os.environ.pop("GEMINI_CONSECUTIVE_FAILURE_LIMIT", None)
os.environ.pop("CLOUD_RUN_JOB", None)
os.environ.pop("NEWS_BATCH_MODE", None)
os.environ.pop("CRAWLER_ZERO_ARTICLE_STREAK", None)
os.environ.pop("CRAWLER_UNUSABLE_CONTENT_RATIO", None)
os.environ.pop("CRAWLER_UNUSABLE_MIN_ARTICLES", None)
os.environ.pop("CRAWLER_UNUSABLE_MIN_COUNT", None)

# 개발 VM 에서 테스트를 돌리면 ZDNet·디일렉·ETNews 크롤러의 요청 대기(news_crawler_common.request_delay_enabled 자동 판정)가
# 켜져 요청마다 3~5초를 쉬게 되므로, 테스트 프로세스에서는 꺼 둔다.
os.environ["NEWS_CRAWLER_REQUEST_DELAY"] = "off"

LOCAL_HOST_NAMES = frozenset({"localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback"})
_INET_FAMILIES = (socket.AF_INET, socket.AF_INET6)
_OS_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
_OS_SUPPORT_SETS = ("supports_dir_fd", "supports_fd", "supports_follow_symlinks", "supports_effective_ids")


class ExternalAccessBlocked(RuntimeError):
    """테스트가 실제 외부(네트워크·운영 GCS·프로젝트 data/)에 닿으려 해 안전장치가 막았을 때의 예외"""


# ============================================================
# 상태
# ============================================================

class _GuardState:
    def __init__(self):
        self.originals = {}      # 차단 이름 -> 원래 함수. 차단 함수는 허용할 때 부를 때마다 여기서 찾는다
        self.targets = []        # _Target 목록
        self.installed = False
        self.suspend_depth = 0
        self.blocked = []        # 막은 시도 기록 (dict: kind, target, test, acknowledged, reported)
        self.current_test = None
        self.lock = threading.Lock()


_STATE = _GuardState()


def _block(kind: str, target: str):
    """막은 시도를 기록하고 ExternalAccessBlocked 를 냅니다 (원래 함수는 부르지 않음)"""
    record = {"kind": kind, "target": target, "test": _STATE.current_test or OUTSIDE_TEST,
              "acknowledged": False, "reported": False}
    with _STATE.lock:
        _STATE.blocked.append(record)
    raise ExternalAccessBlocked(f"테스트에서 {KIND_LABELS[kind]}{_OBJECT_PARTICLES.get(kind, '을')} 막았습니다: {target} "
                                f"(테스트에서 mock 으로 바꿔 주세요. tests/conftest.py 참고)")


def _orig(name: str):
    return _STATE.originals[name]


# ============================================================
# 판정
# ============================================================

def _is_local_host(host) -> bool:
    """루프백·로컬 이름이면 True. None(바인드용 로컬 주소)과 빈 이름도 로컬로 본다"""
    if host is None:
        return True
    if isinstance(host, (bytes, bytearray)):
        host = bytes(host).decode("ascii", "replace")
    if not isinstance(host, str):
        return False
    name = host.strip().rstrip(".").lower()
    if name == "" or name in LOCAL_HOST_NAMES or name.endswith(".localhost"):
        return True
    if name.startswith("[") and name.endswith("]"):
        name = name[1:-1]
    try:
        ip = ipaddress.ip_address(name.split("%", 1)[0])
    except ValueError:
        return False
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    return ip.is_loopback or ip.is_unspecified


def _host_text(host) -> str:
    if isinstance(host, (bytes, bytearray)):
        return bytes(host).decode("ascii", "replace")
    return str(host)


def _check_inet_address(sock, address):
    """AF_INET·AF_INET6 소켓의 상대 주소가 루프백이 아니면 막는다 (유닉스 소켓 등 다른 계열은 그대로)"""
    try:
        family = sock.family
    except Exception:
        return
    if family not in _INET_FAMILIES or not isinstance(address, tuple) or not address:
        return
    if not _is_local_host(address[0]):
        port = address[1] if len(address) > 1 else "?"
        _block(KIND_NETWORK, f"{_host_text(address[0])}:{port}")


def _data_dirs() -> tuple:
    """쓰기를 막을 프로젝트 data/ 폴더들 (절대 경로·실제 경로). git worktree 면 메인 작업 폴더의 data/ 도 넣는다"""
    dirs = [os.path.join(PJT_HOME, "data")]
    main_home = _main_worktree_home(PJT_HOME)
    if main_home:
        dirs.append(os.path.join(main_home, "data"))
    result = []
    for path in dirs:
        for candidate in (os.path.abspath(path), os.path.realpath(path)):
            if candidate not in result:
                result.append(candidate)
    return tuple(result)


def _main_worktree_home(home: str):
    """home 이 git worktree 면 메인 작업 폴더 경로 (.git 파일이 'gitdir: <메인>/.git/worktrees/<이름>'), 아니면 None"""
    git_path = os.path.join(home, ".git")
    if not os.path.isfile(git_path):
        return None
    try:
        with open(git_path, "r", encoding="utf-8") as f:
            line = f.readline().strip()
    except OSError:
        return None
    if not line.startswith("gitdir:"):
        return None
    gitdir = line[len("gitdir:"):].strip()
    if not os.path.isabs(gitdir):
        gitdir = os.path.join(home, gitdir)
    common_dir = os.path.dirname(os.path.dirname(os.path.normpath(gitdir)))
    if os.path.basename(common_dir) != ".git":
        return None
    return os.path.dirname(common_dir)


DATA_DIRS = _data_dirs()


def _in_project_data(path, dir_fd=None):
    """path 가 프로젝트 data/ 안(폴더 자체 포함)이면 그 절대 경로, 아니면 None. 파일 기술자·형식이 다른 값은 None"""
    try:
        if path is None or isinstance(path, int):
            return None
        text = os.fspath(path)
        if isinstance(text, bytes):
            text = os.fsdecode(text)
        if dir_fd is not None and not os.path.isabs(text):
            text = os.path.join(os.readlink(f"/proc/self/fd/{dir_fd}"), text)
        text = os.path.abspath(text)
    except Exception:
        return None
    for data_dir in DATA_DIRS:
        if text == data_dir or text.startswith(data_dir + os.sep):
            return text
    return None


def _is_write_mode(mode) -> bool:
    return isinstance(mode, str) and any(ch in mode for ch in "wax+")


def _is_exempt_path(path) -> bool:
    """차단을 푸는 유일한 조건: 경로가 tests/test_gemini_api_call.py 와 같은 파일 (실제 Gemini API 를 부르는 수동 테스트)"""
    if path is None:
        return False
    try:
        text = os.fspath(path)
        if os.path.basename(text) != os.path.basename(EXEMPT_TEST_FILE):
            return False
        return os.path.realpath(text) == os.path.realpath(EXEMPT_TEST_FILE)
    except (TypeError, ValueError, OSError):
        return False


# ============================================================
# 차단 함수
# ============================================================

def _network_wrappers():
    def connect(self, address):
        _check_inet_address(self, address)
        return _orig("socket.socket.connect")(self, address)

    def connect_ex(self, address):
        _check_inet_address(self, address)
        return _orig("socket.socket.connect_ex")(self, address)

    def sendto(self, data, *args):
        if args:
            _check_inet_address(self, args[-1])
        return _orig("socket.socket.sendto")(self, data, *args)

    def create_connection(address, *args, **kwargs):
        if isinstance(address, tuple) and address and not _is_local_host(address[0]):
            port = address[1] if len(address) > 1 else "?"
            _block(KIND_NETWORK, f"{_host_text(address[0])}:{port}")
        return _orig("socket.create_connection")(address, *args, **kwargs)

    def getaddrinfo(host, *args, **kwargs):
        if not _is_local_host(host):
            port = args[0] if args else kwargs.get("port")
            _block(KIND_NETWORK, f"{_host_text(host)}:{port}")
        return _orig("socket.getaddrinfo")(host, *args, **kwargs)

    def gethostbyname(hostname):
        if not _is_local_host(hostname):
            _block(KIND_NETWORK, f"{_host_text(hostname)} (gethostbyname)")
        return _orig("socket.gethostbyname")(hostname)

    def gethostbyname_ex(hostname):
        if not _is_local_host(hostname):
            _block(KIND_NETWORK, f"{_host_text(hostname)} (gethostbyname_ex)")
        return _orig("socket.gethostbyname_ex")(hostname)

    return [
        ("socket.socket.connect", socket.socket, "connect", connect),
        ("socket.socket.connect_ex", socket.socket, "connect_ex", connect_ex),
        ("socket.socket.sendto", socket.socket, "sendto", sendto),
        ("socket.create_connection", socket, "create_connection", create_connection),
        ("socket.getaddrinfo", socket, "getaddrinfo", getaddrinfo),
        ("socket.gethostbyname", socket, "gethostbyname", gethostbyname),
        ("socket.gethostbyname_ex", socket, "gethostbyname_ex", gethostbyname_ex),
    ]


def _always_block(kind: str, label: str):
    def blocked(*args, **kwargs):
        _block(kind, label)
    return blocked


def _gcs_wrappers():
    try:
        from google.cloud.storage import client as gcs_client
    except ImportError:
        return []
    return [("google.cloud.storage.Client.__init__", gcs_client.Client, "__init__",
             _always_block(KIND_GCS, "google.cloud.storage.Client()"))]


def _data_wrappers():
    def make_open(name):
        def guarded_open(file, mode="r", *args, **kwargs):
            if _is_write_mode(mode):
                target = _in_project_data(file)
                if target:
                    _block(KIND_DATA, f"open({target!r}, {mode!r})")
            return _orig(name)(file, mode, *args, **kwargs)
        return guarded_open

    def os_open(path, flags, mode=0o777, *, dir_fd=None):
        if flags & _OS_WRITE_FLAGS:
            target = _in_project_data(path, dir_fd)
            if target:
                _block(KIND_DATA, f"os.open({target!r}, 쓰기 플래그)")
        return _orig("os.open")(path, flags, mode, dir_fd=dir_fd)

    def two_paths(name, check_src):
        def guarded(src, dst, *args, **kwargs):
            checks = [(dst, kwargs.get("dst_dir_fd", kwargs.get("dir_fd")))]
            if check_src:
                checks.append((src, kwargs.get("src_dir_fd")))
            for path, dir_fd in checks:
                target = _in_project_data(path, dir_fd)
                if target:
                    _block(KIND_DATA, f"{name}({target!r})")
            return _orig(name)(src, dst, *args, **kwargs)
        return guarded

    def one_path(name):
        def guarded(path, *args, **kwargs):
            target = _in_project_data(path, kwargs.get("dir_fd"))
            if target:
                _block(KIND_DATA, f"{name}({target!r})")
            return _orig(name)(path, *args, **kwargs)
        return guarded

    def mkdir(path, *args, **kwargs):
        target = _in_project_data(path, kwargs.get("dir_fd"))
        if target and not os.path.lexists(target):
            _block(KIND_DATA, f"os.mkdir({target!r})")
        return _orig("os.mkdir")(path, *args, **kwargs)

    return [
        ("builtins.open", builtins, "open", make_open("builtins.open")),
        ("io.open", io, "open", make_open("io.open")),
        ("os.open", os, "open", os_open),
        ("os.replace", os, "replace", two_paths("os.replace", True)),
        ("os.rename", os, "rename", two_paths("os.rename", True)),
        ("os.link", os, "link", two_paths("os.link", False)),
        ("os.symlink", os, "symlink", two_paths("os.symlink", False)),
        ("os.remove", os, "remove", one_path("os.remove")),
        ("os.unlink", os, "unlink", one_path("os.unlink")),
        ("os.rmdir", os, "rmdir", one_path("os.rmdir")),
        ("os.truncate", os, "truncate", one_path("os.truncate")),
        ("os.utime", os, "utime", one_path("os.utime")),
        ("os.mkdir", os, "mkdir", mkdir),
        ("shutil.rmtree", shutil, "rmtree", one_path("shutil.rmtree")),
    ]


# ============================================================
# 걸기·풀기
# ============================================================

class _Target:
    def __init__(self, name, owner, attr, guard):
        self.name = name
        self.owner = owner
        self.attr = attr
        self.guard = guard
        self.wrapper = None
        self.had_own = None


def _prepare_targets():
    for name, owner, attr, guard in (_network_wrappers() + _gcs_wrappers() + _data_wrappers()):
        _STATE.targets.append(_Target(name, owner, attr, guard))


def _install():
    """차단 함수를 원래 자리에 겁니다. 부를 때의 원래 값을 _STATE.originals 에 둔다"""
    if _STATE.installed:
        return
    for target in _STATE.targets:
        current = getattr(target.owner, target.attr)
        if target.wrapper is None:
            target.wrapper = functools.wraps(current)(target.guard)
            target.wrapper._external_guard = target.name
        if current is target.wrapper:
            continue
        target.had_own = target.attr in vars(target.owner)
        _STATE.originals[target.name] = current
        setattr(target.owner, target.attr, target.wrapper)
        if target.owner is os:
            for set_name in _OS_SUPPORT_SETS:
                support = getattr(os, set_name, None)
                if support is not None and current in support:
                    support.add(target.wrapper)
    _STATE.installed = True


def _uninstall():
    """원래 함수로 되돌립니다 (그 사이 다른 값으로 바뀐 자리는 건드리지 않음)"""
    if not _STATE.installed:
        return
    for target in _STATE.targets:
        if target.wrapper is None or getattr(target.owner, target.attr, None) is not target.wrapper:
            continue
        if target.had_own:
            setattr(target.owner, target.attr, _STATE.originals[target.name])
        else:
            delattr(target.owner, target.attr)
        if target.owner is os:
            for set_name in _OS_SUPPORT_SETS:
                support = getattr(os, set_name, None)
                if support is not None:
                    support.discard(target.wrapper)
    _STATE.installed = False


@contextlib.contextmanager
def _suspended():
    """tests/test_gemini_api_call.py 를 수집·실행하는 동안에만 쓰는 해제 (_is_exempt_path 로만 부른다)"""
    _STATE.suspend_depth += 1
    if _STATE.suspend_depth == 1:
        _uninstall()
    try:
        yield
    finally:
        _STATE.suspend_depth -= 1
        if _STATE.suspend_depth == 0:
            _install()


def _installed_status() -> dict:
    return {target.name: target.wrapper is not None and getattr(target.owner, target.attr, None) is target.wrapper
            for target in _STATE.targets}


_prepare_targets()
_install()   # import 될 때 건다 (테스트 모듈 import 보다 먼저)


# ============================================================
# pytest 연결
# ============================================================

@pytest.hookimpl(wrapper=True)
def pytest_make_collect_report(collector):
    if isinstance(collector, pytest.Module) and _is_exempt_path(collector.path):
        with _suspended():
            return (yield)
    return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item, nextitem):
    _STATE.current_test = item.nodeid
    try:
        if _is_exempt_path(item.path):
            with _suspended():
                return (yield)
        return (yield)
    finally:
        _STATE.current_test = None


def pytest_unconfigure(config):
    _uninstall()


def pytest_terminal_summary(terminalreporter):
    records = [record for record in _STATE.blocked if not record["acknowledged"]]
    if not records:
        return
    terminalreporter.section("외부 접속 안전장치가 막은 시도")
    for record in records:
        terminalreporter.write_line(f"{record['test']}: [{KIND_LABELS[record['kind']]}] {record['target']}")


@pytest.fixture(autouse=True)
def _fail_on_blocked_external_access(request):
    """테스트 중에 막은 시도가 있으면 (코드가 예외를 삼켰어도) 그 테스트를 끝날 때 실패로 표시한다"""
    yield
    nodeid = request.node.nodeid
    leftover = [record for record in _STATE.blocked
                if record["test"] == nodeid and not record["acknowledged"] and not record["reported"]]
    if leftover:
        for record in leftover:
            record["reported"] = True
        lines = "\n".join(f"  [{KIND_LABELS[record['kind']]}] {record['target']}" for record in leftover)
        pytest.fail("테스트가 실제 외부에 닿으려 해 안전장치(tests/conftest.py)가 막았습니다. "
                    f"닿는 부분을 mock 으로 바꿔 주세요:\n{lines}", pytrace=False)


class _ExternalGuardView:
    """
    tests/test_network_guard.py 가 안전장치를 확인할 때 쓰는 창구 (external_guard 픽스처).
    차단을 푸는 기능은 없다. originals 는 차단 함수가 허용할 때 부르는 원래 함수 표로, 확인용 가짜를 넣을 때만 쓴다.
    """
    ExternalAccessBlocked = ExternalAccessBlocked
    KIND_NETWORK = KIND_NETWORK
    KIND_GCS = KIND_GCS
    KIND_DATA = KIND_DATA
    data_dirs = DATA_DIRS
    exempt_test_file = EXEMPT_TEST_FILE

    @property
    def originals(self) -> dict:
        return _STATE.originals

    @staticmethod
    def is_exempt_path(path) -> bool:
        return _is_exempt_path(path)

    @staticmethod
    def installed_status() -> dict:
        """차단 이름 -> 지금 원래 자리에 걸려 있는지"""
        return _installed_status()

    @staticmethod
    def is_local_host(host) -> bool:
        return _is_local_host(host)

    @staticmethod
    def take_blocked() -> list:
        """지금 테스트에서 막은 시도를 돌려주고 확인한 것으로 표시한다 (끝날 때 실패로 표시하지 않음)"""
        nodeid = _STATE.current_test
        taken = []
        with _STATE.lock:
            for record in _STATE.blocked:
                if record["test"] == nodeid and not record["acknowledged"]:
                    record["acknowledged"] = True
                    taken.append(dict(record))
        return taken


@pytest.fixture
def external_guard():
    return _ExternalGuardView()
