"""
google.cloud.storage 의 Bucket/Blob 중 실행 잠금·상태 파일·JSON 업/다운로드가 쓰는 부분을 흉내 내는 대역입니다.

- 객체마다 세대(generation)를 매기고, if_generation_match 조건이 맞지 않으면 PreconditionFailed(412) 를 냅니다.
  (if_generation_match=0 은 "객체가 없을 때만")
- 없는 객체를 읽거나 지우면 NotFound(404) 를 냅니다.
- bucket.hooks 에 함수를 넣으면 각 작업 직전에 (작업, 객체 이름)으로 불립니다. 경합이나 오류를 끼워 넣을 때 씁니다.
"""
import datetime as dt

from google.api_core.exceptions import NotFound, PreconditionFailed

UTC = dt.timezone.utc


class FakeStorageClient:
    """여러 버킷을 이름별로 관리하는 가짜 storage.Client"""

    def __init__(self, buckets=None, clock=None):
        self.clock = clock or (lambda: dt.datetime.now(UTC))
        self.buckets = dict(buckets or {})

    def bucket(self, name: str) -> "FakeBucket":
        if name not in self.buckets:
            self.buckets[name] = FakeBucket(clock=self.clock)
        return self.buckets[name]


class FakeBucket:
    def __init__(self, clock=None):
        self.objects = {}
        self.hooks = []
        self.clock = clock or (lambda: dt.datetime.now(UTC))
        self._generation = 1000

    def blob(self, name):
        return FakeBlob(self, name)

    def get_blob(self, name):
        self._run_hooks("get", name)
        if name not in self.objects:
            return None
        blob = FakeBlob(self, name)
        blob._load()
        return blob

    def put(self, name, data, updated=None):
        """시험 준비용: 조건 없이 객체를 씁니다. updated 로 마지막으로 쓴 시각을 정할 수 있습니다."""
        self._generation += 1
        when = updated or self.clock()
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self.objects[name] = {"data": raw, "generation": self._generation, "updated": when, "time_created": when}

    def _run_hooks(self, op, name):
        for hook in list(self.hooks):
            hook(op, name)

    def _check(self, name, if_generation_match):
        if if_generation_match is None:
            return
        current = self.objects.get(name)
        current_generation = current["generation"] if current else 0
        if current_generation != if_generation_match:
            raise PreconditionFailed(f"{name}: generation {current_generation} != {if_generation_match}")


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name
        self.generation = None
        self.updated = None
        self.time_created = None

    def _load(self):
        obj = self.bucket.objects[self.name]
        self.generation = obj["generation"]
        self.updated = obj["updated"]
        self.time_created = obj["time_created"]

    def exists(self) -> bool:
        self.bucket._run_hooks("exists", self.name)
        return self.name in self.bucket.objects

    def upload_from_string(self, data, content_type=None, if_generation_match=None, **kwargs):
        self.bucket._run_hooks("upload", self.name)
        self.bucket._check(self.name, if_generation_match)
        self.bucket.put(self.name, data)
        self._load()

    def upload_from_filename(self, filename, **kwargs):
        self.bucket._run_hooks("upload", self.name)
        with open(filename, "rb") as f:
            data = f.read()
        self.bucket.put(self.name, data)
        self._load()

    def download_as_bytes(self, if_generation_match=None, **kwargs) -> bytes:
        self.bucket._run_hooks("download", self.name)
        if self.name not in self.bucket.objects:
            raise NotFound(self.name)
        self.bucket._check(self.name, if_generation_match)
        self._load()
        return self.bucket.objects[self.name]["data"]

    def download_as_text(self, if_generation_match=None, **kwargs) -> str:
        return self.download_as_bytes(if_generation_match=if_generation_match, **kwargs).decode("utf-8")

    def download_to_filename(self, filename, **kwargs) -> None:
        raw = self.download_as_bytes(**kwargs)
        with open(filename, "wb") as f:
            f.write(raw)

    def delete(self, if_generation_match=None, **kwargs):
        self.bucket._run_hooks("delete", self.name)
        if self.name not in self.bucket.objects:
            raise NotFound(self.name)
        self.bucket._check(self.name, if_generation_match)
        del self.bucket.objects[self.name]
