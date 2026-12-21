from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, Iterable, Mapping

from .models import CORE_ORDER, MemoryRecord, parse_timestamp, utc_now

if os.name == "nt":  # pragma: no cover - 平台分支
    import msvcrt
else:  # pragma: no cover - 平台分支
    import fcntl


ACTIVE_STATUSES = {"active", "accepted"}
MAX_CORE_CHARACTERS = 70_000
AUTHORITY_WEIGHT = {
    "system_constraint": 6,
    "user_explicit": 5,
    "accepted_document": 4,
    "engineering_decision": 3,
    "machine_result": 2,
    "agent_inference": 1,
}


class LedgerError(RuntimeError):
    pass


class RecoveryVisibilityError(LedgerError):
    def __init__(self, view: dict[str, Any]):
        super().__init__(view["reason"])
        self.view = view


_LOCKS_GUARD = threading.Lock()
_ROOT_LOCKS: dict[str, threading.RLock] = {}
_LOCK_DEPTH = threading.local()
_LOCK_POLL_SECONDS = 0.005
_LOCK_TIMEOUT_SECONDS = 30.0


def _root_rlock(root: str) -> threading.RLock:
    """同一 root 一个进程内可重入锁（跨线程互斥、同线程可重入）。"""
    with _LOCKS_GUARD:
        lock = _ROOT_LOCKS.get(root)
        if lock is None:
            lock = threading.RLock()
            _ROOT_LOCKS[root] = lock
        return lock


def _acquire_byte_lock(fd: int) -> None:
    """Windows：非阻塞抢第 0 字节的锁，按 5ms 轮询直到超时。

    不用 LK_LOCK：它的重试粒度是 1 秒、10 次后抛 EDEADLOCK，实测持锁
    竞争下排队进程要白等 9 秒以上才失败。LK_NBLCK 立即返回，我们自己
    控制轮询间隔与超时，排队延迟从「整秒」降到「毫秒」。
    """
    deadline = time.monotonic() + _LOCK_TIMEOUT_SECONDS
    while True:
        try:
            # msvcrt.locking 从当前文件位置开始锁，每次尝试都要回到 0。
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return
        except OSError as exc:
            if time.monotonic() >= deadline:
                raise LedgerError(
                    f"could not acquire write lock within {_LOCK_TIMEOUT_SECONDS:.0f}s: {exc}"
                ) from exc
            time.sleep(_LOCK_POLL_SECONDS)


def _json_default(value: Any) -> Any:
    """让 json.dumps 认识快照里的 mappingproxy。

    快照为真正不可变，把 dict 换成了 MappingProxyType；json.dumps 不认它，
    序列化时经这里降级成普通 dict。内层若还有 mappingproxy，json 会递归回调。
    """
    if isinstance(value, Mapping):
        return dict(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _freeze_json(value: Any) -> Any:
    """递归把 dict 换成 MappingProxyType、list 换成 tuple。

    不用 dict/list 子类：父类的 C 方法能绕过子类覆写，实测
    dict.__init__(frozen, ...)、dict.__setitem__(frozen, ...)、
    list.__init__(frozen, ...)、list.__setitem__(frozen, ...) 全部能改内容，
    连 d.__init__({...}) 这种常规写法都能改。
    MappingProxyType 与 tuple 是 C 层只读，没有这条路径。
    """
    if isinstance(value, dict):
        return MappingProxyType({key: _freeze_json(item) for key, item in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_json(item) for item in value)
    return value


@dataclass(frozen=True)
class JournalSnapshot:
    """一次读取得到的 journal 不可变快照。

    records / episode_ids / observations 全部派生自同一份 raw 字节，
    source_sha256 也是这份字节的哈希，因此三者与指纹必然同源：
    不存在「审计读到的记录集」与「发布出去的记录集」不一致的窗口。

    captured_at 在解析开始时取一次，供所有有效性判断共用，
    避免同一次审计内部出现两个不同的 now。

    不可变性分三层，缺一层都能被绕过：
      1. frozen=True 阻止字段重绑定；
      2. records / observations 外层包 MappingProxyType，阻止 clear()/增删键；
      3. 每条 MemoryRecord 的 value 与各 list 字段递归换成
         MappingProxyType / tuple，阻止「改记录内部容器」——
         否则改掉 record.value 里的冲突字段，审计就会从报错变成通过，
         而 raw 与 source_sha256 纹丝不动。
    """

    raw: bytes
    source_sha256: str
    records: Mapping[str, MemoryRecord]
    episode_ids: frozenset[str]
    observations: Mapping[str, Mapping[str, Any]]
    captured_at: Any

    def __post_init__(self) -> None:
        frozen_records = {
            record_id: replace(
                record,
                value=_freeze_json(record.value),
                tags=tuple(record.tags),
                supersedes=tuple(record.supersedes),
                conflicts_with=tuple(record.conflicts_with),
                source_episode_ids=tuple(record.source_episode_ids),
            )
            for record_id, record in self.records.items()
        }
        object.__setattr__(self, "records", MappingProxyType(frozen_records))
        object.__setattr__(
            self,
            "observations",
            MappingProxyType(
                {key: _freeze_json(dict(value)) for key, value in self.observations.items()}
            ),
        )



def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class Ledger:
    """Append-only memory events with deterministic, immutable projections."""

    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()
        self.state = self.root / ".salience"
        self.events_path = self.state / "episodes.jsonl"
        self.index_root = self.state / "index"
        self.generations = self.index_root / "generations"
        self.current_path = self.index_root / "CURRENT.json"

    def init(self) -> None:
        self.generations.mkdir(parents=True, exist_ok=True)
        if not self.events_path.exists():
            self.events_path.parent.mkdir(parents=True, exist_ok=True)
            self.events_path.touch()

    @contextlib.contextmanager
    def _write_lock(self):
        """跨进程排他写锁，保护「查重 → 引用校验 → 状态检查 → 追加」整个临界区。

        为什么必须是锁而不是乐观重试：journal 是 append-only，
        两个写者可以同时通过查重、各追加一行完整记录，事后再怎么重读都
        撤销不了已经落盘的那一行；随后任何人读库都会撞上重复 id。

        可重入：supersede() 会连续调用 append()，同一线程内重入时
        只做深度计数，不重复加解锁文件锁（msvcrt.locking 不按引用计数，
        内层提前解锁会让外层失去保护）。
        """
        self.init()
        key = str(self.root)
        depth = getattr(_LOCK_DEPTH, "depth", None)
        if depth is None:
            depth = {}
            _LOCK_DEPTH.depth = depth
        if depth.get(key, 0) > 0:
            depth[key] += 1
            try:
                yield
            finally:
                depth[key] -= 1
            return

        lock_path = self.state / "write.lock"
        with _root_rlock(key):
            # 锁文件必须用 O_CREAT 原子创建，绝不能「不存在就先写一个字节」：
            # 实测 Windows 上另一进程已持有该字节锁时，open("wb") 截断直接 EACCES，
            # 而 os.open(O_RDWR|O_CREAT) 仍能成功。空文件也能在第 0 字节加锁。
            fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
            try:
                if os.name == "nt":
                    _acquire_byte_lock(fd)
                    depth[key] = 1
                    try:
                        yield
                    finally:
                        depth[key] = 0
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    os.lseek(fd, 0, os.SEEK_SET)
                    fcntl.lockf(fd, fcntl.LOCK_EX)
                    depth[key] = 1
                    try:
                        yield
                    finally:
                        depth[key] = 0
                        os.lseek(fd, 0, os.SEEK_SET)
                        fcntl.lockf(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def observe(self, content: str, *, source_type: str, source_ref: str = "") -> str:
        """Append immutable source evidence before deriving a governing memory record."""
        with self._write_lock():
            if not content.strip() or not source_type.strip():
                raise ValueError("observation content and source_type are required")
            episode_id = f"ep-{uuid.uuid4().hex}"
            observation = {
                "schema_version": "salience_episode.v1",
                "episode_id": episode_id,
                "event": "observation",
                "content": content,
                "content_sha256": _sha256_bytes(content.encode("utf-8")),
                "source_type": source_type,
                "source_ref": source_ref,
                "recorded_at": utc_now(),
            }
            self._append_episode(observation)
            return episode_id

    def append(self, record: MemoryRecord, *, event: str = "upsert") -> str:
        # 查重、引用校验、状态检查、追加必须在同一个临界区内完成，
        # 否则两个写者可同时通过查重并各写一行，之后整库因重复 id 不可读。
        with self._write_lock():
            record.validate()
            existing = self.records().get(record.id)
            if existing is not None:
                old = existing.as_dict()
                new = record.as_dict()
                old_status, new_status = old.pop("status"), new.pop("status")
                if old != new:
                    raise LedgerError(
                        f"record id {record.id} is immutable; create a new id and explicitly resolve/supersede"
                    )
                allowed = {
                    "active": {"resolved", "superseded", "rejected", "archived"},
                    "accepted": {"resolved", "superseded", "rejected", "archived"},
                }
                if new_status not in allowed.get(old_status, set()):
                    raise LedgerError(f"invalid status transition for {record.id}: {old_status} -> {new_status}")
            known_episodes = self.episode_ids()
            observations = self.observations()
            if (record.salience == "core" or record.must_read) and not record.source_episode_ids:
                raise LedgerError(f"core record {record.id} requires source_episode_ids")
            missing = sorted(set(record.source_episode_ids) - known_episodes)
            if missing:
                raise LedgerError(f"record {record.id} references missing episodes: {', '.join(missing)}")
            if record.salience == "core" or record.must_read:
                non_observations = sorted(set(record.source_episode_ids) - set(observations))
                if non_observations:
                    raise LedgerError(
                        f"core record {record.id} sources must be observations: {', '.join(non_observations)}"
                    )
            episode = {
                "schema_version": "salience_episode.v1",
                "episode_id": f"ep-{uuid.uuid4().hex}",
                "event": event,
                "record": record.as_dict(),
                "record_sha256": _sha256_bytes(_canonical_json(record.as_dict()).encode("utf-8")),
                "recorded_at": utc_now(),
            }
            self._append_episode(episode)
            return str(episode["episode_id"])

    def _append_episode(self, episode: dict[str, Any]) -> None:
        with self.events_path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(_canonical_json(episode) + "\n")
            handle.flush()
            os.fsync(handle.fileno())

    def supersede(self, old_id: str, replacement: MemoryRecord) -> None:
        # 状态检查、old 的状态改写、两次 append 必须整体在一个临界区内：
        # 若只锁 append 本身，两个写者可以同时读到「old 仍是 active」，
        # 然后各写一条 superseded，第二个写者会因为状态迁移不合法而炸掉整库。
        with self._write_lock():
            records = self.records()
            if old_id not in records:
                raise LedgerError(f"unknown superseded id: {old_id}")
            if records[old_id].authority == "user_explicit":
                raise LedgerError(
                    "user_explicit memory cannot be superseded by convenience API; "
                    "use resolve_user_ambiguity with a user_confirmation episode"
                )
            replacement = replace(replacement, supersedes=tuple(set(replacement.supersedes) | {old_id}))
            old = replace(records[old_id], status="superseded")
            self.append(old)
            self.append(replacement)

    def resolve_user_ambiguity(
        self, record_ids: Iterable[str], confirmed: MemoryRecord
    ) -> str:
        """Resolve user semantic ambiguity only from a new explicit confirmation episode."""
        # 前置校验（同 assertion_key、authority、user_confirmation 来源）与追加
        # 必须同处一个临界区：否则两个写者可以同时通过「confirmed.id 不存在」
        # 的检查，各追加一条同 id 记录，之后整库因 id 重写不可读。
        with self._write_lock():
            ids = tuple(dict.fromkeys(record_ids))
            if len(ids) < 2:
                raise LedgerError("user ambiguity resolution requires at least two prior records")
            records = self.records()
            missing = [record_id for record_id in ids if record_id not in records]
            if missing:
                raise LedgerError(f"unknown ambiguity records: {', '.join(missing)}")
            prior = [records[record_id] for record_id in ids]
            if any(item.authority != "user_explicit" for item in prior):
                raise LedgerError("all ambiguity records must have user_explicit authority")
            keys = {item.assertion_key for item in prior}
            if len(keys) != 1 or None in keys:
                raise LedgerError("ambiguity records must share one non-empty assertion_key")
            if confirmed.authority != "user_explicit" or confirmed.assertion_key not in keys:
                raise LedgerError("confirmed record must be user_explicit with the same assertion_key")
            observations = self.observations()
            confirmation_sources = [observations.get(item) for item in confirmed.source_episode_ids]
            if not any(item and item.get("source_type") == "user_confirmation" for item in confirmation_sources):
                raise LedgerError("resolution requires a source episode with source_type=user_confirmation")
            if confirmed.id in records:
                raise LedgerError(f"confirmed record id already exists: {confirmed.id}")
            confirmed = replace(confirmed, supersedes=tuple(sorted(set(confirmed.supersedes) | set(ids))))
            confirmed.validate()
            payload = confirmed.as_dict()
            episode = {
                "schema_version": "salience_episode.v1",
                "episode_id": f"ep-{uuid.uuid4().hex}",
                "event": "user_ambiguity_resolution",
                "superseded_ids": list(ids),
                "record": payload,
                "record_sha256": _sha256_bytes(_canonical_json(payload).encode("utf-8")),
                "recorded_at": utc_now(),
            }
            self._append_episode(episode)
            return str(episode["episode_id"])

    def _read_journal(self) -> JournalSnapshot:
        """读一次 events 文件，返回 records / episode_ids / observations 同源的快照。

        调用方若需要多个投影（审计 + 发布），必须共用同一个快照对象，
        不得在中间再次调用 records()/episode_ids()/observations() 去偷读实时文件。

        2026-10-22 加锁：_append_episode 用文本模式 write 追加，一条长记录
        可能分多次落盘。读者若在写者写到一半时 read_bytes，会拿到半行，
        _parse_journal 随后按 JSONDecodeError 抛错——表现为「读库偶发失败」。
        与写者共用同一把写锁后，读到的一定是完整行。锁可重入，
        append() 内部调用 records() 不会死锁。
        """
        with self._write_lock():
            self.init()
            return self._parse_journal(self.events_path.read_bytes())

    def _parse_journal(self, raw: bytes) -> JournalSnapshot:
        """从一份字节解析出全部投影；解析规则与 records()/observations() 保持一致。"""
        latest: dict[str, MemoryRecord] = {}
        episode_ids: set[str] = set()
        observations: dict[str, dict[str, Any]] = {}
        captured_at = parse_timestamp(utc_now())
        # 必须按物理行分隔（只认 \n），不能用 str.splitlines()：
        # splitlines() 还会在 U+0085/U+2028/U+2029 等 Unicode 行分隔符处切分，
        # 而 _canonical_json(ensure_ascii=False) 会把它们原样写进 JSON 字符串内部，
        # 那样会把一条合法记录劈成两半。_append_episode 用 newline="\n" 写入，
        # 因此文件里只可能以 \n 分行，\r 仅可能来自外部写入，故仅剥离行尾 \r。
        for line_number, raw_line in enumerate(raw.decode("utf-8").split("\n"), 1):
            raw_line = raw_line.rstrip("\r")
            if not raw_line.strip():
                continue
            try:
                episode = json.loads(raw_line)
                episode_id = str(episode["episode_id"])
                episode_ids.add(episode_id)
                if episode.get("event") == "observation":
                    expected_content = _sha256_bytes(str(episode["content"]).encode("utf-8"))
                    if episode.get("content_sha256") != expected_content:
                        raise LedgerError(f"observation hash mismatch at line {line_number}")
                    observations[episode_id] = episode
                    continue
                if episode.get("event") == "user_ambiguity_resolution":
                    for old_id in episode["superseded_ids"]:
                        if old_id not in latest:
                            raise LedgerError(
                                f"resolution references unknown prior record {old_id} "
                                f"at line {line_number}"
                            )
                        latest[old_id] = replace(latest[old_id], status="superseded")
                record_data = episode["record"]
                expected = _sha256_bytes(_canonical_json(record_data).encode("utf-8"))
                if episode.get("record_sha256") != expected:
                    raise LedgerError(f"episode record hash mismatch at line {line_number}")
                record = MemoryRecord.from_dict(record_data)
            except (KeyError, ValueError, json.JSONDecodeError) as exc:
                raise LedgerError(f"invalid episode at line {line_number}: {exc}") from exc
            existing = latest.get(record.id)
            if existing is not None:
                old = existing.as_dict()
                new = record.as_dict()
                old_status, new_status = old.pop("status"), new.pop("status")
                if old != new:
                    raise LedgerError(
                        f"immutable record {record.id} was rewritten at line {line_number}"
                    )
                allowed = {
                    "active": {"resolved", "superseded", "rejected", "archived"},
                    "accepted": {"resolved", "superseded", "rejected", "archived"},
                }
                if new_status not in allowed.get(old_status, set()):
                    raise LedgerError(
                        f"invalid projected status transition for {record.id} at line {line_number}: "
                        f"{old_status} -> {new_status}"
                    )
            latest[record.id] = record
        return JournalSnapshot(
            raw=raw,
            source_sha256=_sha256_bytes(raw),
            records=latest,
            episode_ids=frozenset(episode_ids),
            observations=observations,
            captured_at=captured_at,
        )

    def records(self) -> dict[str, MemoryRecord]:
        with self._write_lock():
            self.init()
            latest: dict[str, MemoryRecord] = {}
            with self.events_path.open("r", encoding="utf-8") as handle:
                for line_number, raw in enumerate(handle, 1):
                    if not raw.strip():
                        continue
                    try:
                        episode = json.loads(raw)
                        if episode.get("event") == "observation":
                            expected_content = _sha256_bytes(str(episode["content"]).encode("utf-8"))
                            if episode.get("content_sha256") != expected_content:
                                raise LedgerError(f"observation hash mismatch at line {line_number}")
                            continue
                        if episode.get("event") == "user_ambiguity_resolution":
                            for old_id in episode["superseded_ids"]:
                                if old_id not in latest:
                                    raise LedgerError(
                                        f"resolution references unknown prior record {old_id} at line {line_number}"
                                    )
                                latest[old_id] = replace(latest[old_id], status="superseded")
                        record_data = episode["record"]
                        expected = _sha256_bytes(_canonical_json(record_data).encode("utf-8"))
                        if episode.get("record_sha256") != expected:
                            raise LedgerError(f"episode record hash mismatch at line {line_number}")
                        record = MemoryRecord.from_dict(record_data)
                    except (KeyError, ValueError, json.JSONDecodeError) as exc:
                        raise LedgerError(f"invalid episode at line {line_number}: {exc}") from exc
                    existing = latest.get(record.id)
                    if existing is not None:
                        old = existing.as_dict()
                        new = record.as_dict()
                        old_status, new_status = old.pop("status"), new.pop("status")
                        if old != new:
                            raise LedgerError(
                                f"immutable record {record.id} was rewritten at line {line_number}"
                            )
                        allowed = {
                            "active": {"resolved", "superseded", "rejected", "archived"},
                            "accepted": {"resolved", "superseded", "rejected", "archived"},
                        }
                        if new_status not in allowed.get(old_status, set()):
                            raise LedgerError(
                                f"invalid projected status transition for {record.id} at line {line_number}: "
                                f"{old_status} -> {new_status}"
                            )
                    latest[record.id] = record
            return latest

    def audit(
        self, *, completion: bool = False, snapshot: JournalSnapshot | None = None
    ) -> list[str]:
        snap = snapshot if snapshot is not None else self._read_journal()
        records = snap.records
        issues: list[str] = []
        now = snap.captured_at
        active = {
            key: value
            for key, value in records.items()
            if value.status in ACTIVE_STATUSES and self._is_effective(value, now)
        }

        by_assertion: dict[str, list[MemoryRecord]] = {}
        for record in active.values():
            if record.assertion_key:
                by_assertion.setdefault(record.assertion_key, []).append(record)
        for key, group in by_assertion.items():
            values = {_canonical_json(item.value) for item in group}
            if len(values) > 1:
                ids = ", ".join(sorted(item.id for item in group))
                user_records = [item for item in group if item.authority == "user_explicit"]
                user_values = {_canonical_json(item.value) for item in user_records}
                if len(user_records) >= 2 and len(user_values) > 1:
                    issues.append(f"USER_CONFIRMATION_REQUIRED assertion {key}: {ids}")
                elif user_records:
                    issues.append(f"lower-authority record conflicts with explicit user meaning {key}: {ids}")
                else:
                    issues.append(f"unresolved assertion conflict {key}: {ids}")

        ambiguity_pairs: set[tuple[str, str]] = set()
        for record in active.values():
            if record.authority != "user_explicit":
                continue
            for target_id in record.conflicts_with:
                target = active.get(target_id)
                if target and target.authority == "user_explicit":
                    ambiguity_pairs.add(tuple(sorted((record.id, target.id))))
        for left, right in sorted(ambiguity_pairs):
            issues.append(f"USER_CONFIRMATION_REQUIRED explicit ambiguity: {left}, {right}")

        current_tasks = [item for item in active.values() if item.role == "current_task"]
        if len(current_tasks) > 1:
            issues.append("multiple active current_task records")

        known_episodes = snap.episode_ids
        for record in active.values():
            for target in (*record.supersedes, *record.conflicts_with):
                if target not in records:
                    issues.append(f"{record.id} references missing record {target}")
            for episode_id in record.source_episode_ids:
                if episode_id not in known_episodes:
                    issues.append(f"{record.id} references missing episode {episode_id}")

        rejections = {
            record.assertion_key: record
            for record in active.values()
            if record.role == "permanent_rejection" and record.assertion_key
        }
        for record in active.values():
            rejected = rejections.get(record.assertion_key or "")
            if rejected and record.id != rejected.id and record.role == "engineering_proposal":
                issues.append(
                    f"proposal {record.id} revives permanent rejection {rejected.id} without resolution"
                )

        if completion:
            for record in active.values():
                if record.blocks_completion:
                    issues.append(f"completion blocked by {record.id}: {record.title}")
        core_size = len(self._render_core(active.values()))
        if core_size > MAX_CORE_CHARACTERS:
            issues.append(
                f"core memory budget exceeded: {core_size} > {MAX_CORE_CHARACTERS} characters"
            )
        return sorted(set(issues))

    @staticmethod
    def _is_effective(record: MemoryRecord, at) -> bool:
        if record.valid_from and parse_timestamp(record.valid_from) > at:
            return False
        if record.valid_to and parse_timestamp(record.valid_to) < at:
            return False
        return True

    def episode_ids(self) -> set[str]:
        with self._write_lock():
            self.init()
            ids: set[str] = set()
            with self.events_path.open("r", encoding="utf-8") as handle:
                for raw in handle:
                    if raw.strip():
                        ids.add(str(json.loads(raw)["episode_id"]))
            return ids

    def observations(self) -> dict[str, dict[str, Any]]:
        with self._write_lock():
            self.init()
            result: dict[str, dict[str, Any]] = {}
            with self.events_path.open("r", encoding="utf-8") as handle:
                for line_number, raw in enumerate(handle, 1):
                    if not raw.strip():
                        continue
                    episode = json.loads(raw)
                    if episode.get("event") != "observation":
                        continue
                    expected = _sha256_bytes(str(episode["content"]).encode("utf-8"))
                    if episode.get("content_sha256") != expected:
                        raise LedgerError(f"observation hash mismatch at line {line_number}")
                    result[str(episode["episode_id"])] = episode
            return result

    def clarification_packets(self) -> list[dict[str, Any]]:
        with self._write_lock():
            """Return both user wordings and sources; never choose the latest statement."""
            records = self.records()
            observations = self.observations()
            active = [
                item for item in records.values()
                if item.status in ACTIVE_STATUSES and item.authority == "user_explicit"
            ]
            groups: dict[str, list[MemoryRecord]] = {}
            for item in active:
                if item.assertion_key:
                    groups.setdefault(item.assertion_key, []).append(item)
            packets: list[dict[str, Any]] = []
            for key, group in sorted(groups.items()):
                values = {_canonical_json(item.value) for item in group}
                explicit_links = any(
                    target in {candidate.id for candidate in group}
                    for item in group for target in item.conflicts_with
                )
                if len(values) <= 1 and not explicit_links:
                    continue
                statements = []
                for item in sorted(group, key=lambda value: (value.known_at, value.id)):
                    statements.append({
                        "record_id": item.id,
                        "text": item.text,
                        "value": item.value,
                        "known_at": item.known_at,
                        "sources": [
                            {
                                "episode_id": source_id,
                                "content": observations.get(source_id, {}).get("content"),
                                "source_ref": observations.get(source_id, {}).get("source_ref"),
                            }
                            for source_id in item.source_episode_ids
                        ],
                    })
                packets.append({
                    "assertion_key": key,
                    "status": "USER_CONFIRMATION_REQUIRED",
                    "statements": statements,
                    "allowed_resolution": ["supersede", "scope_split", "withdraw_both"],
                })
            return packets

    def build(self) -> dict[str, Any]:
        """审计并发布一代不可变快照。

        2026-10-22 加锁：原先「target.exists() 判空 → target.mkdir」之间没有保护，
        两个进程对同一 source 并发 build 会算出同一个 generation_id，
        然后同时往同一目录写 CORE_MEMORY.md / memory.sqlite，内容互相覆盖；
        后到的进程还可能读到尚未写完的 manifest.json 而抛 FileNotFoundError。
        整段持写锁后，检查-创建-写文件-切指针成为一个原子段。
        持锁时间包含一次 sqlite 写入，但 build 是低频操作，可以接受。
        """
        with self._write_lock():
            snap = self._read_journal()
            issues = self.audit(snapshot=snap)
            if issues:
                raise LedgerError("build refused:\n- " + "\n- ".join(issues))
            records = snap.records
            source_hash = snap.source_sha256
            generation_id = f"gen-{utc_now().replace(':', '').replace('-', '')}-{source_hash[:12]}"
            target = self.generations / generation_id
            if target.exists():
                return self._read_json(target / "manifest.json")
            target.mkdir(parents=True)

            now = snap.captured_at
            effective_records = [item for item in records.values() if self._is_effective(item, now)]
            core_text, rendered_ids = self._render_core_with_ids(effective_records)
            # 硬保证（codex Q4）：expected 从原始有效输入独立求，rendered_ids
            # 由真实发出的记录片段收集。不得从正文抓 ``id=``，也不得共享候选
            # 构造函数自证通过；否则「append+build+doctor 全绿却漏必读」会复发。
            expected = self._recovery_expected_ids(records.values(), now)
            missing = expected - rendered_ids
            if missing:
                raise LedgerError(
                    "recovery visibility violation: records marked core/must_read "
                    "were not rendered into CORE_MEMORY.md: " + ", ".join(sorted(missing))
                )
            unexpected = rendered_ids - expected
            if unexpected:
                raise LedgerError(
                    "recovery visibility violation: unexpected records were rendered "
                    "into CORE_MEMORY.md: " + ", ".join(sorted(unexpected))
                )
            (target / "CORE_MEMORY.md").write_text(core_text, encoding="utf-8", newline="\n")
            self._write_sqlite(target / "memory.sqlite", effective_records)
            manifest = {
                "schema_version": "salience_generation.v1",
                "generation_id": generation_id,
                "built_at": utc_now(),
                "source_sha256": source_hash,
                "record_count": len(records),
                "files": {
                    "CORE_MEMORY.md": _sha256_file(target / "CORE_MEMORY.md"),
                    "memory.sqlite": _sha256_file(target / "memory.sqlite"),
                },
                # 发布态的「实际恢复视图」精确身份。memory.sqlite 保存的是全部
                # effective records（含不进 core 的 working），不可冒充此集合。
                # 该字段随 manifest 一起被 CURRENT.json 的 manifest_sha256 保护。
                "recovery": {
                    "schema_version": "recovery_visible_ids.v1",
                    "visible_record_ids": sorted(rendered_ids),
                    "core_sha256": _sha256_file(target / "CORE_MEMORY.md"),
                    "core_characters": len(core_text),
                },
            }
            self._write_json_atomic(target / "manifest.json", manifest)
            pointer = {
                "schema_version": "salience_pointer.v1",
                "generation_id": generation_id,
                "generation_path": str(target.relative_to(self.root)).replace("\\", "/"),
                "manifest_sha256": _sha256_file(target / "manifest.json"),
            }
            self._write_json_atomic(self.current_path, pointer)
            return manifest

    def verify_current(self) -> dict[str, Any]:
        if not self.current_path.exists():
            raise LedgerError("CURRENT.json is missing; run build")
        pointer = self._read_json(self.current_path)
        target = self.root / pointer["generation_path"]
        manifest_path = target / "manifest.json"
        if _sha256_file(manifest_path) != pointer["manifest_sha256"]:
            raise LedgerError("current manifest hash mismatch")
        manifest = self._read_json(manifest_path)
        if manifest["source_sha256"] != _sha256_file(self.events_path):
            raise LedgerError("current generation is stale")
        for name, expected in manifest["files"].items():
            if _sha256_file(target / name) != expected:
                raise LedgerError(f"generation file hash mismatch: {name}")
        return pointer

    def published_visibility_state(self, at=None) -> dict[str, Any]:
        """**一次捕获**并返回同一份已验证的发布视图（codex B2）。

        消费者（recovery_context / receipt / 项目入口 / hook）必须消费这份视图里的
        generation 与正文，不能各取旧 pointer、检查再取新 pointer——否则会
        「验证 P1、读取 P0」或「主体 P0、末读事实 P1」的混代。

        视图内绑定：generation_id/path、manifest 与 source SHA、CORE_MEMORY.md 的
        正文与原字节 SHA、manifest 的实际恢复可见集合、所用时间、以及读取前后的
        events SHA。若读取期间事件链变化，标 DRIFT 让调用方拒绝。
        """
        at = at if at is not None else parse_timestamp(utc_now())
        pointer = self.verify_current()
        gen = self.root / pointer["generation_path"]
        manifest = self._read_json(gen / "manifest.json")
        core_bytes = (gen / "CORE_MEMORY.md").read_bytes()
        core_sha = hashlib.sha256(core_bytes).hexdigest()
        events_before = _sha256_file(self.events_path)
        records = self.records().values()
        events_after = _sha256_file(self.events_path)

        base = {
            "generation_id": pointer["generation_id"],
            "generation_path": pointer["generation_path"],
            "manifest_sha256": pointer["manifest_sha256"],
            "source_sha256": manifest.get("source_sha256", ""),
            "core_sha256": core_sha,
            "core_text": core_bytes.decode("utf-8"),
            "manifest": manifest,
            "expected_ids": [],
            "published_ids": [],
            "visible_ids": [],
            "stale_ids": [],
            "missing_ids": [],
        }
        if events_before != events_after or events_after != base["source_sha256"]:
            base.update({
                "state": "DRIFT",
                "reason": "events chain changed while capturing published view; rebuild",
            })
            return base

        recovery = manifest.get("recovery")
        if not (
            isinstance(recovery, dict)
            and recovery.get("schema_version") == "recovery_visible_ids.v1"
            and isinstance(recovery.get("visible_record_ids"), list)
        ):
            base.update({
                "state": "METADATA_MISSING",
                "reason": "published generation lacks recovery visibility metadata; rebuild",
            })
            return base
        published = set(recovery["visible_record_ids"])
        expected = self._recovery_expected_ids(records, at)
        stale = sorted(published - expected)
        missing = sorted(expected - published)
        consistent = not (stale or missing)
        base.update({
            "state": "CONSISTENT" if consistent else "STALE",
            "expected_ids": sorted(expected),
            "published_ids": sorted(published),
            "visible_ids": sorted(published),
            "stale_ids": stale,
            "missing_ids": missing,
            "reason": (
                "published recovery view matches current visibility"
                if consistent else
                "published snapshot no longer satisfies current recovery contract: "
                f"stale={stale} missing={missing}; rebuild required"
            ),
        })
        return base

    def assert_published_visibility(self, at=None) -> dict[str, Any]:
        """恢复路径的 fail-closed 入口：返回同一份已验证视图，不另读新代。"""
        view = self.published_visibility_state(at=at)
        if view["state"] != "CONSISTENT":
            raise RecoveryVisibilityError(view)
        return view

    def recovery_receipt(self, record_id: str, at=None) -> dict[str, Any]:
        """写入收据：区分「已保存 / 已发布到哪一代 / 是否在恢复视图中」。

        append 成功不等于 build 成功，更不等于最新已发布代包含该记录。
        2026-11-07 诊断：此前 cli add 只打印 episode id，调用方无法知道
        记录究竟会不会出现在下次恢复的 context 里，于是把「写进去了」
        误当成「换模型能读到」。

        2026-11-08 / codex Q4-R5：
        - 资格判断与 build 共用 status / 时间有效性 / core|must_read 条件；
          ``_is_effective`` 只管时间，不能漏 status 与 salience。
        - 发布态身份读同一代 manifest 的「实际恢复视图」精确 ID 清单，
          不得用 ``memory.sqlite`` 的全量 effective records 冒充，也不得
          回退 ``f"id={id}" in core`` 子串匹配（会被 foo-long 误判）。
        - 旧代缺可见元数据时标「元数据不足」并提示重建，不猜测。
        - ``build_required`` 区分「需刷新代次」「本来不在视图」「尚未生效」，
          不暗示所有不可见都能靠 build 出现。
        """
        rec = self.records().get(record_id)
        if rec is None:
            return {"record_id": record_id, "saved": False, "error": "record not found"}

        now = at if at is not None else parse_timestamp(utc_now())
        status_ok = rec.status in ACTIVE_STATUSES
        time_ok = self._is_effective(rec, now)
        marked = rec.salience == "core" or rec.must_read
        will_render = status_ok and time_ok and marked

        if not status_ok:
            visibility_reason = "inactive_or_archived"
        elif rec.valid_from and parse_timestamp(rec.valid_from) > now:
            visibility_reason = "not_yet_effective"
        elif rec.valid_to and parse_timestamp(rec.valid_to) < now:
            visibility_reason = "expired"
        elif not marked:
            visibility_reason = "not_marked_core_or_must_read"
        else:
            visibility_reason = "in_recovery_view"

        # B2：只消费**同一份已验证发布视图**，不另取 pointer / 另读 manifest。
        published_generation: str | None = None
        published_contains: bool | None = None
        metadata_state = "unavailable_stale_generation"
        generation_state = "current"
        stale_reason = ""
        published_visibility = "UNAVAILABLE"
        visibility_reason_detail = ""
        try:
            view = self.published_visibility_state(at=now)
            published_generation = view.get("generation_id")
            published_visibility = view["state"]
            visibility_reason_detail = view["reason"]
            if view["state"] == "METADATA_MISSING":
                metadata_state = "missing_metadata"
            elif view["state"] == "DRIFT":
                generation_state = "stale_or_missing"
                stale_reason = view["reason"]
            else:
                metadata_state = "ok"
                published_contains = record_id in set(view["visible_ids"])
        except LedgerError as exc:
            generation_state = "stale_or_missing"
            stale_reason = str(exc)
            published_visibility = "UNAVAILABLE"
            visibility_reason_detail = str(exc)

        if generation_state != "current":
            build_required = True
            build_reason = "published generation is stale or missing; rebuild the snapshot"
            if not will_render:
                build_reason += " (this record is still not eligible: %s)" % visibility_reason
        elif metadata_state != "ok":
            build_required = True
            build_reason = "published generation lacks recovery visibility metadata; rebuild"
        elif published_visibility != "CONSISTENT":
            # 到期（published-expected）与未来激活（expected-published）两个方向
            # 都要求重发布；不是「存储坏了」，而是此刻快照不满足恢复契约。
            build_required = True
            build_reason = visibility_reason_detail
        elif will_render and published_contains is False:
            build_required = True
            build_reason = "record is eligible but absent from the published recovery view"
        elif will_render:
            build_required = False
            build_reason = "record is present in the current published recovery view"
        else:
            build_required = False
            build_reason = (
                "record is not eligible for the recovery view (%s); "
                "rebuild will not promote it" % visibility_reason
            )

        return {
            "record_id": record_id,
            "saved": True,
            "status": rec.status,
            "salience": rec.salience,
            "role": rec.role,
            "must_read": rec.must_read,
            "will_render_in_recovery": will_render,
            "visibility_reason": visibility_reason,
            "published_generation": published_generation,
            "published_generation_contains_record": published_contains,
            "visibility_metadata_state": metadata_state,
            "published_visibility_state": published_visibility,
            "published_visibility_reason": visibility_reason_detail,
            "generation_state": generation_state,
            "generation_state_reason": stale_reason,
            "build_required": build_required,
            "build_required_reason": build_reason,
        }

    def recovery_context(self, query: str = "", *, limit: int = 12, at=None) -> str:
        # B2：验证与读取绑定同一份视图。不得先存 P0 pointer、验证 P1、再按 P0 读正文。
        view = self.assert_published_visibility(at=at)
        core = view["core_text"]
        if query.strip():
            results = self._search_generation(view["generation_path"], query, limit=limit)
            if results:
                lines = [core.rstrip(), "", "# Relevant working/archive memory", ""]
                for item in results:
                    lines.append(f"- [{item['id']}] {item['title']}: {item['text']}")
                return "\n".join(lines) + "\n"
        return core

    def search(self, query: str, *, limit: int = 12) -> list[dict[str, Any]]:
        pointer = self.verify_current()
        return self._search_generation(pointer["generation_path"], query, limit=limit)

    def _search_generation(
        self, generation_path: str, query: str, *, limit: int
    ) -> list[dict[str, Any]]:
        db_path = self.root / generation_path / "memory.sqlite"
        terms = [term.lower() for term in re.findall(r"[\w-]+", query, flags=re.UNICODE)]
        conn = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM memories WHERE status IN ('active','accepted')").fetchall()
        finally:
            conn.close()
        scored: list[tuple[int, sqlite3.Row]] = []
        for row in rows:
            haystack = " ".join(str(row[key] or "") for key in ("title", "text", "tags")).lower()
            matches = sum(term in haystack for term in terms)
            if not matches:
                continue
            score = matches * 1000 + int(row["importance"]) * 10 + AUTHORITY_WEIGHT[row["authority"]]
            if row["salience"] == "working":
                score += 100
            scored.append((score, row))
        scored.sort(key=lambda item: (-item[0], item[1]["id"]))
        return [dict(row) for _, row in scored[:limit]]

    def _render_core(self, records: Iterable[MemoryRecord]) -> str:
        """外部 API 保持返回 str；结构化身份由内部 helper 提供。"""
        return self._render_core_with_ids(records)[0]

    def _render_core_with_ids(
        self, records: Iterable[MemoryRecord]
    ) -> tuple[str, set[str]]:
        """渲染恢复正文，并返回**实际输出**的记录 id 集合。

        2026-11-08 / codex Q4：build 的可见性强校验不得从正文用正则抓 ``id=``
        —— 审核正文经常引用别的记录 id，会让未渲染记录误过（反例：anchor 正文
        含 ``See id=required for details``）。``rendered_ids`` 只在真正写出一条
        完整记录片段时收集，供 build 做结构化差集，而不是从已渲染文本反推。
        """
        active = [
            record
            for record in records
            if record.status in ACTIVE_STATUSES and (record.salience == "core" or record.must_read)
        ]
        role_index = {role: index for index, role in enumerate(CORE_ORDER)}
        active.sort(
            key=lambda item: (
                role_index.get(item.role, len(CORE_ORDER)),
                -AUTHORITY_WEIGHT[item.authority],
                -item.importance,
                item.id,
            )
        )
        rendered_ids: set[str] = set()
        lines = [
            "# Salience Ledger Core Memory",
            "",
            "> Deterministic recovery context. Read every section before acting.",
            "> Search summaries are navigation aids and never override these records.",
            "",
        ]
        for role in CORE_ORDER:
            group = [item for item in active if item.role == role]
            if not group:
                continue
            lines.extend([f"## {role.upper()}", ""])
            for item in group:
                lines.extend(self._render_record_lines(item))
                rendered_ids.add(item.id)
            lines.append("")

        # 显式 must_read 的记录必须真实出现在恢复输出里。
        # 旧实现把 must_read 纳入 active 候选，却只遍历 CORE_ORDER 输出，
        # 导致 salience=working + role=note/evidence/source + must_read=True
        # 可以 append/build/audit 全绿却静默漏出 context（2026-11-07 P1）。
        extra = [
            item
            for item in active
            if item.must_read and item.role not in CORE_ORDER
        ]
        if extra:
            lines.extend(["## MUST_READ", ""])
            for item in extra:
                lines.extend(self._render_record_lines(item))
                rendered_ids.add(item.id)
            lines.append("")

        return "\n".join(lines).rstrip() + "\n", rendered_ids

    @staticmethod
    def _render_record_lines(item: MemoryRecord) -> list[str]:
        metadata = f"authority={item.authority}; status={item.status}; id={item.id}"
        lines = [f"- **{item.title}** ({metadata})", f"  {item.text}"]
        if item.rationale:
            lines.append(f"  Rationale: {item.rationale}")
        if item.rejection_reason:
            lines.append(f"  Rejection reason: {item.rejection_reason}")
        if item.blocks_completion:
            lines.append("  Completion gate: BLOCKED until this record is resolved.")
        return lines

    @staticmethod
    def _recovery_expected_ids(records: Iterable[MemoryRecord], at) -> set[str]:
        """独立求「应可见」集合，不与渲染共用候选构造函数。

        codex Q4：只共享候选函数来构造 expected 与 present 会自证通过。
        这里从**原始有效输入**按 status / 时间有效性 / core|must_read 独立过滤；
        rendered_ids 则来自渲染时实际发出的记录片段。两者差集才能 fail-closed。
        """
        return {
            item.id
            for item in records
            if item.status in ACTIVE_STATUSES
            and Ledger._is_effective(item, at)
            and (item.salience == "core" or item.must_read)
        }

    @staticmethod
    def _write_sqlite(path: Path, records: Iterable[MemoryRecord]) -> None:
        conn = sqlite3.connect(path)
        try:
            conn.executescript(
                """
                PRAGMA journal_mode=DELETE;
                CREATE TABLE memories (
                  id TEXT PRIMARY KEY, title TEXT NOT NULL, text TEXT NOT NULL,
                  memory_type TEXT NOT NULL, role TEXT NOT NULL, authority TEXT NOT NULL,
                  salience TEXT NOT NULL, status TEXT NOT NULL, importance INTEGER NOT NULL,
                  confidence REAL NOT NULL, assertion_key TEXT, value_json TEXT,
                  rationale TEXT NOT NULL, rejection_reason TEXT NOT NULL,
                  known_at TEXT NOT NULL, tags TEXT NOT NULL
                );
                """
            )
            for record in sorted(records, key=lambda item: item.id):
                conn.execute(
                    "INSERT INTO memories VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        record.id, record.title, record.text, record.memory_type, record.role,
                        record.authority, record.salience, record.status, record.importance,
                        record.confidence, record.assertion_key, _canonical_json(record.value),
                        record.rationale, record.rejection_reason, record.known_at,
                        " ".join(record.tags),
                    ),
                )
            conn.commit()
        finally:
            conn.close()

    @staticmethod
    def _read_json(path: Path) -> dict[str, Any]:
        return json.loads(path.read_text(encoding="utf-8"))

    @staticmethod
    def _write_json_atomic(path: Path, value: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
                handle.write(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
