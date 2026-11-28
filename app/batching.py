"""备份巡检多组任务的批量装箱与续取游标。

设计要点（对应需求）：

* 调用方按顺序提交要取的组名与每批成功响应的字节上限；装箱从调用方
  指定（首批）或游标记录（续取）的那份不可变快照取数，依次装入尽可能
  多的**完整组**，组内目标 ID 顺序保持配置中的顺序。
* 共享目标（被多个组引用、或在同组中只出现一次的目标）在顶层 ``targets``
  里按 ID 只输出一份地址/超时；组内只给目标 ID 列表，避免逐组重复传输
  同一目标的地址和超时。
* 字节数按**实际发送的 UTF-8 JSON 正文**计算：``json.dumps`` 使用与
  FastAPI/Pydantic 响应完全一致的参数（``ensure_ascii=False``、紧凑
  分隔符）后再按 UTF-8 编码取长度。
* 连本批第一组都装不进上限时抛 :class:`BatchOversizeError`，带上组名与
  所需字节数；调用方调高上限后用同一游标即可从原处续取（会话起点不动）。
* 续取游标是定长不透明串，背后的会话记录首批组名单、下一组下标、首批
  快照版本号与内容哈希。现行配置的版本号或内容与首批不同时，由 API 层
  判定冲突并要求从头取；重读失败时现行快照不会变化，因此续取仍可用。
"""

from __future__ import annotations

import json
import secrets
import threading
import time
from dataclasses import dataclass
from typing import Any

from .store import Snapshot

# 与 FastAPI 的 JSONResponse / Pydantic model_dump_json 保持一致的序列化
# 参数：紧凑分隔符（无多余空格）、不转义非 ASCII，保证“按实际发送的
# UTF-8 JSON 正文计字节”与线上响应字节数相同。
_JSON_KWARGS: dict[str, Any] = {
    "ensure_ascii": False,
    "separators": (",", ":"),
}

# 游标定宽：会话 id 长度固定，装箱过程中正文长度不会因游标长短而抖动。
_SESSION_ID_BYTES = 18
_SESSION_ID_LENGTH = _SESSION_ID_BYTES * 2  # 十六进制字符数
_SESSION_TTL_SECONDS = 3600.0


class BatchOversizeError(Exception):
    """本批第一组（完整组）就超过调用方给的字节上限。"""

    def __init__(self, group: str, required_bytes: int, limit_bytes: int) -> None:
        super().__init__(
            f"巡检组 {group} 完整响应至少需要 {required_bytes} 字节，"
            f"超过本批上限 {limit_bytes} 字节；请调高 max_bytes 后用同一游标续取"
        )
        self.group = group
        self.required_bytes = required_bytes
        self.limit_bytes = limit_bytes


class BatchSessionExpired(Exception):
    """游标未知、形态非法或会话已过期。"""


@dataclass(frozen=True)
class BatchResult:
    """一次装箱的结果（响应数据 + 续取信息）。"""

    version: str
    groups: list[dict[str, Any]]
    targets: dict[str, dict[str, Any]]
    next_index: int
    total_groups: int
    payload_bytes: int
    body_bytes: int
    done: bool


@dataclass(frozen=True)
class CursorSession:
    """一个续取游标的服务端会话记录。"""

    session_id: str
    group_names: tuple[str, ...]
    next_index: int
    version: str
    content_hash: str
    created_at: float


class SessionRegistry:
    """线程安全的游标会话表（单实例内存态，带 TTL 懒清理）。"""

    def __init__(self, ttl_seconds: float = _SESSION_TTL_SECONDS) -> None:
        self._ttl = ttl_seconds
        self._lock = threading.Lock()
        self._sessions: dict[str, CursorSession] = {}

    def create(
        self, group_names: tuple[str, ...], next_index: int, snapshot: Snapshot
    ) -> CursorSession:
        session = CursorSession(
            session_id=secrets.token_hex(_SESSION_ID_BYTES),
            group_names=group_names,
            next_index=next_index,
            version=snapshot.version,
            content_hash=snapshot.content_hash,
            created_at=time.monotonic(),
        )
        with self._lock:
            self._purge_locked()
            self._sessions[session.session_id] = session
        return session

    def get(self, cursor: str) -> CursorSession:
        # 先做形态校验（定长十六进制），非法串不进字典查询。
        if len(cursor) != _SESSION_ID_LENGTH or any(
            ch not in "0123456789abcdef" for ch in cursor
        ):
            raise BatchSessionExpired(f"游标形态非法: {cursor!r}")
        with self._lock:
            self._purge_locked()
            session = self._sessions.get(cursor)
        if session is None:
            raise BatchSessionExpired(f"游标无效或已过期: {cursor!r}")
        return session

    def advance(self, session: CursorSession, next_index: int) -> CursorSession:
        """会话起点前移（同一名单、同一首批版本不变）。"""
        updated = CursorSession(
            session_id=session.session_id,
            group_names=session.group_names,
            next_index=next_index,
            version=session.version,
            content_hash=session.content_hash,
            created_at=session.created_at,
        )
        with self._lock:
            self._sessions[session.session_id] = updated
        return updated

    def drop(self, session_id: str) -> None:
        with self._lock:
            self._sessions.pop(session_id, None)

    def _purge_locked(self) -> None:
        now = time.monotonic()
        expired = [
            sid
            for sid, session in self._sessions.items()
            if now - session.created_at > self._ttl
        ]
        for sid in expired:
            self._sessions.pop(sid, None)


def _target_out(snapshot: Snapshot, target_id: str) -> dict[str, Any]:
    target = snapshot.targets[target_id]
    return {
        "id": target.id,
        "address": target.address,
        "timeout_seconds": target.timeout_seconds,
    }


def measure_bytes(payload: Any) -> int:
    """按实际发送的 UTF-8 JSON 正文计算字节数。"""
    return len(json.dumps(payload, **_JSON_KWARGS).encode("utf-8"))


def _measure_body_bytes(
    *,
    version: str,
    groups_out: list[dict[str, Any]],
    final_targets: dict[str, dict[str, Any]],
    payload_bytes: int,
    done: bool,
) -> int:
    """计算完整响应正文的字节数（含信封字段）。

    有两个自指/变长字段需要稳定处理：

    * ``body_bytes``：先以与 payload_bytes 等宽的占位数字构造正文测总宽，
      再回填实测值；位数变化时按新位数重测，直至宽度稳定。
    * ``next_cursor``：实际取值是 ``null``（4 字符）或 36 位定宽游标串，
      测量时统一用两者中较宽的 36 位占位串，保证返回的 ``body_bytes``
      不小于（且当游标存在时恰好等于）线上正文实际字节数。
    """
    cursor_placeholder = "0" * _SESSION_ID_LENGTH

    def build(body_bytes_value: Any, cursor_value: Any) -> dict[str, Any]:
        return {
            "version": version,
            "groups": groups_out,
            "targets": final_targets,
            "payload_bytes": payload_bytes,
            "body_bytes": body_bytes_value,
            "next_cursor": cursor_value,
            "done": done,
        }

    # 实际信封里的游标：done 时为 null，否则为定宽游标串。
    real_cursor = None if done else cursor_placeholder

    # 阶段一：用等宽占位数字把 body_bytes 的十进制位数稳定下来。
    width = len(str(payload_bytes))
    while True:
        measured = measure_bytes(build(int("9" * width), real_cursor))
        if len(str(measured)) == width:
            break
        width = len(str(measured))

    # 阶段二：位数固定后，body_bytes 是收缩映射的不动点——
    # 用实测值回填再测，直到值不再变化。
    body_bytes = measure_bytes(build(int("9" * width), real_cursor))
    while True:
        candidate = measure_bytes(build(body_bytes, real_cursor))
        if candidate == body_bytes:
            return body_bytes
        body_bytes = candidate


def pack_batch(
    snapshot: Snapshot,
    group_names: tuple[str, ...] | list[str],
    start_index: int,
    max_bytes: int,
) -> BatchResult:
    """从一份不可变快照顺序装箱尽可能多的完整组。

    ``group_names`` 为本次遍历使用的完整名单（首批名单，续取时由会话
    提供）；``start_index`` 为下一个待装组的下标。目标按首次出现顺序
    去重收集，组内目标 ID 顺序与配置一致。
    """
    if not 0 <= start_index <= len(group_names):
        raise ValueError(f"start_index 越界: {start_index} / {len(group_names)}")
    if max_bytes <= 0:
        raise ValueError("max_bytes 必须为正整数")

    groups_out: list[dict[str, Any]] = []
    # 去重保序：同一目标 ID 只输出一份地址/超时。
    target_order: list[str] = []
    targets_out: dict[str, dict[str, Any]] = {}

    index = start_index
    while index < len(group_names):
        name = group_names[index]
        group = snapshot.groups[name]

        # 先在候选集合上试探：只收集本批尚未出现过的目标，装不下就整体
        # 回滚，保证本批 targets 只含已装入组引用的目标。
        new_ids = [tid for tid in group.target_ids if tid not in targets_out]
        candidate_order = target_order + new_ids
        candidate_targets = dict(targets_out)
        for tid in new_ids:
            candidate_targets[tid] = _target_out(snapshot, tid)

        candidate_groups = groups_out + [
            {"group": group.name, "target_ids": list(group.target_ids)}
        ]
        # 数据载荷（不含定宽游标等信封字段）；游标长度固定，不参与装箱
        # 决策，响应里同时回报整份正文的实际字节数。
        payload = {
            "version": snapshot.version,
            "groups": candidate_groups,
            "targets": {tid: candidate_targets[tid] for tid in candidate_order},
        }
        candidate_bytes = measure_bytes(payload)

        if candidate_bytes > max_bytes:
            if not groups_out:
                # 连本批第一组都装不下：起点不动，调用方调高上限即可原处续取。
                raise BatchOversizeError(name, candidate_bytes, max_bytes)
            # 该组留给下一批；已收集的目标集合维持上一组成功后的状态。
            break

        groups_out = candidate_groups
        target_order = candidate_order
        targets_out = candidate_targets
        index += 1

    final_targets = {tid: targets_out[tid] for tid in target_order}
    final_payload = {
        "version": snapshot.version,
        "groups": groups_out,
        "targets": final_targets,
    }
    payload_bytes = measure_bytes(final_payload)
    done = index >= len(group_names)

    # 整份响应正文的实际字节数。body_bytes 自指，因此用定宽占位符迭代：
    # 先用一个足够宽的数字串占位算出总宽度，再回填真实值；若回填后位数
    # 变化（罕见的位数边界），按新位数再算一次直到稳定。
    body_bytes = _measure_body_bytes(
        version=snapshot.version,
        groups_out=groups_out,
        final_targets=final_targets,
        payload_bytes=payload_bytes,
        done=done,
    )

    return BatchResult(
        version=snapshot.version,
        groups=groups_out,
        targets=final_targets,
        next_index=index,
        total_groups=len(group_names),
        payload_bytes=payload_bytes,
        body_bytes=body_bytes,
        done=done,
    )
