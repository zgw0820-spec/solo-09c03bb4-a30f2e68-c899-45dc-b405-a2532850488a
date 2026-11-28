"""批量装箱单元测试：顺序装完整组、共享目标去重、字节计量与超限语义。"""

from __future__ import annotations

import json

import pytest

from app.batching import (
    BatchOversizeError,
    SessionRegistry,
    BatchSessionExpired,
    measure_bytes,
    pack_batch,
)
from app.store import Snapshot, Target, InspectionGroup


def make_snapshot(
    version: str = "..2026-v1",
    *,
    groups: dict[str, InspectionGroup] | None = None,
    targets: dict[str, Target] | None = None,
    content_hash: str = "hash-1",
) -> Snapshot:
    if groups is None:
        groups = {
            "g-a": InspectionGroup("g-a", ("t1", "t2")),
            "g-b": InspectionGroup("g-b", ("t2", "t3")),
            "g-c": InspectionGroup("g-c", ("t1",)),
        }
    if targets is None:
        targets = {
            "t1": Target("t1", "10.0.0.1:80", 1.5),
            "t2": Target("t2", "10.0.0.2:80", 2.0),
            "t3": Target("t3", "10.0.0.3:80", 3.0),
        }
    return Snapshot(
        version=version, groups=groups, targets=targets, content_hash=content_hash
    )


def test_pack_all_groups_when_budget_generous() -> None:
    snapshot = make_snapshot()
    result = pack_batch(snapshot, ("g-a", "g-b", "g-c"), 0, 10_000)
    assert result.done is True
    assert [g["group"] for g in result.groups] == ["g-a", "g-b", "g-c"]
    # 组内目标 ID 顺序保留
    assert result.groups[0]["target_ids"] == ["t1", "t2"]
    assert result.groups[1]["target_ids"] == ["t2", "t3"]
    # 共享目标按 ID 只输出一份，且按首次出现顺序
    assert list(result.targets) == ["t1", "t2", "t3"]
    assert result.next_index == 3


def test_pack_as_many_complete_groups_as_fit() -> None:
    snapshot = make_snapshot()
    # g-a 单组 235 字节；再加 g-b 需 351。取 300 恰好只装得下第一组。
    first = pack_batch(snapshot, ("g-a", "g-b", "g-c"), 0, 300)
    # 上限只够装前若干完整组；绝不会出现半组
    assert first.done is False
    packed = len(first.groups)
    assert packed == 1
    assert [g["group"] for g in first.groups] == ["g-a", "g-b", "g-c"][:packed]
    assert first.payload_bytes <= 300

    # 续取从下一组开始，最终能取完全部组
    second = pack_batch(snapshot, ("g-a", "g-b", "g-c"), first.next_index, 10_000)
    assert [g["group"] for g in second.groups] == ["g-a", "g-b", "g-c"][packed:]
    assert second.done is True

    # 两批拼起来覆盖全部组且不重不漏
    seen = [g["group"] for g in first.groups] + [g["group"] for g in second.groups]
    assert seen == ["g-a", "g-b", "g-c"]


def test_shared_target_emitted_once_even_when_referenced_by_many_groups() -> None:
    snapshot = make_snapshot()
    result = pack_batch(snapshot, ("g-a", "g-b"), 0, 10_000)
    # t2 同时被 g-a、g-b 引用，顶层只出现一次
    assert sum(1 for tid in result.targets if tid == "t2") == 1
    # 逐组重复输出的字节数应明显更大（验证去重确实省字节）
    duplicated = {
        "version": snapshot.version,
        "groups": [
            {"group": g.name, "targets": [
                {"id": tid,
                 "address": snapshot.targets[tid].address,
                 "timeout_seconds": snapshot.targets[tid].timeout_seconds}
                for tid in g.target_ids
            ]}
            for g in (snapshot.groups["g-a"], snapshot.groups["g-b"])
        ],
    }
    assert measure_bytes(duplicated) > result.payload_bytes


def test_payload_bytes_match_actual_utf8_json_body() -> None:
    snapshot = make_snapshot()
    result = pack_batch(snapshot, ("g-a", "g-b"), 0, 10_000)
    expected_payload = {
        "version": result.version,
        "groups": result.groups,
        "targets": result.targets,
    }
    # 与 FastAPI/Pydantic 响应一致：ensure_ascii=False、紧凑分隔符
    actual = len(
        json.dumps(
            expected_payload, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    )
    assert result.payload_bytes == actual


def test_first_group_oversize_raises_and_keeps_position() -> None:
    snapshot = make_snapshot()
    with pytest.raises(BatchOversizeError) as exc_info:
        pack_batch(snapshot, ("g-a", "g-b"), 0, 10)
    err = exc_info.value
    assert err.group == "g-a"
    assert err.required_bytes > 10
    assert err.limit_bytes == 10

    # 调高上限后从原处（start_index=0）即可装入
    retried = pack_batch(snapshot, ("g-a", "g-b"), 0, 10_000)
    assert retried.groups[0]["group"] == "g-a"


def test_pack_from_middle_index_resumes_in_place() -> None:
    snapshot = make_snapshot()
    result = pack_batch(snapshot, ("g-a", "g-b", "g-c"), 1, 10_000)
    assert [g["group"] for g in result.groups] == ["g-b", "g-c"]


def test_oversized_next_group_does_not_leak_its_targets() -> None:
    # g-a 引用 t1/t2；g-b 额外引入 t3。给一个装得下 g-a 但装不下 g-b 的
    # 上限，本批 targets 只能含 g-a 的目标，t3 不得泄漏进来。
    snapshot = make_snapshot()
    g_a_only = pack_batch(snapshot, ("g-a",), 0, 10_000).payload_bytes
    g_ab = pack_batch(snapshot, ("g-a", "g-b"), 0, 10_000).payload_bytes
    limit = g_a_only  # 恰好只够 g-a
    assert limit < g_ab

    result = pack_batch(snapshot, ("g-a", "g-b", "g-c"), 0, limit)
    assert [g["group"] for g in result.groups] == ["g-a"]
    assert set(result.targets) == {"t1", "t2"}
    assert "t3" not in result.targets
    assert result.done is False


def test_invalid_arguments_rejected() -> None:
    snapshot = make_snapshot()
    with pytest.raises(ValueError):
        pack_batch(snapshot, ("g-a",), 0, 0)
    with pytest.raises(ValueError):
        pack_batch(snapshot, ("g-a",), 5, 100)


def test_session_registry_lifecycle_and_expiry() -> None:
    snapshot = make_snapshot()
    registry = SessionRegistry(ttl_seconds=10.0)
    session = registry.create(("g-a", "g-b"), 0, snapshot)
    assert len(session.session_id) == 36

    fetched = registry.get(session.session_id)
    assert fetched.group_names == ("g-a", "g-b")
    assert fetched.version == snapshot.version
    assert fetched.content_hash == snapshot.content_hash

    advanced = registry.advance(fetched, 1)
    assert registry.get(session.session_id).next_index == 1
    assert advanced.session_id == session.session_id

    registry.drop(session.session_id)
    with pytest.raises(BatchSessionExpired):
        registry.get(session.session_id)


def test_expired_session_rejected() -> None:
    snapshot = make_snapshot()
    registry = SessionRegistry(ttl_seconds=-1.0)  # 立即过期
    session = registry.create(("g-a",), 0, snapshot)
    with pytest.raises(BatchSessionExpired):
        registry.get(session.session_id)


def test_unicode_content_counted_as_utf8_bytes() -> None:
    # 中文地址每个字符 UTF-8 占 3 字节，验证按字节而非字符计数
    targets = {"t1": Target("t1", "数据库-北京:3306", 2.0)}
    groups = {"g-a": InspectionGroup("g-a", ("t1",))}
    snapshot = make_snapshot(groups=groups, targets=targets)
    result = pack_batch(snapshot, ("g-a",), 0, 10_000)
    payload = {
        "version": result.version,
        "groups": result.groups,
        "targets": result.targets,
    }
    assert result.payload_bytes == len(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )
    assert result.payload_bytes > len(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    )
