"""批量取组 API 测试：共享目标、超限重试、游标续取、换卷冲突与重读失败。"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

# 三个组、四个目标，组间存在共享目标（t-mysql、t-redis 被多个组引用）。
GROUPS_V1 = {
    "groups": [
        {"name": "db-inspection", "target_ids": ["t-mysql", "t-pg"]},
        {"name": "cache-inspection", "target_ids": ["t-redis", "t-mysql"]},
        {"name": "edge-inspection", "target_ids": ["t-vpn", "t-redis"]},
    ]
}
TARGETS_V1 = {
    "targets": [
        {"id": "t-mysql", "address": "10.0.1.10:3306", "timeout_seconds": 3.0},
        {"id": "t-pg", "address": "10.0.1.20:5432", "timeout_seconds": 4.0},
        {"id": "t-redis", "address": "10.0.3.8:6379", "timeout_seconds": 1.5},
        {"id": "t-vpn", "address": "10.0.2.254:1194", "timeout_seconds": 5.0},
    ]
}
# 同版本号但内容变了（超时调整），用于验证 content_hash 冲突检测。
TARGETS_V1B = json.loads(json.dumps(TARGETS_V1))
TARGETS_V1B["targets"][0]["timeout_seconds"] = 9.9
# 全新版本号
GROUPS_V2 = {
    "groups": [
        {"name": "db-inspection", "target_ids": ["t-mysql"]},
        {"name": "cache-inspection", "target_ids": ["t-redis"]},
    ]
}
TARGETS_V2 = {
    "targets": [
        {"id": "t-mysql", "address": "10.0.1.10:3306", "timeout_seconds": 2.5},
        {"id": "t-redis", "address": "10.0.3.8:6379", "timeout_seconds": 1.0},
    ]
}
BAD_GROUPS = {"groups": [{"name": "db-inspection", "target_ids": ["ghost"]}]}


def _write(root: Path, version: str, groups: dict, targets: dict) -> None:
    version_dir = root / version
    version_dir.mkdir(parents=True)
    (version_dir / "inspection-groups.json").write_text(
        json.dumps(groups), encoding="utf-8"
    )
    (version_dir / "targets.json").write_text(json.dumps(targets), encoding="utf-8")
    data_tmp = root / f".tmp-data-{version}"
    os.symlink(version, data_tmp)
    os.replace(data_tmp, root / "..data")
    groups_tmp = root / f".tmp-groups-{version}"
    os.symlink("..data/inspection-groups.json", groups_tmp)
    os.replace(groups_tmp, root / "inspection-groups.json")
    targets_tmp = root / f".tmp-targets-{version}"
    os.symlink("..data/targets.json", targets_tmp)
    os.replace(targets_tmp, root / "targets.json")


def _swap(root: Path, version: str) -> None:
    tmp_link = root / f".swap-{version}"
    os.symlink(version, tmp_link)
    os.replace(tmp_link, root / "..data")


@pytest.fixture()
def volume(tmp_path: Path) -> Path:
    root = tmp_path / "config"
    root.mkdir()
    _write(root, "..2026-v1", GROUPS_V1, TARGETS_V1)
    return root


@pytest.fixture()
def client(volume: Path) -> TestClient:
    app = create_app(volume_root=str(volume))
    with TestClient(app) as c:
        yield c


def test_batch_first_call_packs_groups_and_dedupes_targets(client: TestClient) -> None:
    resp = client.post(
        "/groups/batch",
        json={
            "groups": ["db-inspection", "cache-inspection", "edge-inspection"],
            "max_bytes": 10_000,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["version"] == "..2026-v1"
    assert body["done"] is True
    assert body["next_cursor"] is None
    assert [g["group"] for g in body["groups"]] == [
        "db-inspection",
        "cache-inspection",
        "edge-inspection",
    ]
    # 组内目标 ID 顺序保留
    assert body["groups"][0]["target_ids"] == ["t-mysql", "t-pg"]
    assert body["groups"][1]["target_ids"] == ["t-redis", "t-mysql"]
    # 共享目标按 ID 只输出一份地址/超时，按首次出现顺序
    assert list(body["targets"]) == ["t-mysql", "t-pg", "t-redis", "t-vpn"]
    assert len(body["targets"]) == 4
    assert body["targets"]["t-mysql"] == {
        "id": "t-mysql",
        "address": "10.0.1.10:3306",
        "timeout_seconds": 3.0,
    }
    # 字节数与实际响应正文（UTF-8，紧凑分隔符）一致
    assert body["payload_bytes"] == len(
        json.dumps(
            {
                "version": body["version"],
                "groups": body["groups"],
                "targets": body["targets"],
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    )
    # 整份响应体的实际 UTF-8 字节数与回报值一致
    assert body["body_bytes"] == len(resp.content)


def test_batch_keeps_group_query_format_consistent(client: TestClient) -> None:
    # 逐组查询的目标字段结构在批量响应的 targets 中保持一致
    single = client.get("/groups/db-inspection").json()
    batch = client.post(
        "/groups/batch",
        json={"groups": ["db-inspection"], "max_bytes": 10_000},
    ).json()
    single_target = single["targets"][0]
    assert batch["targets"]["t-mysql"] == single_target
    assert batch["version"] == single["version"]


def test_batch_pagination_with_cursor(client: TestClient) -> None:
    # 用一个只够装一组的小上限
    first = client.post(
        "/groups/batch",
        json={
            "groups": ["db-inspection", "cache-inspection", "edge-inspection"],
            "max_bytes": 300,
        },
    )
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["done"] is False
    assert first_body["next_cursor"] is not None
    first_count = len(first_body["groups"])
    assert first_count >= 1
    assert first_body["payload_bytes"] <= 300

    # 续取：只带 cursor，沿用首批名单
    collected = [g["group"] for g in first_body["groups"]]
    cursor = first_body["next_cursor"]
    for _ in range(5):  # 上限防死循环
        nxt = client.post(
            "/groups/batch", json={"cursor": cursor, "max_bytes": 300}
        )
        assert nxt.status_code == 200
        nxt_body = nxt.json()
        collected.extend(g["group"] for g in nxt_body["groups"])
        cursor = nxt_body["next_cursor"]
        if nxt_body["done"]:
            break
    assert collected == ["db-inspection", "cache-inspection", "edge-inspection"]
    assert cursor is None


def test_batch_oversize_reports_group_and_retry_succeeds(client: TestClient) -> None:
    # 上限小到连第一组都装不下
    resp = client.post(
        "/groups/batch",
        json={"groups": ["db-inspection", "cache-inspection"], "max_bytes": 20},
    )
    assert resp.status_code == 413
    detail = resp.json()["detail"]
    assert detail["error"] == "batch_oversize"
    assert detail["group"] == "db-inspection"
    assert detail["required_bytes"] > 20
    cursor = detail["retry_cursor"]
    assert cursor  # 可直接用该游标原处续取

    # 调高上限，用同一游标从原处（第一组）续取成功
    retried = client.post(
        "/groups/batch", json={"cursor": cursor, "max_bytes": 10_000}
    )
    assert retried.status_code == 200
    retried_body = retried.json()
    assert [g["group"] for g in retried_body["groups"]] == [
        "db-inspection",
        "cache-inspection",
    ]
    assert retried_body["done"] is True


def test_batch_oversize_mid_stream_does_not_advance_cursor(client: TestClient) -> None:
    # 首批装入第一组
    first = client.post(
        "/groups/batch",
        json={
            "groups": ["db-inspection", "cache-inspection", "edge-inspection"],
            "max_bytes": 300,
        },
    ).json()
    assert len(first["groups"]) == 1
    cursor = first["next_cursor"]

    # 续取时给一个装不下下一组的小上限
    blocked = client.post(
        "/groups/batch", json={"cursor": cursor, "max_bytes": 10}
    )
    assert blocked.status_code == 413
    assert blocked.json()["detail"]["group"] == "cache-inspection"

    # 游标起点未推进：调高上限后仍从 cache-inspection 开始
    resumed = client.post(
        "/groups/batch", json={"cursor": cursor, "max_bytes": 10_000}
    ).json()
    assert resumed["groups"][0]["group"] == "cache-inspection"


def test_batch_unknown_group_returns_404(client: TestClient) -> None:
    resp = client.post(
        "/groups/batch",
        json={"groups": ["nope", "db-inspection"], "max_bytes": 10_000},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"]["error"] == "group_not_found"
    assert "nope" in resp.json()["detail"]["detail"]


def test_batch_request_validation(client: TestClient) -> None:
    # 既没 groups 也没 cursor
    assert client.post("/groups/batch", json={"max_bytes": 100}).status_code == 422
    # cursor 和 groups 同时给
    assert (
        client.post(
            "/groups/batch",
            json={"groups": ["db-inspection"], "cursor": "x", "max_bytes": 100},
        ).status_code
        == 422
    )
    # max_bytes 非正
    assert (
        client.post(
            "/groups/batch",
            json={"groups": ["db-inspection"], "max_bytes": 0},
        ).status_code
        == 422
    )


def test_batch_unknown_cursor_returns_410(client: TestClient) -> None:
    resp = client.post(
        "/groups/batch", json={"cursor": "deadbeef" * 9, "max_bytes": 100}
    )
    assert resp.status_code == 410
    assert resp.json()["detail"]["error"] == "cursor_expired"


def test_batch_malformed_cursor_returns_410(client: TestClient) -> None:
    # 形态非法（长度不对 / 含非十六进制字符）也直接 410，不查会话表
    for bad in ("short", "z" * 36, "g" * 36):
        resp = client.post(
            "/groups/batch", json={"cursor": bad, "max_bytes": 100}
        )
        assert resp.status_code == 410
        assert resp.json()["detail"]["error"] == "cursor_expired"


def test_batch_conflict_when_version_changes(
    client: TestClient, volume: Path
) -> None:
    first = client.post(
        "/groups/batch",
        json={
            "groups": ["db-inspection", "cache-inspection", "edge-inspection"],
            "max_bytes": 300,
        },
    ).json()
    cursor = first["next_cursor"]
    assert cursor is not None

    # 换卷：新版本号 v2 生效
    _write(volume, "..2026-v2", GROUPS_V2, TARGETS_V2)
    _swap(volume, "..2026-v2")
    assert client.post("/admin/reload").status_code == 200

    conflict = client.post(
        "/groups/batch", json={"cursor": cursor, "max_bytes": 10_000}
    )
    assert conflict.status_code == 409
    detail = conflict.json()["detail"]
    assert detail["error"] == "snapshot_changed"
    assert "从头取" in detail["detail"]

    # 按提示从头取即可成功
    restart = client.post(
        "/groups/batch",
        json={"groups": ["db-inspection", "cache-inspection"], "max_bytes": 10_000},
    )
    assert restart.status_code == 200
    assert restart.json()["version"] == "..2026-v2"


def test_batch_conflict_when_content_changes_same_version(
    client: TestClient, volume: Path
) -> None:
    first = client.post(
        "/groups/batch",
        json={
            "groups": ["db-inspection", "cache-inspection", "edge-inspection"],
            "max_bytes": 300,
        },
    ).json()
    cursor = first["next_cursor"]

    # 同版本号但内容（超时）变化 -> content_hash 不同，也必须冲突。
    # ..data 仍指向 ..2026-v1，仅把该版本目录里的 targets 内容改掉，
    # 模拟“版本号未变但配置内容已变”。
    (volume / "..2026-v1" / "targets.json").write_text(
        json.dumps(TARGETS_V1B), encoding="utf-8"
    )
    # 版本号相同但哈希不同，reload 会以新哈希替换快照
    assert client.post("/admin/reload").status_code == 200
    assert client.get("/version").json()["version"] == "..2026-v1"

    conflict = client.post(
        "/groups/batch", json={"cursor": cursor, "max_bytes": 10_000}
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["error"] == "snapshot_changed"


def test_batch_resume_survives_failed_reload(
    client: TestClient, volume: Path
) -> None:
    first = client.post(
        "/groups/batch",
        json={
            "groups": ["db-inspection", "cache-inspection", "edge-inspection"],
            "max_bytes": 300,
        },
    ).json()
    cursor = first["next_cursor"]
    version_before = client.get("/version").json()["version"]

    # 换入坏投射：重读失败，现行快照保持不变
    _write(volume, "..2026-vbad", BAD_GROUPS, TARGETS_V1)
    _swap(volume, "..2026-vbad")
    reload_resp = client.post("/admin/reload")
    assert reload_resp.status_code == 422

    # 生效配置未变，续取仍然可用
    resumed = client.post(
        "/groups/batch", json={"cursor": cursor, "max_bytes": 10_000}
    )
    assert resumed.status_code == 200
    resumed_body = resumed.json()
    assert resumed_body["version"] == version_before
    # 与首批拼接后完整覆盖三组
    collected = [g["group"] for g in first["groups"]] + [
        g["group"] for g in resumed_body["groups"]
    ]
    assert collected == ["db-inspection", "cache-inspection", "edge-inspection"]


def test_batch_503_when_no_snapshot(tmp_path: Path) -> None:
    empty_root = tmp_path / "empty"
    empty_root.mkdir()
    app = create_app(volume_root=str(empty_root))
    with TestClient(app) as c:
        resp = c.post(
            "/groups/batch",
            json={"groups": ["g"], "max_bytes": 100},
        )
        assert resp.status_code == 503
        assert resp.json()["detail"]["error"] == "config_not_loaded"
