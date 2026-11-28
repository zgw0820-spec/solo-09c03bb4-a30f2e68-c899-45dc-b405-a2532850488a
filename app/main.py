"""FastAPI 应用：巡检目标配置的重读与按组查询。

环境变量：

* ``CONFIG_VOLUME_ROOT``：ConfigMap 投射卷挂载根目录，默认
  ``/etc/inspection-config``。
* ``CONFIG_WATCH_INTERVAL``：可选的后台轮询秒数。不设置或 <= 0 时关闭
  自动重读，只响应 ``POST /admin/reload`` 手动触发。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, model_validator

from .batching import (
    BatchOversizeError,
    BatchSessionExpired,
    SessionRegistry,
    pack_batch,
)
from .store import ConfigStore, ReloadError

logger = logging.getLogger("inspection-config")

CONFIG_VOLUME_ROOT = os.environ.get("CONFIG_VOLUME_ROOT", "/etc/inspection-config")
try:
    WATCH_INTERVAL = float(os.environ.get("CONFIG_WATCH_INTERVAL", "0"))
except ValueError:  # pragma: no cover - 配置错误时退回手动模式
    WATCH_INTERVAL = 0.0


class TargetOut(BaseModel):
    id: str
    address: str
    timeout_seconds: float


class GroupOut(BaseModel):
    group: str
    version: str
    targets: list[TargetOut]


class BatchRequest(BaseModel):
    """批量取组请求。

    首批：给有序 ``groups`` 与每批字节上限 ``max_bytes``；
    续取：只给 ``cursor``（沿用首批名单）与新的 ``max_bytes``。
    """

    groups: list[str] | None = Field(default=None, description="首批：按顺序要取的巡检组名")
    max_bytes: int = Field(description="本批成功响应正文的字节上限（UTF-8 JSON）", gt=0)
    cursor: str | None = Field(default=None, description="续取游标，由上一批响应返回")

    @model_validator(mode="after")
    def _check_exclusive(self) -> "BatchRequest":
        if self.cursor is not None:
            if self.groups is not None:
                raise ValueError("续取请求只允许携带 cursor，组名单沿用首批")
        else:
            if not self.groups:
                raise ValueError("首批请求必须提供非空 groups")
        return self


class BatchGroupOut(BaseModel):
    group: str
    # 保留组内目标 ID 顺序；地址/超时在顶层 targets 按 ID 去重共享。
    target_ids: list[str]


class BatchOut(BaseModel):
    version: str
    groups: list[BatchGroupOut]
    targets: dict[str, TargetOut]
    payload_bytes: int
    body_bytes: int
    next_cursor: str | None
    done: bool


class ReloadOut(BaseModel):
    status: str
    version: str
    group_count: int
    target_count: int
    content_hash: str
    warnings: list[str] = Field(default_factory=list)


class VersionOut(BaseModel):
    version: str
    group_count: int
    target_count: int
    content_hash: str


class HealthOut(BaseModel):
    status: str
    version: str | None = None
    volume_root: str


class ErrorOut(BaseModel):
    error: str
    detail: str


def create_app(volume_root: str | None = None) -> FastAPI:
    app = FastAPI(
        title="巡检目标配置服务",
        version="1.0.0",
        description="不重启 Pod 重读 ConfigMap 投射卷中的两份巡检配置 JSON。",
    )
    store = ConfigStore(volume_root or CONFIG_VOLUME_ROOT)
    app.state.store = store
    app.state.batch_sessions = SessionRegistry()
    app.state.watcher_task = None

    async def _watch_loop() -> None:
        # 轮询只负责触发，重读在默认线程池里执行（同步文件 IO + 锁），
        # 不会阻塞事件循环；查询接口始终立即返回现行快照。
        interval = WATCH_INTERVAL
        while True:
            await asyncio.sleep(interval)
            try:
                await asyncio.to_thread(store.reload)
            except ReloadError as exc:
                logger.warning("后台轮询重读失败，继续使用现行配置: %s", exc)
            except Exception:  # pragma: no cover - 防御性兜底
                logger.exception("后台轮询发生未预期异常")

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI):
        # 启动时尝试加载一次；失败不阻止进程启动，健康检查会如实反映状态，
        # 之后可通过重读接口在修复配置后恢复。
        try:
            store.reload()
            logger.info("启动加载配置成功: 版本 %s", store.snapshot.version)
        except ReloadError as exc:
            logger.warning("启动加载配置失败，等待有效投射: %s", exc)

        if WATCH_INTERVAL > 0:
            app.state.watcher_task = asyncio.create_task(_watch_loop())
        try:
            yield
        finally:
            task = app.state.watcher_task
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    app.router.lifespan_context = lifespan

    def _require_snapshot():
        snapshot = store.snapshot
        if snapshot is None:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "config_not_loaded",
                    "detail": "尚无生效配置：首次加载未成功，请修复配置卷后调用 /admin/reload",
                },
            )
        return snapshot

    @app.get("/health", response_model=HealthOut, tags=["运维"])
    def health() -> HealthOut:
        snapshot = store.snapshot
        return HealthOut(
            status="ok" if snapshot is not None else "not_loaded",
            version=snapshot.version if snapshot else None,
            volume_root=store.volume_root,
        )

    @app.get("/version", response_model=VersionOut, tags=["查询"])
    def current_version() -> VersionOut:
        snapshot = _require_snapshot()
        return VersionOut(
            version=snapshot.version,
            group_count=len(snapshot.groups),
            target_count=len(snapshot.targets),
            content_hash=snapshot.content_hash,
        )

    @app.get("/groups", response_model=list[str], tags=["查询"])
    def list_groups() -> list[str]:
        return sorted(_require_snapshot().groups)

    @app.get(
        "/groups/{name:path}",
        response_model=GroupOut,
        tags=["查询"],
        responses={404: {"model": ErrorOut}, 503: {"model": ErrorOut}},
    )
    def get_group(name: str) -> dict[str, Any]:
        snapshot = _require_snapshot()
        result = snapshot.resolve_group(name)
        if result is None:
            raise HTTPException(
                status_code=404,
                detail={"error": "group_not_found", "detail": f"巡检组不存在: {name}"},
            )
        return result

    @app.post(
        "/groups/batch",
        response_model=BatchOut,
        tags=["查询"],
        responses={
            404: {"model": ErrorOut},
            409: {"model": ErrorOut},
            410: {"model": ErrorOut},
            413: {"model": ErrorOut},
            422: {"model": ErrorOut},
            503: {"model": ErrorOut},
        },
        summary="按序批量取多组任务，共享目标去重，支持游标续取",
    )
    def get_batch(req: BatchRequest) -> dict[str, Any]:
        snapshot = _require_snapshot()
        registry: SessionRegistry = app.state.batch_sessions

        if req.cursor is not None:
            # ---- 续取：沿用首批组名单，并核对首批快照身份 ----
            try:
                session = registry.get(req.cursor)
            except BatchSessionExpired as exc:
                raise HTTPException(
                    status_code=410,
                    detail={"error": "cursor_expired", "detail": str(exc)},
                ) from exc

            if (
                session.version != snapshot.version
                or session.content_hash != snapshot.content_hash
            ):
                # 现行配置的版号或内容与首批不同：游标指向的快照身份已变，
                # 不能混用两版数据，提示从头取。
                raise HTTPException(
                    status_code=409,
                    detail={
                        "error": "snapshot_changed",
                        "detail": (
                            f"现行配置（版本 {snapshot.version} / "
                            f"{snapshot.content_hash[:12]}）与首批快照（版本 "
                            f"{session.version} / {session.content_hash[:12]}）"
                            "的版号或内容不一致，请丢弃游标并从头取"
                        ),
                    },
                )
            group_names = session.group_names
            start_index = session.next_index
        else:
            # ---- 首批：校验组名单并建立会话 ----
            assert req.groups is not None  # 由 pydantic 校验保证
            missing = [name for name in req.groups if name not in snapshot.groups]
            if missing:
                raise HTTPException(
                    status_code=404,
                    detail={
                        "error": "group_not_found",
                        "detail": "巡检组不存在: " + ", ".join(missing),
                    },
                )
            group_names = tuple(req.groups)
            start_index = 0
            session = registry.create(group_names, start_index, snapshot)

        try:
            result = pack_batch(snapshot, group_names, start_index, req.max_bytes)
        except BatchOversizeError as exc:
            # 起点未推进：调高 max_bytes 后用同一游标即可从原处续取。
            raise HTTPException(
                status_code=413,
                detail={
                    "error": "batch_oversize",
                    "detail": str(exc),
                    "group": exc.group,
                    "required_bytes": exc.required_bytes,
                    "limit_bytes": exc.limit_bytes,
                    "retry_cursor": session.session_id,
                },
            ) from exc

        if result.done:
            registry.drop(session.session_id)
            next_cursor = None
        else:
            registry.advance(session, result.next_index)
            next_cursor = session.session_id

        return {
            "version": result.version,
            "groups": result.groups,
            "targets": result.targets,
            "payload_bytes": result.payload_bytes,
            "body_bytes": result.body_bytes,
            "next_cursor": next_cursor,
            "done": result.done,
        }

    @app.post(
        "/admin/reload",
        response_model=ReloadOut,
        tags=["运维"],
        responses={409: {"model": ErrorOut}, 422: {"model": ErrorOut}, 503: {"model": ErrorOut}},
        summary="重读 ConfigMap 投射卷并原子生效",
    )
    def reload() -> ReloadOut:
        try:
            snapshot = store.reload()
        except ReloadError as exc:
            message = str(exc)
            # 旧版慢速重读属于并发冲突，语义上是 409；其余为配置/挂载问题。
            status = 409 if "旧于现行版本" in message else 422
            raise HTTPException(
                status_code=status,
                detail={"error": "reload_failed", "detail": message},
            ) from exc
        return ReloadOut(
            status="active",
            version=snapshot.version,
            group_count=len(snapshot.groups),
            target_count=len(snapshot.targets),
            content_hash=snapshot.content_hash,
            warnings=list(snapshot.warnings),
        )

    return app


app = create_app()
