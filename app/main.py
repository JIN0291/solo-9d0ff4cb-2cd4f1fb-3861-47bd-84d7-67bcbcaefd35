"""FastAPI surface for the cold-store replica replay + export drill."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from .db import (
    ExportNotFound,
    ExportRevoked,
    IngestValidationError,
    LeadershipConflict,
    ReplayFailure,
    StaleTermError,
    Store,
)

DESCRIPTION = """
本地演练：只读副本按提交顺序回放主库的新增与到期删除，并在冷库换主后切到新主库。

* **回放**：`POST /ingest` 只把提交追加到回放日志；`POST /replay` 才按 seq（提交顺序）应用，
  失败会整批回滚，读数与导出保持不变。
* **任期**：`/ingest` 必须携带当前任期（省略按 0 处理），只接收当前任期的提交——
  旧任期的迟到提交、或其它任期的提交一律拒绝，重启后同样拒绝；`/state` 显示当前任期。
* **换主（两阶段）**：`POST /leadership/prepare` 提交当前任期、两边最后一条相同提交的序号
  （没有共同提交填 0）和新主库此后的日志列表（允许为空）；准备期间旧主库的提交照常接收与回放。
  `POST /leadership/commit` 正式换主：任期已变、非零共同序号不存在、或回放水位已越过共同序号
  时返回 **409** 且状态完全不变；成功则保留共同提交及此前日志、替换后续日志、任期加一，
  新日志从共同序号之后连续编号，之后的写入接着编号。
* **普通查询**：`GET /points/{point}/readings` 只返回回放后的现状（已删读数不出现）。
* **导出**：`POST /exports` 在开启时固定当时可见的读数编号（不复制读数），
  之后用 `GET /exports/{id}/readings?after=<last id>` 按编号翻页，读原快照。
* **留存上限**：仍被导出使用的已删读数最多保留 `RETENTION_LIMIT` 条（共用只算一条）。
  超额时从最早创建、且仍需要这些读数的导出开始撤销；被撤导出取页返回 **410**，
  其余导出照常翻页。
"""


class Op(BaseModel):
    op: str = Field(description="`insert` or `delete`")
    id: int = Field(gt=0, description="reading id")
    point: str | None = Field(default=None, description="measurement point (insert only)")
    value: float | None = Field(default=None, description="reading value (insert only)")


class IngestRequest(BaseModel):
    term: int = Field(
        default=0,
        ge=0,
        description="current term the replica is in; omitted means 0. "
        "Only the current term is accepted: any other term is rejected "
        "with 409 (also after restart).",
    )
    ops: list[Op] = Field(min_length=1)

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "term": 0,
                    "ops": [
                        {"op": "insert", "id": 101, "point": "cold-1", "value": -18.5},
                        {"op": "insert", "id": 102, "point": "cold-1", "value": -19.0},
                    ],
                }
            ]
        }
    }


class PrepareSwitchRequest(BaseModel):
    term: int = Field(ge=0, description="the replica's current term at preparation time")
    common_seq: int = Field(
        ge=0,
        description="seq of the last identical commit on both logs; 0 when they share nothing",
    )
    new_ops: list[Op] = Field(
        default_factory=list,
        description="the new primary's log entries after common_seq; may be empty",
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "term": 0,
                    "common_seq": 3,
                    "new_ops": [
                        {"op": "insert", "id": 201, "point": "cold-1", "value": -20.1},
                        {"op": "delete", "id": 102},
                    ],
                }
            ]
        }
    }


class CommitSwitchRequest(BaseModel):
    term: int = Field(
        ge=0,
        description="echo the term used at preparation; mismatch is a term_changed conflict",
    )

    model_config = {"json_schema_extra": {"examples": [{"term": 0}]}}


class ReplayRequest(BaseModel):
    limit: int | None = Field(default=None, ge=1, description="apply at most this many pending ops")
    fail_at_seq: int | None = Field(
        default=None,
        ge=1,
        description="simulate a replay failure before this seq; the whole attempt rolls back",
    )

    model_config = {"json_schema_extra": {"examples": [{"limit": 10}]}}


class ExportRequest(BaseModel):
    point: str = Field(min_length=1)

    model_config = {"json_schema_extra": {"examples": [{"point": "cold-1"}]}}


def create_app(db_path: str | None = None, retention_limit: int | None = None) -> FastAPI:
    db_path = db_path or os.environ.get("DB_PATH") or str(
        Path(__file__).resolve().parent.parent / "data" / "replica.db"
    )
    retention_limit = (
        retention_limit
        if retention_limit is not None
        else int(os.environ.get("RETENTION_LIMIT", "2"))
    )
    store = Store(db_path, retention_limit=retention_limit)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        store.close()

    app = FastAPI(
        title="Cold-store replica replay & export drill",
        version="1.1.0",
        description=DESCRIPTION,
        lifespan=lifespan,
    )
    app.state.store = store

    def _store(request: Request) -> Store:
        return request.app.state.store

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/ingest", summary="Append primary commits to the replay log")
    def ingest(request: Request, body: IngestRequest) -> dict:
        try:
            seqs = _store(request).ingest(
                [op.model_dump() for op in body.ops], term=body.term
            )
        except IngestValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except StaleTermError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "stale_term",
                    "submitted_term": exc.submitted_term,
                    "current_term": exc.current_term,
                    "message": str(exc),
                },
            ) from exc
        return {"accepted": len(seqs), "term": body.term, "seqs": seqs}

    @app.post(
        "/leadership/prepare",
        summary="Stage a leadership switch: current term, last shared seq, new primary's log tail",
    )
    def prepare_switch(request: Request, body: PrepareSwitchRequest) -> dict:
        try:
            return _store(request).prepare_switch(
                term=body.term,
                common_seq=body.common_seq,
                ops=[op.model_dump() for op in body.new_ops],
            )
        except IngestValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @app.post(
        "/leadership/commit",
        summary="Commit the staged leadership switch atomically (409 conflict leaves everything unchanged)",
    )
    def commit_switch(request: Request, body: CommitSwitchRequest) -> dict:
        try:
            return _store(request).commit_switch(term=body.term)
        except LeadershipConflict as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": exc.code, "message": exc.message},
            ) from exc

    @app.post("/replay", summary="Replay pending ops in commit order")
    def replay(request: Request, body: ReplayRequest | None = None) -> dict:
        body = body or ReplayRequest()
        try:
            return _store(request).replay(limit=body.limit, fail_at_seq=body.fail_at_seq)
        except ReplayFailure as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "replay_failed",
                    "seq": exc.seq,
                    "message": exc.message,
                    "rolled_back": True,
                },
            ) from exc

    @app.get("/points/{point}/readings", summary="Current post-replay view for a point")
    def point_readings(
        request: Request,
        point: str,
        after: int = Query(default=0, ge=0, description="keyset cursor: last id already seen"),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict:
        return _store(request).point_readings(point, after=after, limit=limit)

    @app.post("/exports", status_code=201, summary="Open an export snapshot for a point")
    def open_export(request: Request, body: ExportRequest) -> dict:
        return _store(request).open_export(body.point)

    @app.get("/exports/{export_id}", summary="Export metadata and revocation state")
    def export_meta(request: Request, export_id: str) -> dict:
        try:
            return _store(request).export_meta(export_id)
        except ExportNotFound as exc:
            raise HTTPException(status_code=404, detail="export not found") from exc

    @app.get("/exports/{export_id}/readings", summary="Page an export snapshot by reading id")
    def export_page(
        request: Request,
        export_id: str,
        after: int = Query(default=0, ge=0, description="keyset cursor: last id already seen"),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict:
        try:
            return _store(request).export_page(export_id, after=after, limit=limit)
        except ExportNotFound as exc:
            raise HTTPException(status_code=404, detail="export not found") from exc
        except ExportRevoked as exc:
            raise HTTPException(
                status_code=410,
                detail={
                    "error": "export_revoked",
                    "export_id": exc.export_id,
                    "revoked_at": exc.revoked_at,
                    "reason": exc.reason,
                },
            ) from exc

    @app.get("/state", summary="Current term, replica watermark, retained deleted readings, export list")
    def state(request: Request) -> dict:
        return _store(request).state()

    return app


app = create_app()
