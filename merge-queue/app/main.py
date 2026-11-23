"""FastAPI 入口：/docs 可直接入队、查结果、模拟主干推进、下载复现包。"""
from __future__ import annotations

import logging

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse

from . import bundles, db, git_tools
from .config import settings
from .schemas import (
    AdvanceMainRequest,
    BranchOut,
    EnqueueRequest,
    EnqueueResponse,
    ItemDetail,
    ItemOut,
    MainOut,
    MessageOut,
    STATUS_DESCRIPTIONS,
)
from .worker import worker

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(
    title="单仓库 Git 合并队列",
    version="1.1.0",
    description=(
        "## 工作方式\n\n"
        "1. 分支入队时记录其当前提交号，按入队顺序（FIFO）与当前主干 main 合并；\n"
        "2. 在临时 worktree 中对合成提交运行样例测试，**测试期间主干可照常推进**；\n"
        "3. 测试通过且主干仍指向本次合并基底时，才把主干推进到受测提交（CAS）；\n"
        "4. 主干先变 -> 本次结果作废（OBSOLETE），项回到队首用新主干重做；\n"
        "5. 基底未变时遇到合并冲突或测试失败 -> 记录原因、置终态，继续处理下一项。\n\n"
        "## 离线复现包（Git bundle）\n\n"
        f"- 功能开关 `MQ_BUNDLES_ENABLED`（当前：{'开启' if settings.bundles_enabled else '关闭'}），"
        f"仅保留最近 **{settings.bundle_keep}** 次以测试失败结束的尝试的复现包；\n"
        "- 在 `/docs` 调用 `GET /queue/attempts/{run_id}/bundle` 即可下载，"
        "拿到后在空仓库执行 `git clone xxx.bundle repo` 即可**离线检出当时受测的"
        "合成提交**（bundle 自包含完整历史，worktree 清理、源分支删除、git gc、"
        "服务重启均不影响）；\n"
        "- 新失败淘汰旧包后，旧包下载返回 **410 Gone**，但该次尝试的失败原因与"
        "测试输出仍可通过 `GET /queue/{item_id}` 查询；\n"
        "- 复现包准备失败时下载接口返回 **503** 并说明原因，队列照常记录测试结论。\n\n"
        f"状态含义：{STATUS_DESCRIPTIONS}"
    ),
)


@app.on_event("startup")
def _startup() -> None:
    git_tools.ensure_central_repo()
    db.init_db()
    bundles.cleanup_orphan_files()
    # 上次进程异常退出时可能残留 TESTING，复位为 PENDING
    for item in db.list_items(status=db.TESTING, limit=1000):
        db.reset_to_pending(item["id"], "服务重启，复位后重新验证")
    worker.start()


@app.on_event("shutdown")
def _shutdown() -> None:
    worker.stop()


@app.post("/queue", response_model=EnqueueResponse, tags=["队列"],
          summary="分支入队（登记当前提交号）")
def enqueue(req: EnqueueRequest) -> EnqueueResponse:
    head = git_tools.branch_head(req.branch)
    if head is None:
        raise HTTPException(
            status_code=404,
            detail=f"分支 {req.branch!r} 不存在于中心仓库，"
                   f"现有分支：{git_tools.list_branches()}")
    item = db.create_item(req.branch, head)
    return EnqueueResponse(id=item["id"], branch=req.branch,
                           commit_sha=head, status=item["status"])


@app.get("/queue", response_model=list[ItemOut], tags=["队列"],
         summary="查看队列（可按状态过滤）")
def list_queue(status: str | None = Query(
        None, description="PENDING/TESTING/MERGED/CONFLICT/FAILED/CANCELLED")) \
        -> list[dict]:
    if status is not None and status not in (
            *db.ACTIVE_STATUSES, *db.TERMINAL_STATUSES):
        raise HTTPException(status_code=400, detail=f"未知状态 {status!r}")
    return db.list_items(status=status)


@app.get("/queue/{item_id}", response_model=ItemDetail, tags=["队列"],
         summary="查询单项结果（含每次尝试、作废记录与复现包状态）")
def get_item(item_id: int) -> ItemDetail:
    item = db.get_item(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail=f"队列项 {item_id} 不存在")
    return ItemDetail(item=item, runs=db.list_runs(item_id))


@app.get("/queue/attempts/{run_id}/bundle", tags=["复现包"],
         summary="按尝试号下载离线复现包（Git bundle）",
         responses={
             200: {"content": {"application/octet-stream": {}},
                   "description": "Git bundle 二进制流，可用 `git clone <bundle>` "
                                  "在空仓库离线检出当时受测的合成提交"},
             404: {"description": "该尝试没有复现包记录"},
             410: {"description": f"复现包已被更新的失败尝试淘汰"
                                  f"（仅保留最近 {settings.bundle_keep} 次）"},
             503: {"description": "复现包准备失败或文件缺失，detail 说明原因"},
         })
def download_attempt_bundle(run_id: int):
    """按尝试（run）号下载复现包。

    已返回 200 的响应通过硬链接持有独立 inode：即使下载途中该包被新失败尝试
    淘汰（原文件 unlink），本次传输仍会完整结束；流关闭后再释放临时硬链接。
    """
    try:
        ctx = bundles.open_for_download(run_id)
        fh, filename, size = ctx.__enter__()
    except bundles.BundleUnavailable as exc:
        raise HTTPException(status_code=exc.status_code,
                            detail=exc.detail) from None

    def _iter():
        try:
            while chunk := fh.read(64 * 1024):
                yield chunk
        finally:
            # 传输完整结束或客户端断开都会走到这里：关句柄、删临时硬链接
            ctx.__exit__(None, None, None)

    return StreamingResponse(
        _iter(),
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Content-Length": str(size),
            "X-Bundle-Run-Id": str(run_id),
            "Cache-Control": "no-store",
        },
    )


@app.post("/queue/{item_id}/cancel", response_model=ItemOut, tags=["队列"],
          summary="取消排队中的项")
def cancel(item_id: int) -> dict:
    item = db.cancel_item(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail=f"队列项 {item_id} 不存在")
    return item


@app.get("/repo/main", response_model=MainOut, tags=["仓库"],
         summary="查看当前主干 main 的提交号")
def repo_main() -> MainOut:
    return MainOut(branch="main", head=git_tools.main_head())


@app.get("/repo/branches", response_model=BranchOut, tags=["仓库"],
         summary="列出中心仓库全部分支")
def repo_branches() -> BranchOut:
    return BranchOut(branches=git_tools.list_branches())


@app.post("/repo/advance-main", response_model=MainOut, tags=["仓库（演示用）"],
          summary="模拟外部推进主干（演示“测试中主干推进→作废重做”）")
def advance_main(req: AdvanceMainRequest) -> MainOut:
    new_sha = git_tools.advance_main_with_commit(req.filename, req.content_line)
    return MainOut(branch="main", head=new_sha)


@app.get("/health", response_model=MessageOut, tags=["系统"])
def health() -> MessageOut:
    return MessageOut(detail="ok")
