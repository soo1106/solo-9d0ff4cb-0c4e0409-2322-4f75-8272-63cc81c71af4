"""失败尝试的离线复现包（Git bundle）管理。

设计要点
--------
- 仅对“测试失败（RUN_FAILED）且基底未变”的尝试生成 bundle：在合成提交所在的
  linked worktree 被清理之前执行 ``git bundle create <path> HEAD``，bundle 是
  **自包含文件**，与中心仓库对象库、worktree、源分支解耦；之后删除 worktree、
  删除源分支、``git gc --prune=now`` 甚至服务重启都不影响已保留的包。
- bundle 文件落在数据卷 ``<data>/bundles/``（Docker 命名卷内），SQLite 只记录
  元数据。只保留功能开启后最近 ``MQ_BUNDLE_KEEP``（默认 3）次失败尝试的包，
  新失败淘汰旧包。
- 淘汰只改数据库状态（READY -> GONE）并删除原文件；**正在下载的请求通过硬链接
  打开独立 inode**（同卷 ``os.link``），原文件删除后在途传输仍能完整传完，传完
  关闭流时再清理临时硬链接。淘汰后再请求旧包返回 HTTP 410。
- 复现包准备失败不影响 worker：失败原因登记到 bundles 表，队列照常落测试结论并
  继续处理后续项；下载该尝试的包时接口把准备失败的原因返回给调用方。
"""
from __future__ import annotations

import contextlib
import logging
import os
import tempfile

from . import db, git_tools
from .config import settings

log = logging.getLogger("merge-queue.bundles")


class BundleUnavailable(RuntimeError):
    """下载不可用：not_found / gone / prepare_failed，附带建议的 HTTP 状态码。"""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def ensure_bundles_dir() -> None:
    os.makedirs(settings.bundles_dir, exist_ok=True)


def _bundle_filename(run_id: int, commit_sha: str) -> str:
    return f"run-{run_id}-{commit_sha[:12]}.bundle"


def _bundle_path(run_id: int, commit_sha: str) -> str:
    return os.path.join(settings.bundles_dir,
                        _bundle_filename(run_id, commit_sha))


def prepare_for_failed_run(run_id: int, item_id: int, worktree: str,
                           commit_sha: str) -> None:
    """为一次测试失败的尝试准备复现包；任何失败都只登记、不抛出。

    在 worktree（仍检出合成提交）中生成 bundle，随后立即执行保留数量淘汰。
    """
    if not settings.bundles_enabled:
        log.info("复现包功能关闭，跳过 run=%s 的 bundle 生成", run_id)
        return
    ensure_bundles_dir()
    final_path = _bundle_path(run_id, commit_sha)
    tmp_path: str | None = None
    try:
        # 临时文件创建也可能失败（如目录只读）：统一登记 BUNDLE_FAILED
        tmp_fd, tmp_path = tempfile.mkstemp(prefix=".bundle-", suffix=".tmp",
                                            dir=settings.bundles_dir)
        os.close(tmp_fd)
        # HEAD 即本次受测的合成提交；bundle 自带完整历史，可离线克隆
        proc = git_tools.run_git(
            ["bundle", "create", tmp_path, "HEAD"],
            cwd=worktree, check=False,
        )
        if proc.returncode != 0:
            err = (f"git bundle create 失败（exit={proc.returncode}）："
                   f"{(proc.stdout or '')}{(proc.stderr or '')}".strip())
            log.error("run=%s 复现包准备失败：%s", run_id, err)
            db.record_bundle(run_id, item_id, commit_sha,
                             db.BUNDLE_FAILED, None, None, err)
            return
        os.replace(tmp_path, final_path)
        size = os.path.getsize(final_path)
        db.record_bundle(run_id, item_id, commit_sha,
                         db.BUNDLE_READY, final_path, size, None)
        log.info("run=%s 复现包已生成：%s（%s 字节）",
                 run_id, final_path, size)
    except Exception as exc:  # 兜底：准备失败不得影响队列结论
        log.exception("run=%s 复现包准备异常", run_id)
        db.record_bundle(run_id, item_id, commit_sha,
                         db.BUNDLE_FAILED, None, None,
                         f"复现包准备异常：{exc!r}")
    finally:
        if tmp_path is not None:
            with contextlib.suppress(FileNotFoundError):
                os.remove(tmp_path)
    _evict_excess()


def _evict_excess() -> None:
    """只保留最近 keep 个 READY 包，其余标记 GONE 并删除原文件。"""
    keep = max(1, settings.bundle_keep)
    for stale in db.list_bundles_for_eviction(keep):
        db.mark_bundle_gone(stale["id"])
        if stale["file_path"]:
            # 若硬链接仍被在途下载持有，unlink 只删目录项，下载流不受影响；
            # 删除失败（如目录只读）不影响 GONE 状态，下次启动孤儿清理兜底
            with contextlib.suppress(OSError):
                os.remove(stale["file_path"])
        log.info("复现包 run=%s 已被新失败尝试淘汰（保留最近 %s 个）",
                 stale["run_id"], keep)


@contextlib.contextmanager
def open_for_download(run_id: int):
    """打开某次尝试的复现包供下载，返回 (文件对象, 文件名, 字节数)。

    - 无记录 / 已淘汰：404 / 410（BundleUnavailable）
    - 准备失败：503，并在 detail 中说明失败原因
    - 正常：对同卷文件建硬链接后打开，淘汰删除原文件也不影响本次传输
    """
    bundle = db.get_bundle_by_run(run_id)
    if bundle is None:
        raise BundleUnavailable(
            404, f"尝试 {run_id} 没有复现包记录（复现包仅为测试失败的尝试生成，"
                 "或生成该记录时功能处于关闭状态）")
    if bundle["status"] == db.BUNDLE_GONE:
        raise BundleUnavailable(
            410, f"尝试 {run_id} 的复现包已被更新的失败尝试淘汰"
                 f"（仅保留最近 {settings.bundle_keep} 次失败尝试）；该次尝试的"
                 "失败原因与测试输出仍可通过 GET /queue/{item_id} 查询")
    if bundle["status"] == db.BUNDLE_FAILED:
        raise BundleUnavailable(
            503, f"尝试 {run_id} 的复现包准备失败，暂不可下载。"
                 f"原因：{bundle['error'] or '未知'}；队列已照常记录本次测试结论")
    path = bundle["file_path"]
    if not path or not os.path.isfile(path):
        raise BundleUnavailable(
            503, f"尝试 {run_id} 的复现包元数据存在但文件缺失"
                 f"（path={path}），可能被外部清理；请以新的失败尝试为准")
    ensure_bundles_dir()
    # 硬链接到临时目录项：淘汰时原路径 unlink 不影响已打开的 inode
    link_path: str | None = None
    fh = None
    try:
        link_fd, link_path = tempfile.mkstemp(prefix=".dl-", suffix=".bundle",
                                              dir=settings.bundles_dir)
        os.close(link_fd)
        os.remove(link_path)
        os.link(path, link_path)
        fh = open(link_path, "rb")
    except OSError as exc:
        if fh is not None:
            fh.close()
        if link_path is not None:
            with contextlib.suppress(OSError):
                os.remove(link_path)
        raise BundleUnavailable(
            503, f"尝试 {run_id} 的复现包暂时无法打开：{exc!r}") from None
    size = os.fstat(fh.fileno()).st_size
    filename = os.path.basename(path)
    try:
        yield fh, filename, size
    finally:
        fh.close()
        with contextlib.suppress(FileNotFoundError):
            os.remove(link_path)


def cleanup_orphan_files() -> None:
    """启动时清理磁盘上无 READY 元数据引用的 bundle 文件（崩溃残留）。"""
    ensure_bundles_dir()
    referenced = {
        b["file_path"]
        for b in db.list_all_bundles(limit=10000)
        if b["status"] == db.BUNDLE_READY and b["file_path"]
    }
    for name in os.listdir(settings.bundles_dir):
        path = os.path.join(settings.bundles_dir, name)
        if os.path.isfile(path) and path not in referenced:
            with contextlib.suppress(OSError):
                os.remove(path)
                log.info("清理无引用的复现包文件：%s", path)
