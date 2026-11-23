"""离线复现包（Git bundle）关键逻辑单元测试。

运行：python -m unittest discover -s tests
说明：与 test_worker_logic 共用进程内的 SQLite（清表隔离），bundles 目录与
真实 git 仓库均在临时目录中创建。
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# settings 在导入期定型，须在导入 app 前指定可写数据目录（与另一测试模块一致）
os.environ.setdefault("MQ_DATA_DIR", tempfile.mkdtemp(prefix="mq-bundle-db-"))

from app import bundles, db, git_tools  # noqa: E402
from app.config import settings  # noqa: E402
from app.runner import TestResult  # noqa: E402
from app.worker import Worker  # noqa: E402


def _git(args: list[str], cwd: str) -> str:
    proc = subprocess.run(["git", *args], cwd=cwd,
                          env=git_tools._git_env(),
                          capture_output=True, text=True)
    if proc.returncode != 0:
        raise AssertionError(
            f"git {' '.join(args)} failed:\n{proc.stdout}{proc.stderr}")
    return proc.stdout


class BundleLogicTest(unittest.TestCase):
    def setUp(self) -> None:
        db.init_db()
        with db.transaction() as conn:
            conn.execute("DELETE FROM bundles")
            conn.execute("DELETE FROM runs")
            conn.execute("DELETE FROM items")
        # settings 是 frozen dataclass，用 object.__setattr__ 改数据目录；
        # bundles_dir 是由 data_dir 派生的 property
        self._old_data_dir = settings.data_dir
        self._tmp = tempfile.mkdtemp(prefix="mq-bundle-test-")
        object.__setattr__(settings, "data_dir", self._tmp)
        bundles.ensure_bundles_dir()
        # 真实 git 仓库（含一个提交），充当仍检出合成提交的 worktree
        self.repo = os.path.join(self._tmp, "wt")
        os.makedirs(self.repo)
        _git(["init", "-q", "-b", "main"], self.repo)
        with open(os.path.join(self.repo, "f.txt"), "w") as fh:
            fh.write("hello\n")
        _git(["add", "."], self.repo)
        _git(["commit", "-qm", "synthetic commit under test"], self.repo)
        self.commit = _git(["rev-parse", "HEAD"], self.repo).strip()

    def tearDown(self) -> None:
        object.__setattr__(settings, "data_dir", self._old_data_dir)

    def _item(self, idx: int) -> dict:
        return db.create_item(f"feature-{idx}", "a" * 40)

    def _start_run(self, item: dict) -> int:
        return db.start_run(item["id"], "0" * 40)

    # ------------------------------------------------------------------
    def test_prepare_success_eviction_keeps_last_three(self) -> None:
        """4 次失败尝试后只保留最近 3 个 READY 包，最旧的变 GONE 并删文件。"""
        items = [self._item(i) for i in range(4)]
        for item in items:
            run_id = self._start_run(item)
            bundles.prepare_for_failed_run(
                run_id, item["id"], self.repo, self.commit)

        rows = db.list_all_bundles()
        by_run = {r["run_id"]: r for r in rows}
        run_ids = sorted(by_run)
        oldest, *recent = run_ids
        self.assertEqual(by_run[oldest]["status"], db.BUNDLE_GONE)
        # 元数据保留路径以便审计，但物理文件已删除
        self.assertFalse(os.path.exists(by_run[oldest]["file_path"]))
        for run_id in recent:
            self.assertEqual(by_run[run_id]["status"], db.BUNDLE_READY)
            self.assertTrue(os.path.isfile(by_run[run_id]["file_path"]))
        ready = db.list_recent_ready_bundles(10)
        self.assertEqual([r["run_id"] for r in ready],
                         list(reversed(recent)))
        # 磁盘上只剩 3 个 bundle
        files = [n for n in os.listdir(settings.bundles_dir)
                 if n.endswith(".bundle")]
        self.assertEqual(len(files), 3)

    def test_download_states_404_410_503_and_hardlink_protection(self) -> None:
        item = self._item(1)
        # 503：准备失败
        run_failed = self._start_run(item)
        db.record_bundle(run_failed, item["id"], self.commit,
                         db.BUNDLE_FAILED, None, None, "模拟 bundle 准备失败")
        with self.assertRaises(bundles.BundleUnavailable) as ctx:
            with bundles.open_for_download(run_failed):
                pass
        self.assertEqual(ctx.exception.status_code, 503)
        self.assertIn("模拟 bundle 准备失败", ctx.exception.detail)

        # 404：无记录
        with self.assertRaises(bundles.BundleUnavailable) as ctx:
            with bundles.open_for_download(999999):
                pass
        self.assertEqual(ctx.exception.status_code, 404)

        # 正常 READY：下载途中原文件被淘汰删除，流仍可完整读完
        run_ready = self._start_run(item)
        bundles.prepare_for_failed_run(
            run_ready, item["id"], self.repo, self.commit)
        row = db.get_bundle_by_run(run_ready)
        original = row["file_path"]
        with bundles.open_for_download(run_ready) as (fh, name, size):
            self.assertEqual(name, os.path.basename(original))
            self.assertEqual(size, os.path.getsize(original))
            os.remove(original)  # 模拟淘汰 unlink
            data = fh.read()
            self.assertTrue(len(data) == size and len(data) > 0)
        # 上下文退出后临时硬链接已清理
        leftovers = [n for n in os.listdir(settings.bundles_dir)
                     if n.startswith(".dl-")]
        self.assertEqual(leftovers, [])

        # 410：淘汰后再请求
        db.mark_bundle_gone(row["id"])
        with self.assertRaises(bundles.BundleUnavailable) as ctx:
            with bundles.open_for_download(run_ready):
                pass
        self.assertEqual(ctx.exception.status_code, 410)
        self.assertIn("淘汰", ctx.exception.detail)

    def test_prepare_failure_is_isolated_and_recorded(self) -> None:
        """git bundle 失败：登记 FAILED、不抛出，队列结论不受影响。"""
        item = self._item(1)
        run_id = self._start_run(item)
        fake = subprocess.CompletedProcess(
            args=["git"], returncode=1, stdout="", stderr="boom")
        with mock.patch.object(git_tools, "run_git", return_value=fake):
            bundles.prepare_for_failed_run(
                run_id, item["id"], self.repo, self.commit)  # 不应抛异常
        row = db.get_bundle_by_run(run_id)
        self.assertEqual(row["status"], db.BUNDLE_FAILED)
        self.assertIn("boom", row["error"])
        self.assertEqual(
            [n for n in os.listdir(settings.bundles_dir)
             if n.endswith(".bundle")], [])

    def test_cleanup_orphan_files(self) -> None:
        item = self._item(1)
        run_id = self._start_run(item)
        bundles.prepare_for_failed_run(
            run_id, item["id"], self.repo, self.commit)
        stray = os.path.join(settings.bundles_dir, "stray.bundle")
        open(stray, "w").close()
        bundles.cleanup_orphan_files()
        self.assertFalse(os.path.exists(stray))
        ready = db.list_recent_ready_bundles(10)
        self.assertTrue(os.path.isfile(ready[0]["file_path"]))

    def test_worker_wiring_failed_creates_bundle_conflict_does_not(self) -> None:
        """worker 失败终态触发 bundle 准备；冲突路径不触发。"""
        worker = Worker()

        # 测试失败 -> 应调用 prepare_for_failed_run
        item = db.create_item("feature-bad", "b" * 40)
        base = "11111111" * 5
        result = "22222222" * 5
        bad_test = TestResult(False, "AssertionError: 1 != 2", "sh run_tests.sh")
        with mock.patch.object(git_tools, "main_head", return_value=base), \
             mock.patch.object(git_tools, "branch_head",
                               return_value=item["commit_sha"]), \
             mock.patch.object(git_tools, "create_worktree",
                               return_value="/tmp/wt-fake"), \
             mock.patch.object(git_tools, "remove_worktree"), \
             mock.patch.object(git_tools, "merge_in_worktree",
                               return_value=git_tools.MergeOutcome(True, result)), \
             mock.patch("app.worker.run_tests", return_value=bad_test), \
             mock.patch("app.worker.bundles.prepare_for_failed_run") as prep:
            worker.tick()
            prep.assert_called_once()
            self.assertEqual(prep.call_args.args[0],
                             db.list_runs(item["id"])[0]["id"])  # run_id
        self.assertEqual(db.get_item(item["id"])["status"], db.FAILED)

        # 冲突 -> 不应调用 bundle 准备
        item2 = db.create_item("feature-conflict", "c" * 40)
        with mock.patch.object(git_tools, "main_head", return_value=base), \
             mock.patch.object(git_tools, "branch_head",
                               return_value=item2["commit_sha"]), \
             mock.patch.object(git_tools, "create_worktree",
                               return_value="/tmp/wt-fake2"), \
             mock.patch.object(git_tools, "remove_worktree"), \
             mock.patch.object(git_tools, "merge_in_worktree",
                               return_value=git_tools.MergeOutcome(
                                   False, None, reason="冲突")), \
             mock.patch("app.worker.bundles.prepare_for_failed_run") as prep:
            worker.tick()
            prep.assert_not_called()
        self.assertEqual(db.get_item(item2["id"])["status"], db.CONFLICT)


if __name__ == "__main__":
    unittest.main()
