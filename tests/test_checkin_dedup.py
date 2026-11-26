"""Tests for the check-in fixes (2026-11-26).

1. 已签到关键词: "今日已签到" 被识别为已签到 (NONEED), 不再重试、不走智能回答。
   回归: Storm 机器人的回复 "今日已签到, 请明天再来~" 没被内置 checked
   关键词 ("只能","已经","过了","签过","明日再来","重复签到") 认出来,
   走了智能回答才停下, 每遍都算它失败。
   注意: 没有加 "明天再来" —— on_text 里 checked 分支在 success 分支之前,
   成功消息里若带 "明天再来" 会被误判为已签到; "今日已签到" 无此风险。
2. 定时批量一天只跑一次: 同一账号同一天第二次定时批量被跳过 (不建任务),
   手动触发仍能执行; 第二天定时批量能正常执行; 批量跑完后日期标记被写下。
   回归: 24 个站的批量签到一天跑了 5 遍 (5 次 "签到部分失败" 汇总),
   每个站的命令都被发了 5 次。执行层之前没有当天去重, 全靠调度器一天一次。
"""

import asyncio
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

try:
    import embykeeper.runinfo as runinfo
    import embykeeper.schedule as schedule_module
    import embykeeper.telegram.checkin_main as checkin_main
    from embykeeper.runinfo import RunContext, RunStatus
    from embykeeper.schema import TelegramAccount
    from embykeeper.telegram.checkin_main import (
        CheckinerManager,
        _AccountState,
        _last_batch_date_key,
    )
    from embykeeper.telegram.checkiner._base import BotCheckin

    _BACKEND_AVAILABLE = True
except Exception:  # pragma: no cover - missing backend deps
    _BACKEND_AVAILABLE = False


class _FakeCache:
    """内存假 cache: get/set, 供去重标记和 RunContext.save 用。"""

    def __init__(self):
        self.store = {}

    def get(self, key, default=None):
        return self.store.get(key, default)

    def set(self, key, value):
        self.store[key] = value

    def delete(self, key):
        self.store.pop(key, None)

    def find_by_prefix_values(self, prefix):
        return {k: v for k, v in self.store.items() if k.startswith(prefix)}

    def delete_many(self, keys):
        for k in keys:
            self.store.pop(k, None)


class _TestCheckin(BotCheckin):
    """最小签到器: 不覆盖 checked 关键词, 走内置 default_keywords。"""

    name = "Test"
    bot_username = "test_bot"
    bot_checkin_cmd = "/sign"


def _make_checkin(ctx):
    client = MagicMock()
    client.me.full_name = "Test User"
    return _TestCheckin(client, context=ctx)


def _make_manager_with_state(phone="+8613800000000"):
    manager = CheckinerManager()
    account = TelegramAccount(phone=phone)
    state = _AccountState(account=account)
    manager._accounts[phone] = state
    return manager, state


def _today():
    return datetime.now().strftime("%Y-%m-%d")


def _yesterday():
    return (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend dependencies not installed")
class TestCheckedKeyword(unittest.IsolatedAsyncioTestCase):
    async def test_today_checked_in_recognized_as_need(self):
        """含 "今日已签到" 的回复被识别为已签到 (NONEED), 不重试、不走智能回答。"""
        fake_cache = _FakeCache()
        ctx = RunContext.prepare("test checkin")
        checkin = _make_checkin(ctx)
        with (
            patch.object(runinfo, "cache", fake_cache),
            patch.object(checkin, "retry", new=AsyncMock()) as mock_retry,
            patch.object(checkin, "on_unexpected_text", new=AsyncMock()) as mock_unexpected,
        ):
            await checkin.on_text(MagicMock(), "📅 今日已签到，请明天再来~ 💎 当前总积分：57")
        self.assertEqual(ctx.status, RunStatus.NONEED)
        self.assertTrue(checkin.finished.is_set())
        self.assertEqual(checkin.current_retries, 0)
        mock_retry.assert_not_awaited()
        mock_unexpected.assert_not_awaited()

    async def test_tomorrow_alone_is_not_checked(self):
        """只有 "明天再来" (不含 "今日已签到") 时不认作已签到。

        记录刻意不加 "明天再来" 的原因: checked 分支在 success 分支之前,
        成功消息里若带 "明天再来" 会被误判为已签到。这里只要求它不走
        checked 分支 (不返回 NONEED), 而是落到智能回答兜底。
        """
        fake_cache = _FakeCache()
        ctx = RunContext.prepare("test checkin")
        checkin = _make_checkin(ctx)
        with (
            patch.object(runinfo, "cache", fake_cache),
            patch.object(checkin, "on_unexpected_text", new=AsyncMock()) as mock_unexpected,
        ):
            await checkin.on_text(MagicMock(), "请明天再来")
        self.assertNotEqual(ctx.status, RunStatus.NONEED)
        mock_unexpected.assert_awaited_once()

    async def test_success_still_recognized(self):
        """成功消息仍被识别为成功 (补关键词没有破坏 success 分支)。"""
        fake_cache = _FakeCache()
        ctx = RunContext.prepare("test checkin")
        checkin = _make_checkin(ctx)
        with patch.object(runinfo, "cache", fake_cache):
            await checkin.on_text(MagicMock(), "签到成功！获得 5 积分，当前总积分 62")
        self.assertEqual(ctx.status, RunStatus.SUCCESS)


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend dependencies not installed")
class TestBatchDedup(unittest.IsolatedAsyncioTestCase):
    async def test_scheduled_skipped_when_ran_today(self):
        """同一账号同一天第二次定时批量被跳过 (不建任务、不发命令)。"""
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        fake_cache.set(_last_batch_date_key(state.account.phone), _today())
        ctx = RunContext.prepare("test batch")
        with (
            patch.object(checkin_main, "cache", fake_cache),
            patch.object(runinfo, "cache", fake_cache),
        ):
            result = manager._start_account_task(state, ctx, instant=False)
        self.assertIsNone(result)
        self.assertIsNone(state.task)

    async def test_manual_runs_even_when_ran_today(self):
        """手动触发不受去重限制: 今天已跑过, 手动仍能执行。"""
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        fake_cache.set(_last_batch_date_key(state.account.phone), _today())
        ctx = RunContext.prepare("test batch")
        with (
            patch.object(checkin_main, "cache", fake_cache),
            patch.object(runinfo, "cache", fake_cache),
            patch.object(manager, "_run_account_task", new=AsyncMock()) as mock_run,
        ):
            task = manager._start_account_task(state, ctx, instant=True)
            self.assertIsNotNone(task)
            await task
        mock_run.assert_awaited_once()

    async def test_scheduled_runs_when_no_marker(self):
        """没有标记时定时批量正常执行。"""
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        ctx = RunContext.prepare("test batch")
        with (
            patch.object(checkin_main, "cache", fake_cache),
            patch.object(runinfo, "cache", fake_cache),
            patch.object(manager, "_run_account_task", new=AsyncMock()) as mock_run,
        ):
            task = manager._start_account_task(state, ctx, instant=False)
            self.assertIsNotNone(task)
            await task
        mock_run.assert_awaited_once()

    async def test_scheduled_runs_next_day(self):
        """第二天 (标记是昨天) 定时批量能正常执行。"""
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        fake_cache.set(_last_batch_date_key(state.account.phone), _yesterday())
        ctx = RunContext.prepare("test batch")
        with (
            patch.object(checkin_main, "cache", fake_cache),
            patch.object(runinfo, "cache", fake_cache),
            patch.object(manager, "_run_account_task", new=AsyncMock()) as mock_run,
        ):
            task = manager._start_account_task(state, ctx, instant=False)
            self.assertIsNotNone(task)
            await task
        mock_run.assert_awaited_once()

    async def test_scheduler_func_skip_is_awaitable(self):
        """去重跳过时调度器的 func 返回可 await 的对象, 不报错。

        回归: func 返回 None 时 Scheduler.schedule 里
        asyncio.shield(None) 会报 TypeError。跳过时 func 应收尾 ctx
        为 NONEED, 并返回一个立即完成的 awaitable。
        """
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        fake_cache.set(_last_batch_date_key(state.account.phone), _today())
        ctx = RunContext.prepare("test batch")
        with (
            patch.object(checkin_main, "cache", fake_cache),
            patch.object(runinfo, "cache", fake_cache),
            # Scheduler.__init__ 只读 config.debug_cron, 用假配置绕过 "config not loaded"。
            patch.object(schedule_module, "config", SimpleNamespace(debug_cron=False)),
        ):
            scheduler = manager._build_account_scheduler(
                state.account.phone, "1", "<11:00AM,11:00PM>"
            )
            result = scheduler.func(ctx)
            self.assertIsNotNone(result)
            await asyncio.shield(result)
        self.assertEqual(ctx.status, RunStatus.NONEED)
        self.assertIsNotNone(ctx.end_time)

    async def _run_one_batch(self, manager, state, ctx, fake_cache, instant):
        """用 mock 跑一次真实的 _run_account (一个站成功), 返回后可查标记。"""
        client = MagicMock()
        client.me.full_name = "Test User"
        result_ctx = RunContext(id="SITE01", description="TestSite", status=RunStatus.SUCCESS)
        mock_checkiner = MagicMock()
        mock_checkiner.name = "TestSite"
        mock_config = MagicMock()
        mock_config.concurrency = 1
        mock_spec = MagicMock()

        async def _fake_reconcile(state_, ctx_, client_, log_):
            # 往 batch_results 里放一条成功结果, 不启动 batch_tasks (循环直接 break)。
            state_.batch_results["site"] = (mock_checkiner, result_ctx)

        with (
            patch.object(checkin_main, "cache", fake_cache),
            patch.object(runinfo, "cache", fake_cache),
            patch.object(
                CheckinerManager,
                "_build_batch_specs",
                return_value=([mock_spec], [mock_spec], {"site"}, mock_config),
            ),
            patch.object(
                CheckinerManager,
                "_reconcile_running_account",
                new=AsyncMock(side_effect=_fake_reconcile),
            ),
            patch.object(checkin_main, "Link") as mock_link_cls,
        ):
            mock_link_cls.return_value.auth = AsyncMock(return_value=True)
            state.instant = instant
            await manager._run_account(ctx, state, client)

    async def test_marker_written_after_scheduled_batch(self):
        """定时批量跑完后日期标记被写下 (今天)。"""
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        ctx = RunContext.prepare("test batch")
        await self._run_one_batch(manager, state, ctx, fake_cache, instant=False)
        self.assertEqual(
            fake_cache.get(_last_batch_date_key(state.account.phone)), _today()
        )
        self.assertEqual(ctx.status, RunStatus.SUCCESS)

    async def test_marker_not_written_after_manual_batch(self):
        """手动批量跑完后不写日期标记 (不挡当天的定时签到)。"""
        fake_cache = _FakeCache()
        manager, state = _make_manager_with_state()
        ctx = RunContext.prepare("test batch")
        await self._run_one_batch(manager, state, ctx, fake_cache, instant=True)
        self.assertIsNone(fake_cache.get(_last_batch_date_key(state.account.phone)))
        self.assertEqual(ctx.status, RunStatus.SUCCESS)


if __name__ == "__main__":
    unittest.main()
