"""Tests for next-checkin-time display and scheduler batch run records (2026-11-26).

任务 1: Telegram 账号列表显示下次签到时间。
  调度器把下次时间存在缓存键 scheduler.checkiner.{phone} 里
  (值 {"config_hash": ..., "next_time": <ISO>, "description": ...}),
  账号列表接口要把它返回, 前端在每张账号卡片上显示。
  回归: 面板上看不到每个账号下次什么时候签到。

任务 2: 调度器自动跑的批量出现在任务记录里。
  原因: 调度器的 on_next_time 用 parent_ids=[account_ctx.id, date_ctx.id]
  建批量上下文, 而任务记录页的 list_top_level_runs 只列顶层
  (not ctx.parent_ids), 所以调度器批量永远被过滤掉; 手动签到和
  run_all 建批量上下文时不带 parent_ids, 所以能看到。
  另外调度器这条路从不调 ctx.start(), start_time 一直是空,
  结束时 duration 也算不出来。
  修复: on_next_time 建批量上下文时不带 parent_ids (保持顶层, 与
  手动/run_all 一致); _run_account 开始跑时调 ctx.start()。
"""

import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

try:
    import embykeeper.api.telegram as telegram_api
    import embykeeper.runinfo as runinfo
    import embykeeper.schedule as schedule_module
    import embykeeper.telegram.checkin_main as checkin_main
    from embykeeper.runinfo import RunContext, RunStatus
    from embykeeper.schema import TelegramAccount
    from embykeeper.telegram.checkin_main import CheckinerManager

    _BACKEND_AVAILABLE = True
except Exception:  # pragma: no cover - missing backend deps
    _BACKEND_AVAILABLE = False


class _FakeCache:
    """内存假 cache: get/set, 供调度器缓存键和 RunContext.save 用。"""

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


def _future_iso(hours=5):
    return (datetime.now() + timedelta(hours=hours)).isoformat()


def _past_iso(hours=5):
    return (datetime.now() - timedelta(hours=hours)).isoformat()


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend deps missing")
class TestNextCheckinTime(unittest.TestCase):
    def test_cache_has_next_time_returns_it(self):
        """缓存里有下次时间时, 账号序列化返回它。"""
        phone = "+8613800000000"
        fake_cache = _FakeCache()
        fake_cache.set(
            f"scheduler.checkiner.{phone}",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        account = TelegramAccount(phone=phone)
        with patch.object(telegram_api, "cache", fake_cache):
            with patch.object(runinfo, "cache", fake_cache):
                result = telegram_api._serialize_account(account)
        self.assertIsNotNone(result["next_checkin_time"])
        self.assertEqual(result["next_checkin_time"], fake_cache.get(f"scheduler.checkiner.{phone}")["next_time"])

    def test_cache_missing_returns_none(self):
        """缓存里没有下次时间时, 返回空。"""
        phone = "+8613800000001"
        fake_cache = _FakeCache()
        account = TelegramAccount(phone=phone)
        with patch.object(telegram_api, "cache", fake_cache):
            with patch.object(runinfo, "cache", fake_cache):
                result = telegram_api._serialize_account(account)
        self.assertIsNone(result["next_checkin_time"])

    def test_past_next_time_returns_none(self):
        """缓存里的下次时间已过期时, 返回空 (不等同于下次签到)。"""
        phone = "+8613800000002"
        fake_cache = _FakeCache()
        fake_cache.set(
            f"scheduler.checkiner.{phone}",
            {"config_hash": "abc", "next_time": _past_iso(5), "description": "x"},
        )
        account = TelegramAccount(phone=phone)
        with patch.object(telegram_api, "cache", fake_cache):
            with patch.object(runinfo, "cache", fake_cache):
                result = telegram_api._serialize_account(account)
        self.assertIsNone(result["next_checkin_time"])

    def test_bulk_fetch_returns_all_phones(self):
        """按手机号逐个 cache.get 取回全部账号的下次时间。

        不用 find_by_prefix_values 做前缀扫描: MongoDB 从这台 VPS
        访问很慢, 前缀扫描经常撞上 3 秒硬超时返回空, 页面就一直
        显示“未安排”。逐个按 _id 查单个文档走索引, 快得多。
        """
        fake_cache = _FakeCache()
        fake_cache.set(
            "scheduler.checkiner.+8613800000010",
            {"config_hash": "a", "next_time": _future_iso(3), "description": "x"},
        )
        fake_cache.set(
            "scheduler.checkiner.+8613800000011",
            {"config_hash": "b", "next_time": _future_iso(8), "description": "y"},
        )
        with patch.object(telegram_api, "cache", fake_cache):
            result = telegram_api._get_next_checkin_times(
                ["+8613800000010", "+8613800000011", "+8613800000012"]
            )
        self.assertEqual(set(result.keys()), {"+8613800000010", "+8613800000011"})
        self.assertEqual(result["+8613800000010"], fake_cache.get("scheduler.checkiner.+8613800000010")["next_time"])

    def test_bulk_fetch_empty_phones_returns_empty(self):
        """没有手机号时返回空, 不调缓存。"""
        fake_cache = _FakeCache()
        fake_cache.set(
            "scheduler.checkiner.+8613800000020",
            {"config_hash": "z", "next_time": _future_iso(4), "description": "x"},
        )
        with patch.object(telegram_api, "cache", fake_cache):
            self.assertEqual(telegram_api._get_next_checkin_times([]), {})
            self.assertEqual(telegram_api._get_next_checkin_times(None), {})


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend deps missing")
class TestSchedulerBatchInRuninfo(unittest.TestCase):
    def test_on_next_time_ctx_is_top_level(self):
        """调度器 on_next_time 建的批量上下文不带 parent_ids, 保持顶层。

        回归: 之前带 parent_ids=[account_ctx.id, date_ctx.id],
        list_top_level_runs 只列 not parent_ids 的, 所以调度器批量
        永远不在任务记录页出现。
        """
        phone = "+8613800000000"
        fake_cache = _FakeCache()
        manager = CheckinerManager()
        try:
            # Scheduler.__init__ 读 config.debug_cron, 测试里配置未加载,
            # 用 debug_cron=False 的替身绕过 (与生产默认一致)。
            with patch.object(schedule_module, "config", SimpleNamespace(debug_cron=False)):
                scheduler = manager._build_account_scheduler(phone, "1", "<11:00AM,11:00PM>")
            # finish() 会调 cache.set 落盘, 用假 cache 避免连真实 MongoDB。
            with patch.object(runinfo, "cache", fake_cache):
                ctx = scheduler.on_next_time(datetime.now() + timedelta(days=1))
                try:
                    self.assertEqual(ctx.description, f"{phone} 账号签到")
                    self.assertEqual(list(ctx.parent_ids), [])
                finally:
                    if not ctx.end_time:
                        ctx.finish(RunStatus.CANCELLED, "测试收尾")
        finally:
            manager.close()

    def test_scheduler_batch_visible_in_list_all_after_start_and_finish(self):
        """调度器批量开始并跑完后, list_all() 里能查到这条顶层记录。

        且 start_time / duration 正常 (之前从不调 ctx.start(),
        start_time 一直是空, duration 算不出来)。
        """
        phone = "+8613800000000"
        fake_cache = _FakeCache()
        manager = CheckinerManager()
        try:
            with patch.object(schedule_module, "config", SimpleNamespace(debug_cron=False)):
                scheduler = manager._build_account_scheduler(phone, "1", "<11:00AM,11:00PM>")
            with patch.object(runinfo, "cache", fake_cache):
                ctx = scheduler.on_next_time(datetime.now() + timedelta(days=1))
                # 模拟 _run_account 开始跑: 调 ctx.start()。
                ctx.start()
                self.assertIsNotNone(ctx.start_time)
                ctx.finish(RunStatus.SUCCESS, "签到成功")
                self.assertIsNotNone(ctx.end_time)
                self.assertIsNotNone(ctx.duration)
                self.assertGreaterEqual(ctx.duration, 0)

                all_contexts = RunContext.list_all()
                found = [c for c in all_contexts if c.id == ctx.id]
                self.assertEqual(len(found), 1)
                # 顶层: 任务记录页的 list_top_level_runs 会列出它。
                self.assertEqual(list(found[0].parent_ids), [])
                self.assertEqual(found[0].description, f"{phone} 账号签到")
        finally:
            manager.close()


if __name__ == "__main__":
    unittest.main()
