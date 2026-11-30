"""Tests for Emby/Subsonic next-keepalive-time display (2026-11-30).

Emby/Subsonic 账号页面显示每账号的“下次保活”时间。
  调度器把下次时间存在缓存键里 (值 {"config_hash": ..., "next_time": <ISO>}):
  有独立时间表 (自己设了 time_range/interval_days) 的账号用自己的键
  scheduler.{emby,subsonic}.watch.{spec}, spec 是 username@name 或 host;
  没有独立时间表的启用账号共用统一键 scheduler.{emby,subsonic}.watch.global。
  账号列表接口要把时间返回, 前端在每张账号卡片上显示。
  回归: API 模式下 EmbyManager/SubsonicManager 从不启动, 计划保活从不
  运行, 页面永远显示“未安排” (与之前签到调度器同一个毛病, 见 cli.py)。

读缓存时按账号逐个 cache.get (按 _id 查单个文档, 走索引, 快),
不用 find_by_prefix_values 做前缀扫描——MongoDB 从这台 VPS
访问很慢 (ping 1.56s), 前缀扫描经常撞上 3 秒硬超时返回空。
"""

import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

try:
    import embykeeper.api.emby as emby_api
    import embykeeper.api.subsonic as subsonic_api
    from embykeeper.schema import EmbyAccount, SubsonicAccount

    _BACKEND_AVAILABLE = True
except Exception:  # pragma: no cover - missing backend deps
    _BACKEND_AVAILABLE = False


class _FakeCache:
    """内存假 cache: get/set, 供调度器缓存键用。"""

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
            self.store.pop(key, None)


def _future_iso(hours=5):
    return (datetime.now() + timedelta(hours=hours)).isoformat()


def _past_iso(hours=5):
    return (datetime.now() - timedelta(hours=hours)).isoformat()


def _make_account(account_id, username, time_range=None, interval_days=None, enabled=True):
    return EmbyAccount(
        url="http://127.0.0.1:8096",
        username=username,
        password="x",
        id=account_id,
        time_range=time_range,
        interval_days=interval_days,
        enabled=enabled,
    )


def _serialize(account, fake_cache, next_keepalive_times=None):
    """调 _serialize_account, 只传空 contexts/maps, 缓存用假的。"""
    with patch.object(emby_api, "cache", fake_cache):
        return emby_api._serialize_account(
            account,
            contexts=[],
            cache_maps={},
            child_counts={},
            next_keepalive_times=next_keepalive_times,
        )


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend deps missing")
class TestNextKeepaliveTime(unittest.TestCase):
    def test_independent_account_future_time_returns_it(self):
        """独立时间表账号: 缓存里有未来时间时, 序列化返回它。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1", time_range="<11:00AM,11:00PM>")
        fake_cache.set(
            "scheduler.emby.watch.u1@127.0.0.1",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        result = _serialize(account, fake_cache)
        self.assertIsNotNone(result["next_keepalive"])
        self.assertEqual(
            result["next_keepalive"],
            fake_cache.get("scheduler.emby.watch.u1@127.0.0.1")["next_time"],
        )

    def test_past_next_time_returns_none(self):
        """缓存里的下次时间已过期时, 返回空 (不等同于下次保活)。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1", time_range="<11:00AM,11:00PM>")
        fake_cache.set(
            "scheduler.emby.watch.u1@127.0.0.1",
            {"config_hash": "abc", "next_time": _past_iso(5), "description": "x"},
        )
        result = _serialize(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_cache_missing_returns_none(self):
        """缓存里没有下次时间时, 返回空。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1", time_range="<11:00AM,11:00PM>")
        result = _serialize(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_unified_account_reads_global_key(self):
        """没有独立时间表的启用账号走统一键 scheduler.emby.watch.global。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1")
        fake_cache.set(
            "scheduler.emby.watch.global",
            {"config_hash": "g", "next_time": _future_iso(7), "description": "x"},
        )
        result = _serialize(account, fake_cache)
        self.assertEqual(
            result["next_keepalive"],
            fake_cache.get("scheduler.emby.watch.global")["next_time"],
        )

    def test_unified_account_ignores_own_spec_key(self):
        """统一账号不读自己的 spec 键: 只有 spec 键有时间时返回空。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1")
        fake_cache.set(
            "scheduler.emby.watch.u1@127.0.0.1",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        result = _serialize(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_disabled_account_returns_none(self):
        """禁用账号没有排程, 即使缓存里有时间也返回空。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1", time_range="<11:00AM,11:00PM>", enabled=False)
        fake_cache.set(
            "scheduler.emby.watch.u1@127.0.0.1",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        result = _serialize(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_json_string_cache_value_parses(self):
        """缓存值是 JSON 字符串时也能解析 (不同缓存后端)。"""
        import json

        fake_cache = _FakeCache()
        account = _make_account("a1", "u1", interval_days="1")
        value = {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"}
        fake_cache.set("scheduler.emby.watch.u1@127.0.0.1", json.dumps(value))
        result = _serialize(account, fake_cache)
        self.assertEqual(result["next_keepalive"], value["next_time"])

    def test_bulk_fetch_returns_all_accounts(self):
        """按账号逐个 cache.get 取回全部账号的下次保活时间。

        独立账号走自己的 spec 键, 统一账号走 global 键, 禁用账号
        和过期时间不返回。
        """
        fake_cache = _FakeCache()
        independent = _make_account("a1", "u1", time_range="<11:00AM,11:00PM>")
        unified = _make_account("a2", "u2")
        expired = _make_account("a3", "u3", interval_days="2")
        disabled = _make_account("a4", "u4", time_range="<11:00AM,11:00PM>", enabled=False)
        fake_cache.set(
            "scheduler.emby.watch.u1@127.0.0.1",
            {"config_hash": "a", "next_time": _future_iso(3), "description": "x"},
        )
        fake_cache.set(
            "scheduler.emby.watch.global",
            {"config_hash": "g", "next_time": _future_iso(8), "description": "x"},
        )
        fake_cache.set(
            "scheduler.emby.watch.u3@127.0.0.1",
            {"config_hash": "c", "next_time": _past_iso(2), "description": "x"},
        )
        fake_cache.set(
            "scheduler.emby.watch.u4@127.0.0.1",
            {"config_hash": "d", "next_time": _future_iso(4), "description": "x"},
        )
        with patch.object(emby_api, "cache", fake_cache):
            result = emby_api._get_next_keepalive_times(
                [independent, unified, expired, disabled]
            )
        self.assertEqual(set(result.keys()), {"a1", "a2"})
        self.assertEqual(
            result["a1"], fake_cache.get("scheduler.emby.watch.u1@127.0.0.1")["next_time"]
        )
        self.assertEqual(
            result["a2"], fake_cache.get("scheduler.emby.watch.global")["next_time"]
        )

    def test_bulk_fetch_empty_accounts_returns_empty(self):
        """没有账号时返回空, 不调缓存。"""
        fake_cache = _FakeCache()
        fake_cache.set(
            "scheduler.emby.watch.global",
            {"config_hash": "g", "next_time": _future_iso(4), "description": "x"},
        )
        with patch.object(emby_api, "cache", fake_cache):
            self.assertEqual(emby_api._get_next_keepalive_times([]), {})
            self.assertEqual(emby_api._get_next_keepalive_times(None), {})

    def test_serialize_uses_bulk_dict_when_provided(self):
        """列表接口一次取回的字典传进来时, 序列化直接用它, 不再读缓存。"""
        fake_cache = _FakeCache()
        account = _make_account("a1", "u1", time_range="<11:00AM,11:00PM>")
        # 缓存是空的, 但批量字典里有时间, 应该返回字典里的。
        bulk = {"a1": _future_iso(6)}
        result = _serialize(account, fake_cache, next_keepalive_times=bulk)
        self.assertEqual(result["next_keepalive"], bulk["a1"])


def _make_subsonic_account(account_id, username, time_range=None, interval_days=None, enabled=True):
    return SubsonicAccount(
        url="http://127.0.0.1:4040",
        username=username,
        password="x",
        id=account_id,
        time_range=time_range,
        interval_days=interval_days,
        enabled=enabled,
    )


def _serialize_subsonic(account, fake_cache, next_keepalive_times=None):
    """调 Subsonic 的 _serialize_account, 只传空 contexts/histories, 缓存用假的。"""
    with patch.object(subsonic_api, "cache", fake_cache):
        return subsonic_api._serialize_account(
            account,
            contexts=[],
            histories={},
            child_counts={},
            next_keepalive_times=next_keepalive_times,
        )


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend deps missing")
class TestSubsonicNextKeepaliveTime(unittest.TestCase):
    def test_independent_account_future_time_returns_it(self):
        """独立时间表账号: 缓存里有未来时间时, 序列化返回它。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account("s1", "s1", time_range="<11:00AM,11:00PM>")
        fake_cache.set(
            "scheduler.subsonic.watch.s1@127.0.0.1",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        result = _serialize_subsonic(account, fake_cache)
        self.assertIsNotNone(result["next_keepalive"])
        self.assertEqual(
            result["next_keepalive"],
            fake_cache.get("scheduler.subsonic.watch.s1@127.0.0.1")["next_time"],
        )

    def test_past_next_time_returns_none(self):
        """缓存里的下次时间已过期时, 返回空 (不等同于下次保活)。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account("s1", "s1", time_range="<11:00AM,11:00PM>")
        fake_cache.set(
            "scheduler.subsonic.watch.s1@127.0.0.1",
            {"config_hash": "abc", "next_time": _past_iso(5), "description": "x"},
        )
        result = _serialize_subsonic(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_cache_missing_returns_none(self):
        """缓存里没有下次时间时, 返回空。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account("s1", "s1", time_range="<11:00AM,11:00PM>")
        result = _serialize_subsonic(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_unified_account_reads_global_key(self):
        """没有独立时间表的启用账号走统一键 scheduler.subsonic.watch.global。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account("s1", "s1")
        fake_cache.set(
            "scheduler.subsonic.watch.global",
            {"config_hash": "g", "next_time": _future_iso(7), "description": "x"},
        )
        result = _serialize_subsonic(account, fake_cache)
        self.assertEqual(
            result["next_keepalive"],
            fake_cache.get("scheduler.subsonic.watch.global")["next_time"],
        )

    def test_unified_account_ignores_own_spec_key(self):
        """统一账号不读自己的 spec 键: 只有 spec 键有时间时返回空。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account("s1", "s1")
        fake_cache.set(
            "scheduler.subsonic.watch.s1@127.0.0.1",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        result = _serialize_subsonic(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_disabled_account_returns_none(self):
        """禁用账号没有排程, 即使缓存里有时间也返回空。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account(
            "s1", "s1", time_range="<11:00AM,11:00PM>", enabled=False
        )
        fake_cache.set(
            "scheduler.subsonic.watch.s1@127.0.0.1",
            {"config_hash": "abc", "next_time": _future_iso(5), "description": "x"},
        )
        result = _serialize_subsonic(account, fake_cache)
        self.assertIsNone(result["next_keepalive"])

    def test_bulk_fetch_returns_all_accounts(self):
        """按账号逐个 cache.get 取回全部账号的下次保活时间。

        独立账号走自己的 spec 键, 统一账号走 global 键, 禁用账号
        和过期时间不返回。
        """
        fake_cache = _FakeCache()
        independent = _make_subsonic_account("s1", "s1", time_range="<11:00AM,11:00PM>")
        unified = _make_subsonic_account("s2", "s2")
        expired = _make_subsonic_account("s3", "s3", interval_days="2")
        disabled = _make_subsonic_account(
            "s4", "s4", time_range="<11:00AM,11:00PM>", enabled=False
        )
        fake_cache.set(
            "scheduler.subsonic.watch.s1@127.0.0.1",
            {"config_hash": "a", "next_time": _future_iso(3), "description": "x"},
        )
        fake_cache.set(
            "scheduler.subsonic.watch.global",
            {"config_hash": "g", "next_time": _future_iso(8), "description": "x"},
        )
        fake_cache.set(
            "scheduler.subsonic.watch.s3@127.0.0.1",
            {"config_hash": "c", "next_time": _past_iso(2), "description": "x"},
        )
        fake_cache.set(
            "scheduler.subsonic.watch.s4@127.0.0.1",
            {"config_hash": "d", "next_time": _future_iso(4), "description": "x"},
        )
        with patch.object(subsonic_api, "cache", fake_cache):
            result = subsonic_api._get_next_keepalive_times(
                [independent, unified, expired, disabled]
            )
        self.assertEqual(set(result.keys()), {"s1", "s2"})
        self.assertEqual(
            result["s1"], fake_cache.get("scheduler.subsonic.watch.s1@127.0.0.1")["next_time"]
        )
        self.assertEqual(
            result["s2"], fake_cache.get("scheduler.subsonic.watch.global")["next_time"]
        )

    def test_bulk_fetch_empty_accounts_returns_empty(self):
        """没有账号时返回空, 不调缓存。"""
        fake_cache = _FakeCache()
        fake_cache.set(
            "scheduler.subsonic.watch.global",
            {"config_hash": "g", "next_time": _future_iso(4), "description": "x"},
        )
        with patch.object(subsonic_api, "cache", fake_cache):
            self.assertEqual(subsonic_api._get_next_keepalive_times([]), {})
            self.assertEqual(subsonic_api._get_next_keepalive_times(None), {})

    def test_serialize_uses_bulk_dict_when_provided(self):
        """列表接口一次取回的字典传进来时, 序列化直接用它, 不再读缓存。"""
        fake_cache = _FakeCache()
        account = _make_subsonic_account("s1", "s1", time_range="<11:00AM,11:00PM>")
        bulk = {"s1": _future_iso(6)}
        result = _serialize_subsonic(account, fake_cache, next_keepalive_times=bulk)
        self.assertEqual(result["next_keepalive"], bulk["s1"])


if __name__ == "__main__":
    unittest.main()
