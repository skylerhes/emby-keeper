"""Tests for the configurable MongoDB database name (EK_MONGODB_DATABASE).

回归 2026-12-01: 库名曾硬编码为 "embykeeper"。ct8.pl/DevilWEB 这类
托管 MongoDB 建库时会自动加账号前缀，实际库名是 mo53221_embykeep
（还被截短了），用户也没有 embykeeper 库的权限，启动时读配置报
not authorized (code 13)，后端直接退出。库名现在可由环境变量
EK_MONGODB_DATABASE 指定，默认仍为 embykeeper，不影响已有部署；
cache.py 也改用同一常量，不再硬编码 .embykeeper。

注意：库名在模块导入时求值，所以环境变量的用例走子进程验证，
不用 importlib.reload——reload 会重建 ConfigSourceError 等类，
导致已导入它的模块 except 不到新类，拖垮 test_storage。
"""

import os
import subprocess
import sys
import unittest
from unittest.mock import MagicMock, patch

import embykeeper.cache as cache_module

_CODE = (
    "import os, sys; "
    "sys.path.insert(0, os.getcwd()); "
    "from embykeeper.config_source import MONGODB_DATABASE; "
    "print(MONGODB_DATABASE)"
)


def _db_in_subprocess(env_value):
    env = dict(os.environ)
    env.pop("EK_MONGODB_DATABASE", None)
    if env_value is not None:
        env["EK_MONGODB_DATABASE"] = env_value
    proc = subprocess.run(
        [sys.executable, "-c", _CODE],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout.strip()


class TestMongoDatabaseName(unittest.TestCase):
    def test_default_database_is_embykeeper(self):
        """不设环境变量时默认仍为 embykeeper。"""
        self.assertEqual(_db_in_subprocess(None), "embykeeper")

    def test_env_var_overrides_database(self):
        """EK_MONGODB_DATABASE 指定实际库名。"""
        self.assertEqual(_db_in_subprocess("mo53221_embykeep"), "mo53221_embykeep")

    def test_blank_env_var_falls_back_to_default(self):
        """环境变量为空白时回落到 embykeeper。"""
        self.assertEqual(_db_in_subprocess("   "), "embykeeper")

    def test_cache_uses_configured_database(self):
        """Cache 用同一常量选库，不再硬编码 .embykeeper。"""
        fake_client = MagicMock()
        fake_db = fake_client["mo53221_embykeep"]
        fake_config = MagicMock()
        fake_config.mongodb = "mongodb://u:p@h:27017/mo53221_embykeep?authSource=mo53221_embykeep"
        with (
            patch.object(cache_module, "MONGODB_DATABASE", "mo53221_embykeep"),
            patch.object(cache_module, "config", fake_config),
            patch("pymongo.MongoClient", return_value=fake_client),
        ):
            cache = cache_module.Cache()
        fake_client.__getitem__.assert_called_with("mo53221_embykeep")
        self.assertIs(cache._collection, fake_db.cache)

    def test_cache_default_database_is_embykeeper(self):
        """默认情况下 Cache 仍用 embykeeper 库。"""
        fake_client = MagicMock()
        fake_config = MagicMock()
        fake_config.mongodb = "mongodb://u:p@h:27017/embykeeper?authSource=embykeeper"
        with (
            patch.object(cache_module, "MONGODB_DATABASE", "embykeeper"),
            patch.object(cache_module, "config", fake_config),
            patch("pymongo.MongoClient", return_value=fake_client),
        ):
            cache_module.Cache()
        fake_client.__getitem__.assert_called_with("embykeeper")


if __name__ == "__main__":
    unittest.main()
