"""Tests for the config-callback leak fix (2026-11-26).

Root cause found from the repeated "下一次" / "已根据新的配置收敛签到任务"
logs: every call to the immediate-trigger / manual-checkin API created a new
CheckinerManager, and each one registered config callbacks in __init__ while
discarding the CallbackHandle, so the callbacks were never unregistered. One
config change then woke N leaked managers, each reconciling and logging the
same next time.

Fix: managers keep their CallbackHandles and expose close(); the trigger API
paths close the manager once its work is done. POST /runinfo/trigger also
gained the same require_auth dependency as the other write endpoints (before,
any process in the container reaching 127.0.0.1:8001 could trigger a full
check-in without credentials).
"""

import os
import unittest
from unittest.mock import patch

try:
    from embykeeper.config import CallbackHandle, config
    from embykeeper.emby.main import EmbyManager
    from embykeeper.subsonic.main import SubsonicManager
    from embykeeper.telegram.checkin_main import CheckinerManager

    _BACKEND_AVAILABLE = True
except Exception:  # pragma: no cover - missing backend deps
    _BACKEND_AVAILABLE = False


def _count(kind, key):
    return len(config._callbacks[kind].get(key, []))


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend dependencies not installed")
class TestCallbackHandle(unittest.TestCase):
    def test_unregister_removes_and_is_idempotent(self):
        callbacks = []

        def _cb():
            pass

        handle = CallbackHandle(callbacks, _cb)
        callbacks.append(_cb)
        handle.unregister()
        self.assertEqual(callbacks, [])
        handle.unregister()  # second call is a no-op, not an error
        self.assertEqual(callbacks, [])

    def test_context_manager_still_unregisters(self):
        callbacks = []

        def _cb():
            pass

        with CallbackHandle(callbacks, _cb):
            callbacks.append(_cb)
            self.assertEqual(callbacks, [_cb])
        self.assertEqual(callbacks, [])


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend dependencies not installed")
class TestManagerClose(unittest.TestCase):
    def _assert_close_removes_only_own_callbacks(self, make_manager, keys):
        # A callback registered before the manager must survive close().
        def _sentinel():
            pass

        sentinel_kind, sentinel_key = keys[0]
        sentinel_handle = (
            config.on_list_change(sentinel_key, _sentinel)
            if sentinel_kind == "list_change"
            else config.on_change(sentinel_key, _sentinel)
        )
        before = {(kind, key): _count(kind, key) for kind, key in keys}
        try:
            manager = make_manager()
            try:
                for kind, key in keys:
                    self.assertEqual(_count(kind, key), before[(kind, key)] + 1)
                manager.close()
                for kind, key in keys:
                    self.assertEqual(_count(kind, key), before[(kind, key)])
                manager.close()  # second close is a no-op
                for kind, key in keys:
                    self.assertEqual(_count(kind, key), before[(kind, key)])
            finally:
                # Never leak test managers into the global registry.
                manager.close()
            # The pre-existing sentinel callback is untouched by close().
            self.assertIn(_sentinel, config._callbacks[sentinel_kind][sentinel_key])
        finally:
            sentinel_handle.unregister()

    def test_checkiner_manager_close(self):
        self._assert_close_removes_only_own_callbacks(
            CheckinerManager,
            [
                ("list_change", "telegram.account"),
                ("change", "checkiner"),
                ("change", "site.checkiner"),
            ],
        )

    def test_emby_manager_close(self):
        self._assert_close_removes_only_own_callbacks(
            EmbyManager,
            [
                ("list_change", "emby.account"),
                ("change", "emby.enabled"),
                ("change", "emby.time_range"),
                ("change", "emby.interval_days"),
                ("change", "emby.concurrency"),
            ],
        )

    def test_subsonic_manager_close(self):
        self._assert_close_removes_only_own_callbacks(
            SubsonicManager,
            [
                ("list_change", "subsonic.account"),
                ("change", "subsonic.enabled"),
                ("change", "subsonic.time_range"),
                ("change", "subsonic.interval_days"),
                ("change", "subsonic.concurrency"),
            ],
        )


@unittest.skipUnless(_BACKEND_AVAILABLE, "backend dependencies not installed")
class TestTriggerRequiresAuth(unittest.TestCase):
    def test_trigger_without_credentials_is_401_when_webpass_set(self):
        """POST /runinfo/trigger used to have no auth at all."""
        from fastapi.testclient import TestClient

        from embykeeper.api import create_app

        app = create_app()
        with patch.dict(os.environ, {"EK_WEBPASS": "test-only-password"}):
            with TestClient(app, raise_server_exceptions=False) as client:
                resp = client.post("/api/runinfo/trigger?type=checkin")
        self.assertEqual(resp.status_code, 401)

    def test_other_mutating_posts_without_credentials_are_401_when_webpass_set(self):
        """Cancel / cancel-all / cache-clear mutate state too, so they get the same auth.

        Auth runs as a dependency before the endpoint body, so even a
        nonexistent run_id must answer 401 (not 404) without credentials.
        """
        from fastapi.testclient import TestClient

        from embykeeper.api import create_app

        app = create_app()
        with patch.dict(os.environ, {"EK_WEBPASS": "test-only-password"}):
            with TestClient(app, raise_server_exceptions=False) as client:
                for method, path in [
                    ("POST", "/api/runinfo/does-not-exist/cancel"),
                    ("POST", "/api/runinfo/cancel_all"),
                    ("POST", "/api/runinfo/cache/clear"),
                ]:
                    resp = client.request(method, path)
                    self.assertEqual(resp.status_code, 401, path)


if __name__ == "__main__":
    unittest.main()
