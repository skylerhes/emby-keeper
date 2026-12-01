"""AdditionalParts 404 不应导致保活失败。

play() 里 GET /Videos/{id}/AdditionalParts 的返回值从未被使用
（下一行就被 PlaybackInfo 的结果覆盖），但 _request 遇到非 200
就抛 EmbyStatusError。有些视频服务端对 AdditionalParts 直接
返回 404，之前会耗尽重试次数导致整批保活失败。修复后这一步
失败也不致命，忽略后继续走 PlaybackInfo。
"""

import asyncio
import unittest
from unittest.mock import patch

from curl_cffi.requests import RequestsError

from embykeeper.emby.api import Emby, EmbyStatusError
from embykeeper.schema import EmbyAccount


class _FakeResponse:
    """最小的 _request 返回值：json()/aiter_content()/aclose()。"""

    def __init__(self, data=None):
        self._data = data or {}

    def json(self):
        return self._data

    async def aiter_content(self, chunk_size=1024):
        if False:
            yield b""

    async def aclose(self):
        return None


def _make_api():
    account = EmbyAccount(url="http://127.0.0.1:8096", username="u1", password="p", id="a1")
    api = Emby(account)
    api._user_id = "user1"
    return api


def _request_mock(*, additional_parts_ok=True, playback_info_ok=True):
    """按 path 分发 _request：AdditionalParts 可 404，PlaybackInfo 可失败。"""

    async def _fake(method, path, **kw):
        if "AdditionalParts" in path:
            if not additional_parts_ok:
                raise EmbyStatusError("访问失败: 异常 HTTP 代码 404 (URL = http://127.0.0.1:8096" + path + ")")
            return _FakeResponse({"Items": []})
        if "PlaybackInfo" in path:
            if not playback_info_ok:
                raise EmbyStatusError("访问失败: 异常 HTTP 代码 500 (URL = http://127.0.0.1:8096" + path + ")")
            return _FakeResponse(
                {"PlaySessionId": "ps1", "MediaSources": [{"Id": "ms1", "DirectStreamUrl": "http://x/stream"}]}
            )
        if "/stream" in path:
            # 流媒体拉流任务会无限循环拉取，让它立即失败以免空转。
            raise RequestsError("stream disabled in test")
        return _FakeResponse({})

    return _fake


class TestAdditionalParts404(unittest.IsolatedAsyncioTestCase):
    async def test_additional_parts_404_does_not_fail_play(self):
        """AdditionalParts 404 时 play() 应继续走 PlaybackInfo 并成功。"""
        api = _make_api()
        with (
            patch.object(Emby, "_request", side_effect=_request_mock(additional_parts_ok=False)),
            patch("embykeeper.emby.api.random.uniform", return_value=0.01),
        ):
            result = await asyncio.wait_for(api.play({"Id": 123, "Name": "Test Video"}, time=1), timeout=30)
        self.assertTrue(result)

    async def test_playback_info_failure_still_raises(self):
        """PlaybackInfo 失败时仍应抛错（修复没有把真正的错误也吞掉）。"""
        api = _make_api()
        with (
            patch.object(Emby, "_request", side_effect=_request_mock(playback_info_ok=False)),
            patch("embykeeper.emby.api.random.uniform", return_value=0.01),
        ):
            with self.assertRaises(EmbyStatusError):
                await asyncio.wait_for(api.play({"Id": 123, "Name": "Test Video"}, time=1), timeout=30)
