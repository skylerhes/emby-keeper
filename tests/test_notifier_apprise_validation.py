"""通知设置保存时，Apprise 的 Telegram Bot 地址必须带收件人。

背景: 用户把 Apprise 地址只填了 Bot token（tgram://<token>），面板显示
“Apprise 推送已启用”，但一条通知都收不到。原因是 Apprise 的 Telegram
插件解析后目标列表为空，发送时直接返回失败
（“There were not Telegram chat_ids to notify.”），而“通知账号”字段
在选 Apprise 方式时根本不参与发送。保存时校验并给出明确提示，
避免静默失败。
"""

import unittest

from fastapi import HTTPException

from embykeeper.api.config import _validate_notifier_apprise_uri


class TestNotifierAppriseUriValidation(unittest.TestCase):
    def test_tgram_without_target_rejected(self):
        """tgram 地址没有收件人时，保存应报 400 并说明怎么补。"""
        with self.assertRaises(HTTPException) as ctx:
            _validate_notifier_apprise_uri(
                "apprise", "tgram://123456789%3AABCdefGHIjklMNOpqrsTUVwxyz"
            )
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertIn("?to=", ctx.exception.detail)
        self.assertIn("收件人", ctx.exception.detail)

    def test_tgram_with_query_target_ok(self):
        """tgram 地址带 ?to= 收件人时，通过。"""
        _validate_notifier_apprise_uri(
            "apprise", "tgram://123456789%3AABCdefGHIjklMNOpqrsTUVwxyz?to=987654321"
        )

    def test_tgram_with_path_target_ok(self):
        """tgram 地址带路径收件人时，通过。"""
        _validate_notifier_apprise_uri(
            "apprise", "tgram://123456789%3AABCdefGHIjklMNOpqrsTUVwxyz/987654321"
        )

    def test_non_tgram_uri_not_checked(self):
        """不是 tgram 的 Apprise 地址不做此校验。"""
        _validate_notifier_apprise_uri("apprise", "mailto://user:pass@example.com")
        _validate_notifier_apprise_uri("apprise", "json://localhost/hook")

    def test_telegram_method_not_checked(self):
        """方式不是 apprise 时，不校验地址（该字段此时不起作用）。"""
        _validate_notifier_apprise_uri(
            "telegram", "tgram://123456789%3AABCdefGHIjklMNOpqrsTUVwxyz"
        )

    def test_empty_uri_ok(self):
        """地址为空时不校验（由其它逻辑处理未配置的情况）。"""
        _validate_notifier_apprise_uri("apprise", "")
        _validate_notifier_apprise_uri("apprise", "   ".strip())


if __name__ == "__main__":
    unittest.main()
