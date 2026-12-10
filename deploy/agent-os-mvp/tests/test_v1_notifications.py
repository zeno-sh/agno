"""Unit tests for employee-scoped signed Feishu notification channel APIs and runtime injection."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Mapping

RUNTIME_DIR = Path(__file__).resolve().parents[1] / "runtime"
if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from v1_gateway import create_v1_app  # noqa: E402
from v1_notifications import (  # noqa: E402
    ChannelCipher,
    NotificationInputError,
    NotificationService,
    sign_feishu_webhook,
    validate_feishu_webhook_secret,
    validate_feishu_webhook_url,
)
from v1_store import PostgresV1Store, SqliteV1Store  # noqa: E402


class FeishuNotificationsUnitTests(unittest.TestCase):
    def test_url_and_mandatory_secret_validation(self) -> None:
        valid = "https://open.feishu.cn/open-apis/bot/v2/hook/a1b2c3d4-e5f6-7890-abcd-ef1234567890"
        self.assertEqual(validate_feishu_webhook_url(valid), valid)

        for bad_url in (
            "",
            "http://open.feishu.cn/open-apis/bot/v2/hook/a1b2c3d4e5f6",
            "https://evil.example.com/open-apis/bot/v2/hook/a1b2c3d4e5f6",
            "https://127.0.0.1/open-apis/bot/v2/hook/a1b2c3d4e5f6",
            "https://open.feishu.cn/open-apis/bot/v2/hook/a1b2c3d4e5f6?foo=1",
        ):
            with self.assertRaises(NotificationInputError) as ctx:
                validate_feishu_webhook_url(bad_url)
            self.assertEqual(ctx.exception.field, "webhook_url")

        for bad_secret in ("", "   ", "123", "bad\nline"):
            with self.assertRaises(NotificationInputError) as ctx2:
                validate_feishu_webhook_secret(bad_secret)
            self.assertEqual(ctx2.exception.field, "webhook_secret")

    def test_cipher_and_gateway_endpoints_and_postgres_dialect(self) -> None:
        cipher = ChannelCipher("unit-test-master-key")
        ct = cipher.protect("https://open.feishu.cn/open-apis/bot/v2/hook/abcdefgh12345678")
        self.assertTrue(ct.startswith("enc:v1:"))
        self.assertNotIn("abcdefgh12345678", ct)
        self.assertEqual(cipher.unprotect(ct), "https://open.feishu.cn/open-apis/bot/v2/hook/abcdefgh12345678")

        sent_requests: list[tuple[str, dict[str, Any]]] = []

        def fake_http_post(url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> Mapping[str, Any]:
            del headers, timeout
            parsed = json.loads(body.decode("utf-8"))
            sent_requests.append((url, parsed))
            return {"code": 0, "msg": "success"}

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            store = SqliteV1Store(tmp_path / "v1.db", tmp_path / "artifacts")
            notify_svc = NotificationService(
                store=store,
                config_provider=lambda: {"internal_admin_token": "internal-secret-123"},
                http_post=fake_http_post,
            )
            app = create_v1_app(
                agents=[],
                employee_token="emp-tok-1",
                data_dir=tmp_path,
                store=store,
                notification_service=notify_svc,
            )
            client = TestClient(app)
            auth = {"Authorization": "Bearer emp-tok-1"}

            # 1. Unconfigured initial state
            r0 = client.get("/v1/notifications/feishu", headers=auth)
            self.assertEqual(r0.status_code, 200)
            self.assertFalse(r0.json()["feishu"]["configured"])

            # 2. Missing mandatory signing secret -> 422 invalid_input
            r_no_sec = client.put(
                "/v1/notifications/feishu",
                headers=auth,
                json={
                    "name": "美区 Listing 巡检群",
                    "webhook_url": "https://open.feishu.cn/open-apis/bot/v2/hook/abcd1234efgh5678",
                    "webhook_secret": "",
                },
            )
            self.assertEqual(r_no_sec.status_code, 422)
            self.assertEqual(r_no_sec.json()["error"]["field"], "webhook_secret")

            # 3. Valid save -> encrypted in DB, masked in API response
            r_save = client.put(
                "/v1/notifications/feishu",
                headers=auth,
                json={
                    "name": "美区 Listing 巡检群",
                    "enabled": True,
                    "webhook_url": "https://open.feishu.cn/open-apis/bot/v2/hook/abcd1234efgh5678",
                    "webhook_secret": "SIGN_SECRET_XYZ987",
                },
            )
            self.assertEqual(r_save.status_code, 200)
            body = r_save.json()["feishu"]
            self.assertTrue(body["configured"])
            self.assertTrue(body["enabled"])
            self.assertTrue(body["has_secret"])
            self.assertEqual(body["name"], "美区 Listing 巡检群")
            self.assertEqual(body["webhook_masked"], "https://open.feishu.cn/.../hook/****5678")
            self.assertNotIn("abcd1234", json.dumps(body))
            self.assertNotIn("SIGN_SECRET_XYZ987", json.dumps(body))

            emp_id = client.get("/v1/me", headers=auth).json()["employee_id"]
            raw_row = store.get_notification_channel(emp_id, "feishu")
            assert raw_row is not None
            self.assertTrue(raw_row["webhook_url_enc"].startswith("enc:v1:"))
            self.assertTrue(raw_row["webhook_secret_enc"].startswith("enc:v1:"))
            self.assertNotIn("SIGN_SECRET_XYZ987", raw_row["webhook_secret_enc"])

            # 4. Runtime credentials resolver returns decrypted creds when enabled
            rt_creds = notify_svc.resolve_runtime_feishu_credentials(emp_id)
            self.assertEqual(
                rt_creds,
                {
                    "webhook_url": "https://open.feishu.cn/open-apis/bot/v2/hook/abcd1234efgh5678",
                    "webhook_secret": "SIGN_SECRET_XYZ987",
                    "channel_name": "美区 Listing 巡检群",
                },
            )

            # 5. Live test card sends valid HMAC-SHA256 signed interactive card
            r_test = client.post("/v1/notifications/feishu/test", headers=auth)
            self.assertEqual(r_test.status_code, 200)
            self.assertEqual(r_test.json()["feishu"]["last_test_status"], "ok")
            self.assertEqual(len(sent_requests), 1)
            sent_url, sent_payload = sent_requests[0]
            self.assertEqual(sent_url, "https://open.feishu.cn/open-apis/bot/v2/hook/abcd1234efgh5678")
            expected_sig = sign_feishu_webhook(int(sent_payload["timestamp"]), "SIGN_SECRET_XYZ987")
            self.assertEqual(sent_payload["sign"], expected_sig)
            self.assertEqual(sent_payload["msg_type"], "interactive")

            # 6. Toggle enabled=False without re-sending secrets keeps saved secrets but stops runtime injection
            r_disable = client.put(
                "/v1/notifications/feishu",
                headers=auth,
                json={"enabled": False},
            )
            self.assertEqual(r_disable.status_code, 200)
            self.assertFalse(r_disable.json()["feishu"]["enabled"])
            self.assertIsNone(notify_svc.resolve_runtime_feishu_credentials(emp_id))

            # 7. Delete removes config
            r_del = client.delete("/v1/notifications/feishu", headers=auth)
            self.assertEqual(r_del.status_code, 200)
            self.assertFalse(r_del.json()["feishu"]["configured"])

            store.close()

            # 8. Also verify PostgresV1Store SQLAlchemy dialect path against SQLite engine
            sql_engine = create_engine(f"sqlite:///{tmp_path / 'pg_compat.db'}")
            pg_like_store = PostgresV1Store(
                engine=sql_engine,
                artifacts_dir=tmp_path / "pg_artifacts",
                schema=None,
                auto_migrate=True,
            )
            pg_like_store.upsert_notification_channel(
                employee_id="t1:u88",
                enabled=True,
                name="欧区巡检群",
                webhook_url_enc="enc:v1:u",
                webhook_secret_enc="enc:v1:s",
                webhook_masked="https://open.feishu.cn/.../hook/****9999",
            )
            loaded = pg_like_store.get_notification_channel("t1:u88")
            assert loaded is not None
            self.assertEqual(loaded["name"], "欧区巡检群")
            self.assertTrue(pg_like_store.delete_notification_channel("t1:u88"))
            self.assertIsNone(pg_like_store.get_notification_channel("t1:u88"))
            pg_like_store.close()
            sql_engine.dispose()


if __name__ == "__main__":
    unittest.main()
