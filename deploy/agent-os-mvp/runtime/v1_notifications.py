"""Employee-scoped signed Feishu group-bot notification channel service.

Security invariants:
- Strictly enforces HTTPS domain allowlist (``open.feishu.cn``, ``open.larksuite.com``)
  and path prefix ``/open-apis/bot/v2/hook/<token>`` with redirects disabled (anti-SSRF).
- Enforces mandatory pairing of Webhook URL + HMAC-SHA256 signing secret; unsigned
  custom bots are rejected.
- Encrypts both Webhook URL and signing secret at rest via authenticated SHA-256 CTR +
  HMAC-SHA256 and never returns raw credentials to the client UI.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import struct
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from urllib.parse import urlparse

ALLOWED_FEISHU_HOSTS: frozenset[str] = frozenset({"open.feishu.cn", "open.larksuite.com"})
FEISHU_HOOK_PREFIX = "/open-apis/bot/v2/hook/"
_HOOK_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{8,128}$")
_ENC_PREFIX = "enc:v1:"

HttpPostBytes = Callable[[str, Mapping[str, str], bytes, float], Mapping[str, Any]]


class NotificationInputError(ValueError):
    """Validation failure mapped to HTTP 422 ``invalid_input`` with exact ``field``."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field
        self.message = message


class FeishuDeliveryError(RuntimeError):
    """Sanitized Feishu webhook delivery error safe for client display."""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: Any,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> None:
        return None


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def validate_feishu_webhook_url(raw_url: Any) -> str:
    """Validate a Feishu/Lark custom-bot HTTPS webhook URL against SSRF and format rules."""
    url = str(raw_url or "").strip()
    if not url:
        raise NotificationInputError("webhook_url", "请填写飞书群自定义机器人的 Webhook 地址。")
    if "\r" in url or "\n" in url or " " in url:
        raise NotificationInputError("webhook_url", "飞书 Webhook 地址包含非法空白或换行字符。")
    parsed = urlparse(url)
    if (
        parsed.scheme != "https"
        or parsed.hostname not in ALLOWED_FEISHU_HOSTS
        or parsed.username
        or parsed.password
        or parsed.port not in (None, 443)
        or not parsed.path.startswith(FEISHU_HOOK_PREFIX)
        or parsed.params
        or parsed.query
        or parsed.fragment
    ):
        raise NotificationInputError(
            "webhook_url",
            "飞书 Webhook 地址必须为官方 HTTPS 地址（https://open.feishu.cn/open-apis/bot/v2/hook/...）。",
        )
    hook_token = parsed.path[len(FEISHU_HOOK_PREFIX) :]
    if not _HOOK_TOKEN_RE.fullmatch(hook_token):
        raise NotificationInputError("webhook_url", "飞书 Webhook 地址中的机器人标识格式无效。")
    return f"https://{parsed.hostname}{FEISHU_HOOK_PREFIX}{hook_token}"


def validate_feishu_webhook_secret(raw_secret: Any) -> str:
    """Validate mandatory Feishu custom-bot HMAC-SHA256 signing secret."""
    secret = str(raw_secret or "").strip()
    if not secret:
        raise NotificationInputError("webhook_secret", "必须同时配置飞书机器人的签名校验密钥（Secret），未开启签名的机器人不允许绑定。")
    if "\r" in secret or "\n" in secret or len(secret) < 6 or len(secret) > 256:
        raise NotificationInputError("webhook_secret", "飞书签名校验密钥长度或格式无效，请核对机器人安全设置中的签名密钥。")
    return secret


def mask_feishu_webhook_url(validated_url: str) -> str:
    """Produce a display-safe masked summary preserving only host and last 4 token chars."""
    parsed = urlparse(validated_url)
    token = parsed.path[len(FEISHU_HOOK_PREFIX) :]
    tail = token[-4:] if len(token) >= 4 else "****"
    host = parsed.hostname or "open.feishu.cn"
    return f"https://{host}/.../hook/****{tail}"


def sign_feishu_webhook(timestamp: int, secret: str) -> str:
    """Compute official Feishu custom-bot base64 HMAC-SHA256 signature."""
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def _default_webhook_post(
    url: str,
    headers: Mapping[str, str],
    body: bytes,
    timeout_sec: float = 15.0,
) -> Mapping[str, Any]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    req = urllib.request.Request(url, data=body, headers=dict(headers), method="POST")
    try:
        with opener.open(req, timeout=timeout_sec) as resp:
            if int(getattr(resp, "status", 200)) != 200:
                raise FeishuDeliveryError("飞书群机器人 HTTP 响应状态异常。")
            decoded = resp.read(262_144).decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        raise FeishuDeliveryError(f"飞书群机器人服务拒绝请求（HTTP {exc.code}）。") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise FeishuDeliveryError("无法连接飞书群机器人服务，请检查服务器外网连通性。") from exc

    try:
        parsed = json.loads(decoded)
    except json.JSONDecodeError as exc:
        raise FeishuDeliveryError("飞书群机器人响应格式无效。") from exc
    if not isinstance(parsed, Mapping):
        raise FeishuDeliveryError("飞书群机器人响应结构无效。")
    return parsed


def send_signed_feishu_card(
    *,
    webhook_url: str,
    webhook_secret: str,
    card: Mapping[str, Any],
    http_post: HttpPostBytes | None = None,
    timestamp_fn: Callable[[], int] | None = None,
) -> None:
    """Send one HMAC-SHA256 signed interactive card to a validated Feishu webhook."""
    clean_url = validate_feishu_webhook_url(webhook_url)
    clean_secret = validate_feishu_webhook_secret(webhook_secret)
    ts = int((timestamp_fn or time.time)())
    payload = {
        "timestamp": str(ts),
        "sign": sign_feishu_webhook(ts, clean_secret),
        "msg_type": "interactive",
        "card": dict(card),
    }
    transport = http_post or _default_webhook_post
    resp = transport(
        clean_url,
        {"Content-Type": "application/json; charset=utf-8"},
        json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        15.0,
    )
    code = resp.get("code", resp.get("StatusCode"))
    if code not in (0, "0"):
        raw_msg = str(resp.get("msg") or resp.get("StatusMessage") or "").lower()
        if "sign" in raw_msg or code in (19021, "19021"):
            raise FeishuDeliveryError("飞书签名校验未通过，请确认飞书群机器人已勾选「签名校验」且密钥填写一致。")
        if "key word" in raw_msg or "keyword" in raw_msg or code in (19024, "19024"):
            raise FeishuDeliveryError("飞书群机器人触发了自定义关键词拦截，建议仅保留「签名校验」安全设置。")
        raise FeishuDeliveryError("飞书群机器人返回业务错误，请核对 Webhook 地址是否有效且机器人未被移除。")


def build_test_feishu_card(*, channel_name: str, employee_label: str) -> dict[str, Any]:
    """Build a concise connectivity verification card sent from the global settings panel."""
    group_title = channel_name.strip() or "默认飞书告警群"
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "turquoise",
            "title": {"tag": "plain_text", "content": "AI 工作台 · 飞书签名告警通道连通成功"},
        },
        "elements": [
            {
                "tag": "div",
                "fields": [
                    {"is_short": True, "text": {"tag": "lark_md", "content": f"**群通道备注**\n{group_title}"}},
                    {"is_short": True, "text": {"tag": "lark_md", "content": f"**绑定员工**\n{employee_label}"}},
                    {"is_short": True, "text": {"tag": "lark_md", "content": "**安全机制**\nHMAC-SHA256 强制签名校验"}},
                    {"is_short": True, "text": {"tag": "lark_md", "content": f"**验证时间**\n{now_str}"}},
                ],
            },
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": "后续您执行的 Listing 巡检及定时监控任务完成后，将自动向本群推送巡检简报与异常告警。",
                    }
                ],
            },
        ],
    }


class ChannelCipher:
    """Authenticated symmetric cipher (SHA-256 CTR + HMAC-SHA256) for webhook credentials at rest."""

    def __init__(self, key_material: str) -> None:
        raw = (key_material or "company-v1-default-notification-key").encode("utf-8")
        self._enc_key = hmac.new(raw, b"company_v1_notify:enc:v1", hashlib.sha256).digest()
        self._mac_key = hmac.new(raw, b"company_v1_notify:mac:v1", hashlib.sha256).digest()

    def _stream(self, nonce: bytes, length: int) -> bytes:
        buf = bytearray()
        counter = 0
        while len(buf) < length:
            buf.extend(hashlib.sha256(self._enc_key + nonce + struct.pack(">I", counter)).digest())
            counter += 1
        return bytes(buf[:length])

    def protect(self, plaintext: str) -> str:
        if not plaintext:
            return ""
        if plaintext.startswith(_ENC_PREFIX):
            return plaintext
        data = plaintext.encode("utf-8")
        nonce = secrets.token_bytes(16)
        ct = bytes(a ^ b for a, b in zip(data, self._stream(nonce, len(data))))
        tag = hmac.new(self._mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
        return _ENC_PREFIX + base64.urlsafe_b64encode(nonce + tag + ct).decode("ascii")

    def unprotect(self, stored: str) -> str:
        if not stored:
            return ""
        if not stored.startswith(_ENC_PREFIX):
            return stored
        raw = base64.urlsafe_b64decode(stored[len(_ENC_PREFIX) :].encode("ascii"))
        if len(raw) < 48:
            raise ValueError("Corrupted notification channel ciphertext")
        nonce, tag, ct = raw[:16], raw[16:48], raw[48:]
        expected = hmac.new(self._mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(tag, expected):
            raise ValueError("Notification channel ciphertext integrity check failed")
        pt = bytes(a ^ b for a, b in zip(ct, self._stream(nonce, len(ct))))
        return pt.decode("utf-8")


def _empty_feishu_projection() -> dict[str, Any]:
    return {
        "channel_type": "feishu",
        "configured": False,
        "enabled": False,
        "name": "",
        "webhook_masked": None,
        "has_secret": False,
        "last_tested_at": None,
        "last_test_status": None,
        "last_test_message": None,
        "updated_at": None,
    }


def _project_channel_row(row: Mapping[str, Any] | None) -> dict[str, Any]:
    if not row:
        return _empty_feishu_projection()
    return {
        "channel_type": "feishu",
        "configured": True,
        "enabled": bool(row.get("enabled")),
        "name": str(row.get("name") or ""),
        "webhook_masked": str(row.get("webhook_masked") or "") or None,
        "has_secret": bool(row.get("webhook_secret_enc")),
        "last_tested_at": row.get("last_tested_at") or None,
        "last_test_status": row.get("last_test_status") or None,
        "last_test_message": row.get("last_test_message") or None,
        "updated_at": row.get("updated_at") or None,
    }


class NotificationService:
    """Coordinates encrypted storage, masked UI projection, test delivery, and skill runtime injection."""

    def __init__(
        self,
        *,
        store: Any,
        config_provider: Callable[[], Mapping[str, Any]] | None = None,
        http_post: HttpPostBytes | None = None,
    ) -> None:
        self._store = store
        self._config_provider = config_provider or (lambda: {})
        self._http_post = http_post

    def _cipher(self) -> ChannelCipher:
        env_key = (os.environ.get("AGENTOS_AUTH_TOKEN_ENCRYPTION_KEY") or "").strip()
        if env_key:
            return ChannelCipher(env_key)
        cfg = self._config_provider() or {}
        fallback = str(cfg.get("internal_admin_token") or cfg.get("employee_token") or "company-v1-notify")
        return ChannelCipher(fallback)

    def get_feishu_status(self, employee_id: str) -> dict[str, Any]:
        row = self._store.get_notification_channel(employee_id, "feishu")
        return _project_channel_row(row)

    def save_feishu_config(
        self,
        employee_id: str,
        *,
        name: Any = None,
        enabled: Any = None,
        webhook_url: Any = None,
        webhook_secret: Any = None,
    ) -> dict[str, Any]:
        existing = self._store.get_notification_channel(employee_id, "feishu")
        cipher = self._cipher()

        raw_url = str(webhook_url or "").strip() if webhook_url is not None else ""
        raw_secret = str(webhook_secret or "").strip() if webhook_secret is not None else ""

        if existing is None:
            clean_url = validate_feishu_webhook_url(raw_url)
            clean_secret = validate_feishu_webhook_secret(raw_secret)
            url_enc = cipher.protect(clean_url)
            secret_enc = cipher.protect(clean_secret)
            masked = mask_feishu_webhook_url(clean_url)
        else:
            if raw_url or raw_secret:
                # When replacing credentials, require both or validate the changed pair strictly.
                clean_url = (
                    validate_feishu_webhook_url(raw_url)
                    if raw_url
                    else cipher.unprotect(str(existing["webhook_url_enc"]))
                )
                clean_secret = (
                    validate_feishu_webhook_secret(raw_secret)
                    if raw_secret
                    else cipher.unprotect(str(existing["webhook_secret_enc"]))
                )
                if raw_url and not raw_secret:
                    raise NotificationInputError(
                        "webhook_secret",
                        "更换飞书机器人 Webhook 地址时，请一并填写对应的签名校验密钥（Secret）。",
                    )
                url_enc = cipher.protect(clean_url)
                secret_enc = cipher.protect(clean_secret)
                masked = mask_feishu_webhook_url(clean_url)
            else:
                url_enc = str(existing["webhook_url_enc"])
                secret_enc = str(existing["webhook_secret_enc"])
                masked = str(existing["webhook_masked"])

        if name is None:
            clean_name = str(existing.get("name") or "") if existing else ""
        else:
            clean_name = " ".join(str(name).split()).strip()[:60]

        if enabled is None:
            next_enabled = bool(existing.get("enabled", True)) if existing else True
        elif isinstance(enabled, bool):
            next_enabled = enabled
        else:
            raise NotificationInputError("enabled", "启用状态参数必须为布尔值。")

        saved = self._store.upsert_notification_channel(
            employee_id=employee_id,
            channel_type="feishu",
            enabled=next_enabled,
            name=clean_name,
            webhook_url_enc=url_enc,
            webhook_secret_enc=secret_enc,
            webhook_masked=masked,
        )
        return _project_channel_row(saved)

    def delete_feishu_config(self, employee_id: str) -> dict[str, Any]:
        self._store.delete_notification_channel(employee_id, "feishu")
        return _empty_feishu_projection()

    def test_feishu_config(self, employee_id: str, *, employee_label: str = "当前员工") -> dict[str, Any]:
        existing = self._store.get_notification_channel(employee_id, "feishu")
        if existing is None:
            raise NotificationInputError("webhook_url", "尚未保存飞书告警群配置，请先填写 Webhook 地址与签名密钥并保存。")
        cipher = self._cipher()
        try:
            plain_url = cipher.unprotect(str(existing["webhook_url_enc"]))
            plain_secret = cipher.unprotect(str(existing["webhook_secret_enc"]))
        except Exception as exc:
            raise FeishuDeliveryError("已保存的飞书凭据解密失败，请重新填写 Webhook 地址与签名密钥。") from exc

        now_iso = _utc_now_iso()
        card = build_test_feishu_card(
            channel_name=str(existing.get("name") or ""),
            employee_label=employee_label,
        )
        try:
            send_signed_feishu_card(
                webhook_url=plain_url,
                webhook_secret=plain_secret,
                card=card,
                http_post=self._http_post,
            )
        except (FeishuDeliveryError, NotificationInputError) as exc:
            msg = exc.message if isinstance(exc, NotificationInputError) else str(exc)
            updated = self._store.update_notification_test_result(
                employee_id=employee_id,
                channel_type="feishu",
                tested_at=now_iso,
                status="failed",
                message=msg[:200],
            )
            raise FeishuDeliveryError(msg) from exc

        updated = self._store.update_notification_test_result(
            employee_id=employee_id,
            channel_type="feishu",
            tested_at=now_iso,
            status="ok",
            message="测试卡片发送成功，飞书签名校验通过",
        )
        return _project_channel_row(updated or existing)

    def resolve_runtime_feishu_credentials(self, employee_id: str) -> dict[str, str] | None:
        """Return decrypted Feishu credentials for isolated skill subprocesses when enabled."""
        if not hasattr(self._store, "get_notification_channel"):
            return None
        try:
            row = self._store.get_notification_channel(employee_id, "feishu")
            if not row or not bool(row.get("enabled")):
                return None
            cipher = self._cipher()
            url = cipher.unprotect(str(row["webhook_url_enc"])).strip()
            secret = cipher.unprotect(str(row["webhook_secret_enc"])).strip()
            if not url or not secret:
                return None
            return {
                "webhook_url": url,
                "webhook_secret": secret,
                "channel_name": str(row.get("name") or "").strip(),
            }
        except Exception:
            return None
