"""Minimal Feishu Bitable client + an in-memory mock for local simulation.

This module never logs or exposes app_secret.  The real client is only used by
the local background process, never by the browser page.
"""

from __future__ import annotations

import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

DEFAULT_BASE_URL = "https://open.feishu.cn"


class FeishuError(Exception):
    def __init__(self, message: str, *, code: int | None = None, http_status: int | None = None):
        super().__init__(message)
        self.code = code
        self.http_status = http_status


class NetworkError(Exception):
    pass


class FeishuClient:
    def __init__(
        self,
        app_id: str,
        app_secret: str,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = 10.0,
    ):
        self.app_id = app_id
        self._app_secret = app_secret
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._tenant_token: str | None = None
        self._token_deadline = 0.0

    def __repr__(self) -> str:
        return f"FeishuClient(app_id={self.app_id!r}, base_url={self.base_url!r})"

    def _open_json(self, req: urllib.request.Request) -> dict[str, Any]:
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            raw = ""
            try:
                raw = exc.read().decode("utf-8", errors="replace")
            except Exception:
                pass
            finally:
                exc.close()
            code = None
            msg = exc.reason or "HTTP error"
            try:
                parsed = json.loads(raw) if raw else {}
                code = parsed.get("code")
                msg = parsed.get("msg") or msg
            except Exception:
                pass
            raise FeishuError(f"飞书 API HTTP {exc.code}: {self._safe_message(msg)}", code=code, http_status=exc.code) from None
        except (urllib.error.URLError, socket.timeout, TimeoutError, OSError) as exc:
            raise NetworkError(f"网络请求失败: {type(exc).__name__}") from None

        try:
            data = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            raise FeishuError("飞书 API 返回了非 JSON 内容") from None
        if not isinstance(data, dict):
            raise FeishuError("飞书 API 返回格式异常")
        return data

    def _auth_request(self, req: urllib.request.Request) -> dict[str, Any]:
        if not self._tenant_token or time.monotonic() >= self._token_deadline:
            self.get_tenant_access_token()
        req.add_header("Authorization", f"Bearer {self._tenant_token}")
        return self._open_json(req)

    def get_tenant_access_token(self, force: bool = False) -> str:
        if self._tenant_token and not force and time.monotonic() < self._token_deadline:
            return self._tenant_token
        body = json.dumps({"app_id": self.app_id, "app_secret": self._app_secret}).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/open-apis/auth/v3/tenant_access_token/internal",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        data = self._open_json(req)
        if data.get("code") != 0:
            raise FeishuError(
                f"获取 tenant token 失败: {self._safe_message(data.get('msg', 'unknown'))}",
                code=data.get("code"),
            )
        token = data.get("tenant_access_token")
        if not token:
            raise FeishuError("获取 tenant token 失败: 响应没有 token")
        self._tenant_token = token
        self._token_deadline = time.monotonic() + max(1, int(data.get("expire", 7200)) - 60)
        return token

    def _safe_message(self, message: Any) -> str:
        text = str(message)
        for value in (self._app_secret, self._tenant_token):
            if value:
                text = text.replace(value, "***")
        return text[:1000]

    def _api(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        retry_on_token_error: bool = True,
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        if params:
            query = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
            if query:
                url += "?" + query
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            result = self._auth_request(req)
        except FeishuError as exc:
            if retry_on_token_error and exc.code in (99991663, 99991664, 99991668):
                self.get_tenant_access_token(force=True)
                return self._api(method, path, params=params, body=body, retry_on_token_error=False)
            raise
        if result.get("code") == 0:
            return result

        # Token expiry/invalid: refresh once.
        if retry_on_token_error and result.get("code") in (99991663, 99991664, 99991668):
            self.get_tenant_access_token(force=True)
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            result = self._auth_request(req)
            if result.get("code") == 0:
                return result

        raise FeishuError(
            f"飞书 API 错误: {self._safe_message(result.get('msg', 'unknown'))}",
            code=result.get("code"),
        )

    def get_wiki_node(self, wiki_token: str) -> dict[str, Any]:
        data = self._api(
            "GET",
            "/open-apis/wiki/v2/spaces/get_node",
            params={"token": wiki_token},
        )
        return data.get("data", {}).get("node", {})

    def list_tables(self, app_token: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        page_token: str | None = None
        while True:
            data = self._api(
                "GET",
                f"/open-apis/bitable/v1/apps/{urllib.parse.quote(app_token)}/tables",
                params={"page_size": 100, "page_token": page_token},
            )
            payload = data.get("data", {})
            items.extend(payload.get("items", []))
            if not payload.get("has_more"):
                break
            next_page_token = payload.get("page_token")
            if not next_page_token or next_page_token == page_token:
                raise FeishuError("分页响应缺少或重复 page_token，已停止以防不完整拉取")
            page_token = next_page_token
        return items

    def list_fields(self, app_token: str, table_id: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        page_token: str | None = None
        while True:
            data = self._api(
                "GET",
                f"/open-apis/bitable/v1/apps/{urllib.parse.quote(app_token)}/tables/{urllib.parse.quote(table_id)}/fields",
                params={"page_size": 100, "page_token": page_token},
            )
            payload = data.get("data", {})
            items.extend(payload.get("items", []))
            if not payload.get("has_more"):
                break
            next_page_token = payload.get("page_token")
            if not next_page_token or next_page_token == page_token:
                raise FeishuError("分页响应缺少或重复 page_token，已停止以防不完整拉取")
            page_token = next_page_token
        return items

    def list_records(self, app_token: str, table_id: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        page_token: str | None = None
        while True:
            data = self._api(
                "GET",
                f"/open-apis/bitable/v1/apps/{urllib.parse.quote(app_token)}/tables/{urllib.parse.quote(table_id)}/records",
                params={"page_size": 500, "page_token": page_token},
            )
            payload = data.get("data", {})
            items.extend(payload.get("items", []))
            if not payload.get("has_more"):
                break
            next_page_token = payload.get("page_token")
            if not next_page_token or next_page_token == page_token:
                raise FeishuError("分页响应缺少或重复 page_token，已停止以防不完整拉取")
            page_token = next_page_token
        return items

    def create_record(self, app_token: str, table_id: str, fields: dict[str, Any]) -> str:
        data = self._api(
            "POST",
            f"/open-apis/bitable/v1/apps/{urllib.parse.quote(app_token)}/tables/{urllib.parse.quote(table_id)}/records",
            body={"fields": fields},
        )
        payload = data.get("data", {})
        record_id = (
            (payload.get("record") or {}).get("record_id")
            or payload.get("record_id")
            or (data.get("record") or {}).get("record_id")
        )
        if not record_id:
            raise FeishuError("飞书创建记录成功但响应中没有 record_id")
        return str(record_id)

    def update_record(
        self, app_token: str, table_id: str, record_id: str, fields: dict[str, Any]
    ) -> None:
        self._api(
            "PUT",
            f"/open-apis/bitable/v1/apps/{urllib.parse.quote(app_token)}/tables/{urllib.parse.quote(table_id)}/records/{urllib.parse.quote(record_id)}",
            body={"fields": fields},
        )


class MockFeishuClient:
    """In-memory stand-in used by tests and `--simulate` mode."""

    def __init__(self, tables: list[dict[str, Any]] | None = None):
        self.tables: dict[str, dict[str, Any]] = {}
        default_tables = tables or [
            {"table_id": "tbl_todo_items", "name": "todo_事项"},
            {"table_id": "tbl_todo_blocks", "name": "todo_小块"},
        ]
        for table in default_tables:
            self.tables[table["table_id"]] = {
                "table_id": table["table_id"],
                "name": table["name"],
                "records": {},
            }
        self._next_id = 1

    def get_tenant_access_token(self, force: bool = False) -> str:
        return "simulated-token"

    def get_wiki_node(self, wiki_token: str) -> dict[str, Any]:
        return {"obj_type": "bitable", "obj_token": "sim_app_token", "title": "simulated"}

    def list_tables(self, app_token: str) -> list[dict[str, Any]]:
        return [
            {"table_id": t["table_id"], "name": t["name"]} for t in self.tables.values()
        ]

    def list_records(self, app_token: str, table_id: str) -> list[dict[str, Any]]:
        table = self.tables.get(table_id)
        if not table:
            raise FeishuError(f"table not found: {table_id}", code=404)
        return [
            {"record_id": record_id, "fields": dict(fields)}
            for record_id, fields in table["records"].items()
        ]

    def create_record(self, app_token: str, table_id: str, fields: dict[str, Any]) -> str:
        table = self.tables.get(table_id)
        if not table:
            raise FeishuError(f"table not found: {table_id}", code=404)
        record_id = f"rec_{self._next_id:04d}"
        self._next_id += 1
        table["records"][record_id] = dict(fields)
        return record_id

    def update_record(
        self, app_token: str, table_id: str, record_id: str, fields: dict[str, Any]
    ) -> None:
        table = self.tables.get(table_id)
        if not table:
            raise FeishuError(f"table not found: {table_id}", code=404)
        if record_id not in table["records"]:
            raise FeishuError(f"record not found: {record_id}", code=404)
        table["records"][record_id].update(fields)
