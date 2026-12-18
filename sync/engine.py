"""Outbox -> Feishu Bitable sync engine."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from .feishu import FeishuError, NetworkError
from .schema import (
    ALLOWED_TABLES,
    BAG_OPTIONS,
    BLOCK_FIELDS,
    IMPORTANCE_OPTIONS,
    ITEM_FIELDS,
    STATUS_OPTIONS,
    SUB_TYPE_OPTIONS,
    TODO_BLOCK_TABLE,
    TODO_ITEM_TABLE,
    TODO_PREFIX,
)
from .store import Store, now_iso


class SyncError(Exception):
    pass


class ConflictError(SyncError):
    """Cloud changed since the displayed snapshot; keep cloud and preserve attempt."""


class SafetyError(SyncError):
    """Raised when an operation targets something other than the two todo tables."""


class TableResolver:
    """Resolve and verify the two todo tables; never touch any other table."""

    def __init__(
        self,
        client: Any,
        *,
        app_token: str | None = None,
        wiki_token: str | None = None,
        config_table_ids: dict[str, str] | None = None,
    ):
        self.client = client
        self._app_token = app_token
        self._wiki_token = wiki_token
        self._config_table_ids = dict(config_table_ids or {})
        self._tables: list[dict[str, Any]] | None = None

    @property
    def app_token(self) -> str:
        if self._app_token:
            return self._app_token
        if not self._wiki_token:
            raise SyncError("配置缺少 app_token 或 wiki_token")
        node = self.client.get_wiki_node(self._wiki_token)
        obj_token = node.get("obj_token")
        obj_type = node.get("obj_type")
        if not obj_token:
            raise SyncError("wiki 节点没有返回 obj_token")
        if obj_type and obj_type != "bitable":
            raise SafetyError(f"拒绝操作：wiki 节点不是多维表格（obj_type={obj_type}）")
        self._app_token = str(obj_token)
        return self._app_token

    def refresh_tables(self) -> list[dict[str, Any]]:
        self._tables = self.client.list_tables(self.app_token)
        return self._tables

    def _get_tables(self) -> list[dict[str, Any]]:
        if self._tables is None:
            return self.refresh_tables()
        return self._tables

    def resolve(self, table_name: str) -> str:
        if not isinstance(table_name, str) or not table_name.startswith(TODO_PREFIX):
            raise SafetyError(f"拒绝操作非 todo_ 前缀目标表: {table_name!r}")
        if table_name not in ALLOWED_TABLES:
            raise SafetyError(f"拒绝操作未授权目标表: {table_name!r}")

        tables = self._get_tables()
        by_id = {str(t.get("table_id")): str(t.get("name")) for t in tables}
        configured = self._config_table_ids.get(table_name)

        if configured:
            actual_name = by_id.get(str(configured))
            if actual_name is None:
                raise SyncError(f"配置的 table_id 不存在: {configured}（期望 {table_name}）")
            if actual_name != table_name:
                raise SafetyError(
                    f"拒绝操作：配置的 table_id {configured} 名称不匹配"
                    f"（期望 {table_name}，实际 {actual_name}）"
                )
            if not actual_name.startswith(TODO_PREFIX):
                raise SafetyError(f"拒绝操作非 todo_ 前缀目标表: {actual_name!r}")
            return str(configured)

        for table in tables:
            if table.get("name") == table_name:
                table_id = str(table.get("table_id") or "")
                if not table_id:
                    raise SyncError(f"表 {table_name} 没有 table_id")
                return table_id

        raise SyncError(f"缺少目标表: {table_name}")

    def verify_required_tables(self) -> None:
        self.refresh_tables()
        problems: list[str] = []
        for table_name in (TODO_ITEM_TABLE, TODO_BLOCK_TABLE):
            try:
                self.resolve(table_name)
            except SyncError as exc:
                problems.append(str(exc))
        if problems:
            raise SyncError("；".join(problems))


class SyncEngine:
    def __init__(
        self,
        *,
        store: Store,
        client: Any,
        app_token: str | None = None,
        wiki_token: str | None = None,
        config_table_ids: dict[str, str] | None = None,
        secrets: list[str] | None = None,
    ):
        self.store = store
        self.client = client
        self.resolver = TableResolver(
            client,
            app_token=app_token,
            wiki_token=wiki_token,
            config_table_ids=config_table_ids,
        )
        self._secrets = [s for s in (secrets or []) if s]

    @property
    def app_token(self) -> str:
        return self.resolver.app_token

    def verify_tables(self) -> None:
        self.resolver.verify_required_tables()

    def _safe_error(self, exc: Exception) -> str:
        text = str(exc) or type(exc).__name__
        for secret in self._secrets:
            if secret:
                text = text.replace(secret, "***")
        return text[:1500]

    @staticmethod
    def _has_value(value: Any) -> bool:
        if value is None:
            return False
        if isinstance(value, str):
            return value.strip() != ""
        if isinstance(value, (list, dict)):
            return bool(value)
        return True

    @staticmethod
    def _first(payload: dict[str, Any], *keys: str) -> Any:
        for key in keys:
            if key in payload and payload[key] is not None:
                return payload[key]
        return None

    @staticmethod
    def _parse_local_id_value(value: Any) -> str:
        if isinstance(value, list):
            parts: list[str] = []
            for item in value:
                if isinstance(item, dict):
                    parts.append(str(item.get("text", "")))
                else:
                    parts.append(str(item))
            return "".join(parts)
        if isinstance(value, dict):
            return str(value.get("text", ""))
        return "" if value is None else str(value)

    def _find_remote_by_local_id(self, table_id: str, local_id: str) -> str | None:
        records = self.client.list_records(self.app_token, table_id)
        matches = []
        for record in records:
            fields = record.get("fields") or {}
            value = fields.get(ITEM_FIELDS.get("local_id", "本地ID")) or fields.get(
                BLOCK_FIELDS.get("local_id", "本地ID")
            )
            if self._parse_local_id_value(value) == local_id:
                matches.append(str(record.get("record_id")))
        if len(matches) > 1:
            raise SyncError("远程本地ID重复，请先处理重复记录")
        return matches[0] if matches else None

    def _record_version(self, table_name: str, fields: dict[str, Any]) -> str:
        """Hash writable business fields only; ignore Feishu clocks/backlinks."""
        schema = ITEM_FIELDS if table_name == TODO_ITEM_TABLE else BLOCK_FIELDS
        normalized = {}
        for key, name in schema.items():
            value = fields.get(name)
            if key == 'parent':
                value = sorted(self._relation_ids(value))
            elif key in ('sort', 'due_date'):
                value = float(value) if value not in (None, '') else None
            elif key == 'done':
                value = bool(value)
            elif key == 'themes':
                value = sorted(value or [])
            else:
                value = self._parse_local_id_value(value)
            normalized[name] = value
        return hashlib.sha256(json.dumps(normalized, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

    def _guard_key(self, table_name: str, local_id: str) -> str:
        return 'write_guard:' + json.dumps([table_name, local_id], ensure_ascii=False)

    def _guard_remote(self, table_name: str, local_id: str, current: dict, base: str | None, intended: dict | None = None) -> None:
        current_version = self._record_version(table_name, current)
        last = json.loads(self.store.get_meta(self._guard_key(table_name, local_id), '{}'))
        if base and current_version == base:
            return
        if last.get('base') == base and last.get('result') == current_version:
            return
        # A previous create may have succeeded but its response was lost.
        if intended is not None and current_version == self._record_version(table_name, {**current, **intended}):
            return
        raise ConflictError('飞书内容已变化，本次本地修改未覆盖飞书；未提交副本已保留。')

    def _upsert_record(self, table_name: str, local_id: str, fields: dict[str, Any], base: str | None = None) -> str:
        self.resolver.refresh_tables()
        table_id = self.resolver.resolve(table_name)
        mapping = self.store.get_mapping(table_name, local_id)
        records = self.client.list_records(self.app_token, table_id)
        local_field = ITEM_FIELDS['local_id'] if table_name == TODO_ITEM_TABLE else BLOCK_FIELDS['local_id']
        matches = [record for record in records if self._parse_local_id_value((record.get('fields') or {}).get(local_field)) == local_id]
        if len(matches) > 1:
            raise SyncError('远程本地ID重复，请先处理重复记录')
        record = next((record for record in records if record['record_id'] == mapping), None) if mapping else None
        if record is None and matches:
            record = matches[0]
        if record:
            before = record.get('fields') or {}
            self._guard_remote(table_name, local_id, before, base, intended=fields)
            record_id = str(record['record_id'])
            try:
                self.client.update_record(self.app_token, table_id, record_id, fields)
            except FeishuError as exc:
                if exc.code == 1254043:
                    raise ConflictError('飞书记录已删除，本次本地修改未提交。') from None
                raise
            after = {**before, **fields}
        else:
            if mapping or base:
                raise ConflictError('飞书记录已删除，不会用旧缓存重新创建；未提交副本已保留。')
            record_id = self.client.create_record(self.app_token, table_id, fields)
            after = fields
        self.store.save_mapping(table_name, local_id, record_id)
        self.store.set_meta(self._guard_key(table_name, local_id), json.dumps({'base':base, 'result':self._record_version(table_name, after)}))
        return record_id

    def _resolve_parent_remote(self, parent_local_id: str) -> str:
        parent_local_id = str(parent_local_id)
        mapping = self.store.get_mapping(TODO_ITEM_TABLE, parent_local_id)
        if mapping:
            return mapping
        table_id = self.resolver.resolve(TODO_ITEM_TABLE)
        remote_id = self._find_remote_by_local_id(table_id, parent_local_id)
        if remote_id:
            self.store.save_mapping(TODO_ITEM_TABLE, parent_local_id, remote_id)
            return remote_id
        raise SyncError(f"所属事项尚未同步: {parent_local_id}")

    def build_item_fields(self, local_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        bag_raw = self._first(payload, "bag", "袋子")
        bag = BAG_OPTIONS.get(str(bag_raw), str(bag_raw) if bag_raw in BAG_OPTIONS.values() else None)
        if not bag:
            raise SyncError(f"事项缺少合法的袋子: {bag_raw!r}")

        fields: dict[str, Any] = {
            ITEM_FIELDS["local_id"]: local_id,
            ITEM_FIELDS["bag"]: bag,
        }
        title = self._first(payload, "title", "标题")
        if self._has_value(title):
            fields[ITEM_FIELDS["title"]] = title

        sub_type = self._first(payload, "kind", "sub_type", "子类型")
        if sub_type in SUB_TYPE_OPTIONS:
            fields[ITEM_FIELDS["sub_type"]] = sub_type

        status = self._first(payload, "status", "状态")
        if status in STATUS_OPTIONS:
            fields[ITEM_FIELDS["status"]] = status
        elif bag == BAG_OPTIONS["next"]:
            fields[ITEM_FIELDS["status"]] = "待做"
        elif "status" in payload or "状态" in payload:
            if status not in (None, ""):
                raise SyncError("事项状态无效")
            fields[ITEM_FIELDS["status"]] = None

        importance = self._first(payload, "importance", "重要性")
        if importance in IMPORTANCE_OPTIONS:
            fields[ITEM_FIELDS["importance"]] = importance

        next_action = self._first(payload, "nextAction", "next_action", "下一步")
        if self._has_value(next_action):
            fields[ITEM_FIELDS["next_action"]] = next_action

        why = self._first(payload, "why", "主旨·为什么")
        if self._has_value(why):
            fields[ITEM_FIELDS["why"]] = why

        note = self._first(payload, "note", "具体画面·备注")
        if self._has_value(note):
            fields[ITEM_FIELDS["note"]] = note

        themes = self._first(payload, "themes", "主题")
        if self._has_value(themes):
            if isinstance(themes, str):
                themes = [themes]
            fields[ITEM_FIELDS["themes"]] = list(themes)

        due_date = self._first(payload, "dueDate", "due_date", "截止日期")
        if isinstance(due_date, (int, float)):
            fields[ITEM_FIELDS["due_date"]] = int(due_date)

        deadline_type = self._first(payload, "deadlineType", "deadline_type", "期限类型")
        if self._has_value(deadline_type):
            fields[ITEM_FIELDS["deadline_type"]] = deadline_type

        parent_local_id = self._first(payload, "parentLocalId", "parent_local_id", "所属项目·计划")
        if self._has_value(parent_local_id):
            fields[ITEM_FIELDS["parent"]] = [self._resolve_parent_remote(str(parent_local_id))]

        # An explicitly empty value clears the remote field; an absent key is a patch.
        for aliases, field_name in (
            (("note", "具体画面·备注"), ITEM_FIELDS["note"]),
            (("why", "主旨·为什么"), ITEM_FIELDS["why"]),
            (("nextAction", "next_action", "下一步"), ITEM_FIELDS["next_action"]),
            (("themes", "主题"), ITEM_FIELDS["themes"]),
        ):
            for alias in aliases:
                if alias in payload and not self._has_value(payload[alias]):
                    fields[field_name] = [] if field_name == ITEM_FIELDS["themes"] else ""
                    break

        return fields

    def build_block_fields(self, local_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        parent_local_id = self._first(payload, "parent_local_id", "parentLocalId", "所属事项")
        if not self._has_value(parent_local_id):
            raise SyncError("小块缺少 parent_local_id")
        parent_remote = self._resolve_parent_remote(str(parent_local_id))

        content = self._first(payload, "content", "text", "内容")
        if not self._has_value(content):
            raise SyncError("小块缺少内容")

        ordered_raw = self._first(payload, "ordered", "有序")
        sequence_raw = self._first(payload, "sequence_type", "顺序类型")
        if ordered_raw is None and sequence_raw is not None:
            ordered = str(sequence_raw) == "有序"
        else:
            ordered = bool(ordered_raw)

        sort_raw = self._first(payload, "sort", "排序")
        try:
            sort = int(sort_raw) if sort_raw is not None else 0
        except (TypeError, ValueError):
            sort = 0

        done_raw = self._first(payload, "done", "完成")
        done = bool(done_raw)

        fields: dict[str, Any] = {
            BLOCK_FIELDS["local_id"]: local_id,
            BLOCK_FIELDS["content"]: content,
            BLOCK_FIELDS["parent"]: [parent_remote],
            BLOCK_FIELDS["sequence_type"]: "有序" if ordered else "无序",
            BLOCK_FIELDS["sort"]: sort,
            BLOCK_FIELDS["done"]: done,
        }
        return fields

    def handle_operation(self, op: dict[str, Any]) -> str | None:
        table_name = str(op.get("table_name") or "")
        if not table_name.startswith(TODO_PREFIX) or table_name not in ALLOWED_TABLES:
            raise SafetyError(f"拒绝操作非 todo 目标表: {table_name!r}")

        operation_type = op.get("operation_type")
        payload = op.get("payload") or {}
        local_id = str(op.get("local_id") or "")

        if operation_type == "upsert":
            if table_name != TODO_ITEM_TABLE:
                raise SafetyError(f"upsert 只允许写入 {TODO_ITEM_TABLE}: {table_name!r}")
            fields = self.build_item_fields(local_id, payload)
            return self._upsert_record(table_name, local_id, fields, payload.get('remoteVersion'))

        if operation_type == "archive":
            if table_name != TODO_ITEM_TABLE:
                raise SafetyError(f"archive 只允许写入 {TODO_ITEM_TABLE}: {table_name!r}")
            self.resolver.refresh_tables()
            table_id = self.resolver.resolve(table_name)
            mapping = self.store.get_mapping(table_name, local_id)
            if not mapping:
                mapping = self._find_remote_by_local_id(table_id, local_id)
                if mapping:
                    self.store.save_mapping(table_name, local_id, mapping)
            if not mapping:
                return None
            records = self.client.list_records(self.app_token, table_id)
            current = next((record for record in records if record['record_id'] == mapping), None)
            if not current:
                return None  # Already deleted in Feishu.
            before = current.get('fields') or {}
            if before.get(ITEM_FIELDS['status']) == '已归档':
                return mapping
            base = payload.get('remoteVersion')
            self._guard_remote(table_name, local_id, before, base)
            fields = {ITEM_FIELDS['status']: '已归档'}
            try:
                self.client.update_record(self.app_token, table_id, mapping, fields)
            except FeishuError as exc:
                if exc.code == 1254043:
                    return None
                raise
            self.store.set_meta(self._guard_key(table_name, local_id), json.dumps({'base':base,'result':self._record_version(table_name,{**before,**fields})}))
            return mapping

        if operation_type == "upsert_block":
            if table_name != TODO_BLOCK_TABLE:
                raise SafetyError(f"upsert_block 只允许写入 {TODO_BLOCK_TABLE}: {table_name!r}")
            if payload.get('parentRemoteVersion'):
                parent_local = str(payload.get('parent_local_id') or payload.get('parentLocalId') or '')
                parent_remote = self._resolve_parent_remote(parent_local)
                parent_table = self.resolver.resolve(TODO_ITEM_TABLE)
                parent = next((record for record in self.client.list_records(self.app_token,parent_table) if record['record_id'] == parent_remote),None)
                if not parent:
                    raise ConflictError('飞书父事项已删除，小块未提交。')
                self._guard_remote(TODO_ITEM_TABLE,parent_local,parent.get('fields') or {},payload['parentRemoteVersion'])
            fields = self.build_block_fields(local_id, payload)
            return self._upsert_record(table_name, local_id, fields, payload.get('remoteVersion'))

        raise SyncError(f"不支持的 operation_type: {operation_type!r}")

    def process_once(self) -> bool | None:
        op = self.store.claim_next_operation()
        if not op:
            return None
        self.store.set_current_operation(op["operation_id"])
        try:
            remote_id = self.handle_operation(op)
            self.store.mark_success(op["operation_id"], remote_id)
            self.store.set_meta("connection_status", "connected")
            self.store.set_meta("status_updated_at", now_iso())
            return True
        except ConflictError as exc:
            self.store.mark_conflict(op['operation_id'], self._safe_error(exc))
            return 'conflict'
        except Exception as exc:
            message = self._safe_error(exc)
            retryable = isinstance(exc, (NetworkError, TimeoutError)) or (
                isinstance(exc, FeishuError) and (
                    exc.http_status == 429 or (exc.http_status or 0) >= 500
                    or exc.code in (99991400, 99991663, 99991664, 99991668, 1254290, 1254291)
                )
            )
            self.store.mark_failure(op["operation_id"], message, retryable=retryable)
            connection = "offline" if isinstance(exc, (NetworkError, TimeoutError)) else "error"
            self.store.set_meta("connection_status", connection)
            self.store.set_meta("status_updated_at", now_iso())
            return False

    def process_all(self, max_ops: int = 100) -> dict[str, int]:
        processed = succeeded = failed = 0
        for _ in range(max_ops):
            op = self.store.claim_next_operation()
            if not op:
                break
            result = self.process_once()
            processed += 1
            if result == 'conflict':
                failed += 1
                continue
            if result:
                succeeded += 1
            else:
                failed += 1
                break
        return {"processed": processed, "succeeded": succeeded, "failed": failed}

    @staticmethod
    def _relation_ids(value: Any) -> list[str]:
        result = []
        for entry in value if isinstance(value, list) else []:
            if isinstance(entry, str):
                result.append(entry)
            elif isinstance(entry, dict):
                result.extend(entry.get("record_ids") or [])
        return result

    def pull_remote(self) -> dict[str, Any]:
        """Publish a complete two-table snapshot only after BOTH reads succeed.

        Capture acknowledgements before the reads: a stale snapshot must never
        acknowledge a newer local write. The browser protects every other outbox ID.
        """
        self.verify_tables()
        completed = self.store.completed_operations()
        previous = json.loads(self.store.get_meta('remote_snapshot', '{}'))
        observed = set(previous.get('covered_operation_ids', []))
        # Capture the latest write result BEFORE reads. Only a remote read-back
        # matching that result can acknowledge new writes to the browser.
        groups = {}
        for operation in completed:
            key = (operation['table_name'], operation['local_id'])
            groups.setdefault(key, []).append(operation)
        write_results = {key: json.loads(self.store.get_meta(self._guard_key(*key), '{}')) for key in groups}
        conflicts = self.store.conflicted_operations()
        pull_generation = int(self.store.get_meta('pull_request_generation','0'))
        records = self.client.list_records(self.app_token, self.resolver.resolve(TODO_ITEM_TABLE))
        blocks = self.client.list_records(self.app_token, self.resolver.resolve(TODO_BLOCK_TABLE))
        remote_records = {TODO_ITEM_TABLE: records, TODO_BLOCK_TABLE: blocks}
        for key, operations in groups.items():
            latest = operations[-1]
            record = next((record for record in remote_records[key[0]] if record['record_id'] == latest['remote_record_id']), None)
            visible = bool(record and self._record_version(key[0], record.get('fields') or {}) == write_results[key].get('result'))
            if not record and latest['operation_type'] == 'archive':
                visible = True
            if visible:
                observed.update(operation['operation_id'] for operation in operations)
        covered = [operation['operation_id'] for operation in completed if operation['operation_id'] in observed]
        bags = {key: [] for key in BAG_OPTIONS}
        by_remote = {}
        archived_items = []
        mappings = []
        seen = set()
        for record in records:
            fields = record.get("fields") or {}
            remote_id = str(record["record_id"])
            local_id = self._parse_local_id_value(fields.get(ITEM_FIELDS["local_id"])) or f"remote-{remote_id}"
            if local_id in seen:
                raise SyncError("远程本地ID重复，停止拉取以避免覆盖")
            seen.add(local_id)
            mappings.append((TODO_ITEM_TABLE, local_id, remote_id))
            bag = next((key for key, name in BAG_OPTIONS.items() if fields.get(ITEM_FIELDS["bag"]) == name), None)
            title = self._parse_local_id_value(fields.get(ITEM_FIELDS["title"]))
            if not bag or not title:
                continue
            item = {"id": local_id, "title": title, "blocks": [], "remoteVersion": self._record_version(TODO_ITEM_TABLE, fields)}
            for key, field in (("kind", "sub_type"), ("status", "status"), ("importance", "importance"),
                               ("nextAction", "next_action"), ("why", "why"), ("note", "note"),
                               ("themes", "themes"), ("dueDate", "due_date"), ("deadlineType", "deadline_type")):
                item[key] = fields.get(ITEM_FIELDS[field], [] if key == "themes" else "")
            by_remote[remote_id] = item
            if item.get("status") == "已归档":
                item["bag"] = bag
                archived_items.append(item)
            else:
                bags[bag].append(item)
        local_by_remote = {remote_id: local_id for table, local_id, remote_id in mappings if table == TODO_ITEM_TABLE}
        for record in records:
            item = by_remote.get(str(record["record_id"]))
            parents = self._relation_ids((record.get("fields") or {}).get(ITEM_FIELDS["parent"]))
            if item and parents:
                item["parentLocalId"] = local_by_remote.get(parents[0], "")
        seen = set()
        for record in blocks:
            fields = record.get("fields") or {}
            remote_id = str(record["record_id"])
            local_id = self._parse_local_id_value(fields.get(BLOCK_FIELDS["local_id"])) or f"remote-{remote_id}"
            if local_id in seen:
                raise SyncError("远程小块本地ID重复，停止拉取")
            seen.add(local_id)
            mappings.append((TODO_BLOCK_TABLE, local_id, remote_id))
            parents = self._relation_ids(fields.get(BLOCK_FIELDS["parent"]))
            if len(parents) > 1:
                raise SyncError("一个小块关联了多个事项，请先选择唯一父事项")
            if not parents or parents[0] not in by_remote:
                continue
            by_remote[parents[0]]["blocks"].append({
                "id": local_id, "remoteVersion": self._record_version(TODO_BLOCK_TABLE, fields), "text": self._parse_local_id_value(fields.get(BLOCK_FIELDS["content"])),
                "ordered": fields.get(BLOCK_FIELDS["sequence_type"]) == "有序",
                "sort": float(fields.get(BLOCK_FIELDS["sort"]) or 0),
                "done": bool(fields.get(BLOCK_FIELDS["done"])),
            })
        for item in by_remote.values():
            item["blocks"].sort(key=lambda block: block["sort"])
        snapshot = {"items": bags, "archivedItems": archived_items, "covered_operation_ids": covered, "conflicted_operations": conflicts, "pull_generation": pull_generation, "pulled_at": now_iso()}
        self.store.publish_remote_snapshot(snapshot, mappings)
        return snapshot
