"""Central schema definitions for the local -> Feishu Bitable sync."""

TODO_ITEM_TABLE = "todo_事项"
TODO_BLOCK_TABLE = "todo_小块"
ALLOWED_TABLES = frozenset((TODO_ITEM_TABLE, TODO_BLOCK_TABLE))
TODO_PREFIX = "todo_"

# Feishu Bitable select option values used by the page / sync mapping.
BAG_OPTIONS = {
    "next": "下一步",
    "project": "项目·计划",
    "wish": "愿望",
    "maybe": "Maybe",
}
SUB_TYPE_OPTIONS = {"项目": "项目", "计划": "计划"}
STATUS_OPTIONS = {"待做", "待启动", "推进中", "等日期", "暂停", "已完成", "已归档"}
IMPORTANCE_OPTIONS = {"高", "中", "低"}

ITEM_FIELDS = {
    "title": "标题",
    "bag": "袋子",
    "sub_type": "子类型",
    "status": "状态",
    "importance": "重要性",
    "next_action": "下一步",
    "why": "主旨·为什么",
    "note": "具体画面·备注",
    "themes": "主题",
    "due_date": "截止日期",
    "deadline_type": "期限类型",
    "parent": "所属项目·计划",
    "local_id": "本地ID",
}

BLOCK_FIELDS = {
    "content": "内容",
    "parent": "所属事项",
    "sequence_type": "顺序类型",
    "sort": "排序",
    "done": "完成",
    "local_id": "本地ID",
}

# These are the fields the sync program expects to exist in the remote tables.
REQUIRED_ITEM_FIELDS = tuple(ITEM_FIELDS.values())
REQUIRED_BLOCK_FIELDS = tuple(BLOCK_FIELDS.values())
