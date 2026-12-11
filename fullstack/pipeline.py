"""餐饮后厨排程与出餐调度（业务入口）。

本模块把题面中的六类午高峰故障收敛为一套有状态的后厨调度引擎，对外只保留
README 约定的三个入口：

- prepare(items)：可选的批量预处理，规范化记录并返回等长记录列表，不改跨批状态。
- process(batch, options=None)：按时间顺序处理一批业务记录，返回与 batch 等长、
  同序的结果列表；跨批状态保存在引擎单例中，reset() 清空。
- reset()：清空全部跨批状态（订单、桌台批次、打印机、告警、缓存）。

六条业务缺陷与实现位置一一对应：

1. 先下单排在最后 —— 每单分配单调递增 seq，全局队列按 (优先级档位 DESC, seq ASC)
   排序，普通单严格 FIFO，任何路径都不使用头插/反转。见 KitchenEngine.queue_order。
2. 加菜插到最前面、凉菜先出 —— 加菜只挂到原订单/桌台的新一轮批次，不改变原单
   seq 与队列位置；菜品任务一律入站队列尾部；同轮菜品按桌台合并为一个出餐批次，
   未齐不释放（默认 batch_mode="table"）。
3. 超时无提示 —— tick/任意记录携带时钟，按 warn/overdue/critical 阈值生成
   TIMEOUT_WARNING / ORDER_OVERDUE / ORDER_CRITICAL 告警（同单同级别去重）；
   催单记录累加 urge_count、生成 CUSTOMER_URGED 告警并提升优先级档位。
4. 退菜厨房还在做、做好没人取 —— cancel 把菜品/任务置 cancelled，撤销仍在排队
   的打印作业，向对应工位发取消通知；已就绪才退的菜置 waste 并生成
   CANCEL_AFTER_READY 告警，同时移出出餐批次，杜绝无人取餐。
5. 一台打单机损坏、订单全压另一台 —— 打印机池带健康状态；故障时把该机队列中的
   打印作业全部迁移到健康打印机（failover）并告警；双机健康时按队列深度/已分配
   数做最少负载均衡；全部不可用时作业挂起并告警 ALL_PRINTERS_DOWN。
6. 同桌分三次出、间隔十分钟 —— 同一订单同一轮的菜品共享 batch_id，默认合并为
   一个桌台批次，全部就绪后在同一时刻一次性 release，serve 时同一时刻出餐。

此外兼容仓库基线（git 历史 781074e 中 bench/probe.py 的编码口径）：
记录若为 {"values": [8 个 0..39 整数]}，结果为 {"label": sum(values) % 8}，
走无状态纯函数热路径，不接触业务引擎。

业务记录支持的字段名同时兼容中英文别名；典型记录见模块末尾 _DEMO 场景与
tests/test_kitchen.py。
"""

from __future__ import annotations

import copy
import json
import re
from collections import OrderedDict
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# 常量与类别口径
# ---------------------------------------------------------------------------

# 历史类别标签语义（与基线 probe 的 0..7 枚举一致）：
# 0=出餐 1=排队 2=优先插单 3=超时预警 4=重做 5=取消 6=设备故障 7=需复核
LABEL_SERVE = 0
LABEL_QUEUE = 1
LABEL_PRIORITY = 2
LABEL_TIMEOUT = 3
LABEL_REDO = 4
LABEL_CANCEL = 5
LABEL_DEVICE = 6
LABEL_REVIEW = 7

LABEL_NAMES = {
    0: "出餐",
    1: "排队",
    2: "优先插单",
    3: "超时预警",
    4: "重做",
    5: "取消",
    6: "设备故障",
    7: "需复核",
}

CN_TZ = timezone(timedelta(hours=8))
# 午高峰基准时钟：2026-12-12 11:30:00 +08:00
DEFAULT_NOW = datetime(2026, 12, 12, 11, 30, tzinfo=CN_TZ).timestamp()

# 品类 -> (工位, 上菜课程序, 默认制作秒数)
CATEGORY_RULES = [
    (("凉菜", "冷菜", "凉拌", "冷盘", "开胃", "泡菜", "沙拉", "cold", "appetizer"),
     "cold", 0, 120),
    (("汤", "羹", "盅", "soup"), "soup", 2, 480),
    (("主食", "米饭", "饭", "面", "粉", "馒头", "饺子", "包子", "粥", "staple", "noodle", "rice"),
     "staple", 3, 300),
    (("饮品", "饮料", "茶", "汁", "可乐", "啤酒", "咖啡", "奶", "水", "drink", "beverage", "bar"),
     "bar", 4, 60),
    (("甜品", "甜点", "糕", "布丁", "冰淇淋", "dessert", "sweet"), "dessert", 5, 120),
    (("热菜", "热炒", "炒菜", "主菜", "红烧", "清蒸", "煎", "炸", "炖", "焖", "煲",
      "宫保", "鱼香", "麻婆", "回锅", "炒", "烧", "hot", "main", "wok"),
     "hot", 1, 600),
]
STATION_NAMES = {
    "cold": "凉菜间",
    "hot": "热厨",
    "soup": "汤档",
    "staple": "主食档",
    "bar": "水吧",
    "dessert": "甜品档",
    "default": "厨房",
}

HEALTHY_PRINTER_STATUS = {"online", "healthy", "ok", "normal", "ready", "up", "idle", "在线", "正常", "健康"}
FAULT_PRINTER_STATUS = {
    "fault", "broken", "error", "offline", "down", "disabled", "jam",
    "故障", "坏了", "损坏", "离线", "宕机", "卡纸", "异常",
}

DEFAULT_CONFIG = {
    "warn_seconds": 15 * 60,        # 15 分钟预警
    "overdue_seconds": 20 * 60,     # 20 分钟判超时
    "critical_seconds": 30 * 60,    # 30 分钟严重超时
    "batch_mode": "table",          # table=同桌同轮合一批；course=按课程分批
    "overload_queue_depth": 30,     # 单台打印机积压告警阈值
}

_ACTIVE_ITEM_STATUS = {"pending", "printed", "preparing", "ready"}
_TERMINAL_ITEM_STATUS = {"served", "cancelled"}


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

def _norm_key(key):
    return str(key).strip().lower().replace(" ", "").replace("_", "")


def _pick(rec, *names):
    """按别名取字段：先精确（忽略大小写/空格/下划线），再按归一化键匹配中文原名。"""
    if not isinstance(rec, dict):
        return None
    lowered = {_norm_key(k): v for k, v in rec.items()}
    for name in names:
        if name in rec:
            value = rec[name]
            if value is not None:
                return value
    for name in names:
        key = _norm_key(name)
        if key in lowered and lowered[key] is not None:
            return lowered[key]
    return None


def _as_str(value, default=None):
    if value is None:
        return default
    if isinstance(value, str):
        return value.strip()
    return str(value)


def _as_int(value, default=0):
    try:
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return default
            return int(float(text))
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_list(value):
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value]


def parse_time(value, default=None):
    """把多种时间表达解析为 epoch 秒；无法解析时返回 default。"""
    if value is None:
        return default
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        number = float(value)
        if number > 1e12:  # 毫秒时间戳
            number /= 1000.0
        return number
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=CN_TZ)
        return dt.timestamp()
    if hasattr(value, "year") and hasattr(value, "day"):  # date
        return datetime(value.year, value.month, value.day, tzinfo=CN_TZ).timestamp()
    text = str(value).strip()
    if not text:
        return default
    try:
        return float(text)
    except ValueError:
        pass
    # 2026年12月12日 11:30 / 2026年12月12号 11:30:00
    import re
    cn = re.match(
        r"(\d{4})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*[日号]?\s*"
        r"(?:(\d{1,2})\s*[:：]\s*(\d{1,2})\s*(?:[:：]\s*(\d{1,2})?)?)?",
        text,
    )
    if cn:
        year, month, day = (int(cn.group(i)) for i in range(1, 4))
        hour = int(cn.group(4) or 0)
        minute = int(cn.group(5) or 0)
        second = int(cn.group(6) or 0)
        return datetime(year, month, day, hour, minute, second, tzinfo=CN_TZ).timestamp()
    # HH:MM[:SS]：与默认时钟同一天
    hm = re.fullmatch(r"(\d{1,2})[:：](\d{2})(?:[:：](\d{2}))?", text)
    if hm and default is not None:
        base = datetime.fromtimestamp(default, CN_TZ)
        return base.replace(
            hour=int(hm.group(1)), minute=int(hm.group(2)),
            second=int(hm.group(3) or 0), microsecond=0,
        ).timestamp()
    iso = text.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=CN_TZ)
        return dt.timestamp()
    except ValueError:
        return default


def encode_label(values):
    """基线口径：sum(values) % 8，Python 取模对负数也落在 0..7。"""
    total = 0
    for value in values:
        total += int(value)
    return total % 8


def is_encoded_record(rec):
    return (
        isinstance(rec, dict)
        and len(rec) == 1
        and "values" in rec
        and isinstance(rec["values"], list)
    )


def classify_category(raw_category, name):
    text = f"{raw_category or ''} {name or ''}".lower()
    for keywords, station, course, prep in CATEGORY_RULES:
        for keyword in keywords:
            if str(keyword).lower() in text:
                return station, course, prep
    return "hot", 1, 600


# 记录类型识别（显式 type/action 优先，中文别名与子串兜底）
_TYPE_GROUPS = [
    ("order", ("order", "create_order", "new_order", "place_order", "submit_order",
               "order_created", "下单", "接单", "开单", "新单", "订单创建")),
    ("add", ("add_item", "add_items", "add_dish", "add_dishes", "append_item",
             "append", "add", "加菜", "加单", "加点", "追加菜", "追加")),
    ("cancel", ("cancel_order", "cancel_item", "cancel_dish", "cancel_items",
                "cancel", "取消订单", "取消", "退菜", "退单", "撤单")),
    ("ready", ("item_ready", "dish_ready", "order_ready", "ready", "done",
               "completed", "cooked", "做好", "出餐就绪", "制作完成", "完成")),
    ("serve", ("serve", "served", "pickup", "pick_up", "handover", "deliver",
               "上菜", "出菜", "取餐", "传菜", "上桌", "出餐")),
    ("urge", ("urge_order", "urge", "remind", "reminder", "nudge",
              "催单", "催菜", "催促", "催一下", "催")),
    ("printer", ("printer_status", "printer_fault", "printer", "printers",
                "print_fault", "device_status", "device_fault", "device",
                "打单机", "打印机", "打印设备", "设备故障", "设备状态", "设备")),
    ("tick", ("tick", "advance", "heartbeat", "clock", "time_tick",
              "巡检", "时间推进", "推进时间", "心跳")),
    ("redo", ("redo", "remake", "reprint", "recook", "重做", "重打", "返炒", "重新制作")),
    ("start", ("start_cooking", "start", "cooking", "begin", "started",
               "开工", "开始制作", "下锅", "开始做")),
    ("print_ack", ("print_done", "printed", "print_ack", "ack_print",
                   "打印完成", "出单完成", "已打印")),
    ("query", ("query", "snapshot", "get_status", "status_query",
               "查询", "状态查询", "快照")),
]
_TYPE_TO_KIND = {}
for _kind, _words in _TYPE_GROUPS:
    for _word in _words:
        _TYPE_TO_KIND[_norm_key(_word)] = _kind

_CANCEL_WORDS = {"cancelled", "canceled", "cancel", "已取消", "退菜", "退单", "取消"}
_FAULT_WORDS = {w for w in FAULT_PRINTER_STATUS}
_HEALTHY_WORDS = {w for w in HEALTHY_PRINTER_STATUS}
_READY_WORDS = {"ready", "done", "completed", "cooked", "ready_to_serve", "就绪", "做好", "完成"}
_SERVED_WORDS = {"served", "picked", "pickup", "handed", "已上菜", "已出餐", "已取餐", "已上桌"}


def detect_kind(rec):
    """识别业务记录类型；返回 order/add/cancel/.../unknown。"""
    explicit = _pick(rec, "type", "event", "action", "op", "operation", "cmd",
                     "kind", "命令", "类型", "事件", "动作")
    if explicit is not None:
        token = _norm_key(explicit)
        if token in _TYPE_TO_KIND:
            return _TYPE_TO_KIND[token]
        for norm_word, kind in _TYPE_TO_KIND.items():
            if norm_word and norm_word in token:
                return kind
    # 结构化兜底
    if isinstance(_pick(rec, "printers", "打印机列表", "打单机列表"), list):
        return "printer"
    if _pick(rec, "printer_id", "printer_no", "device_id", "printer",
             "打印机id", "打单机id", "打单机", "打印机", "设备id", "设备") is not None:
        return "printer"
    if _pick(rec, "urge_count", "urged", "催单次数", "催促次数") is not None:
        return "urge"
    cancel_flag = _pick(rec, "cancel", "is_cancel", "cancelled")
    status_value = _as_str(_pick(rec, "status", "state", "health", "状态"), "").lower()
    if cancel_flag is True or (isinstance(cancel_flag, str) and _norm_key(cancel_flag) in {_norm_key(w) for w in _CANCEL_WORDS}):
        return "cancel"
    if status_value in {_norm_key(w) for w in _CANCEL_WORDS}:
        return "cancel"
    if status_value in {_norm_key(w) for w in _SERVED_WORDS}:
        return "serve"
    if status_value in {_norm_key(w) for w in _READY_WORDS}:
        return "ready"
    if _pick(rec, "items", "dishes", "dish_list", "items_list", "菜品", "菜品列表", "点菜明细", "明细") is not None:
        return "order"
    if _pick(rec, "item_id", "dish_id", "dish", "dish_name", "name", "菜名", "菜品名称") is not None:
        if _pick(rec, "is_add", "add", "added", "加菜") is not None:
            return "add"
        return "order"
    if _pick(rec, "now", "at", "timestamp", "current_time", "ts", "时刻", "当前时间") is not None:
        return "tick"
    if _pick(rec, "query", "snapshot", "查询") is not None:
        return "query"
    return "unknown"


# ---------------------------------------------------------------------------
# 引擎
# ---------------------------------------------------------------------------

class KitchenEngine:
    """有状态的后厨调度引擎：订单、桌台批次、工位任务、打印池与告警。"""

    def __init__(self):
        self.now = DEFAULT_NOW
        self.config = dict(DEFAULT_CONFIG)
        self.order_seq = 0
        self.item_seq = 0
        self.alert_seq = 0
        self.job_seq = 0
        self.orders = {}          # order_id -> order dict
        self.items = {}           # item_id -> item dict（全局索引）
        self.tables = {}          # table_id -> {"table_id","order_ids":[],"batches":[]}
        self.printers = OrderedDict()  # printer_id -> printer dict
        self.print_jobs = {}      # job_id -> job dict
        self.station_queues = {station: [] for station in
                               ("cold", "hot", "soup", "staple", "bar", "dessert", "default")}
        self.alerts = []
        self._alert_dedup = set()
        self._last_alerts = []
        self.current_kind = "order"

    # -- 批次入口 ----------------------------------------------------------

    def begin_batch(self, options):
        options = options or {}
        for key in ("warn_seconds", "overdue_seconds", "timeout_seconds",
                    "critical_seconds", "batch_mode", "batch_size",
                    "overload_queue_depth"):
            if key in options and options[key] is not None:
                target = "overdue_seconds" if key == "timeout_seconds" else key
                self.config[target] = options[key]
        now = parse_time(_pick(options, "now", "clock", "time", "当前时间", "时刻"),
                         default=None)
        if now is not None:
            self.now = now
        fleet = _pick(options, "printers", "printer_fleet", "打印机", "打单机")
        if isinstance(fleet, list):
            for spec in fleet:
                self.register_printer(spec)
        elif isinstance(fleet, dict) and isinstance(fleet.get("printers"), list):
            for spec in fleet["printers"]:
                self.register_printer(spec)

    # -- 主分发 ------------------------------------------------------------

    def alert(self, code, severity, message, order_id=None, table_id=None,
               dedup_key=None, **extra):
        self.alert_seq += 1
        record = {
            "alert_id": f"AL{self.alert_seq:05d}",
            "code": code,
            "severity": severity,
            "at": round(self.now, 3),
            "order_id": order_id,
            "table_id": table_id,
            "message": message,
        }
        record.update(extra)
        self.alerts.append(record)
        self._last_alerts.append(record)
        if dedup_key is not None:
            self._alert_dedup.add(dedup_key)
        return record

    def alert_once(self, key, code, severity, message, **extra):
        """同一 dedup key 只告警一次（用于阈值告警、全机瘫痪、打印机积压）。"""
        if key in self._alert_dedup:
            return None
        self._alert_dedup.add(key)
        return self.alert(code, severity, message, **extra)

    # -- 主分发 ------------------------------------------------------------

    def apply(self, rec, options, index):
        self._last_alerts = []
        if not isinstance(rec, dict):
            return self._base_result("unknown", LABEL_REVIEW, index,
                                     ok=False, message="业务记录必须是对象")
        if is_encoded_record(rec):
            return {"ok": True, "kind": "encoded", "label": encode_label(rec["values"])}
        # 记录自带的时钟（now/at/timestamp/time/时间 等）统一推进引擎时钟，
        # 保证超时/出餐时间在确定性场景下可注入、可复现。
        clock = self._resolve_clock(rec)
        if clock is not None:
            self.now = clock
        kind = detect_kind(rec)
        self.current_kind = kind
        handler = getattr(self, f"handle_{kind}", self.handle_unknown)
        return handler(rec, options or {}, index)

    def _base_result(self, kind, label, index, ok=True, message="", **extra):
        result = {"ok": bool(ok), "kind": kind, "label": label, "index": index}
        result.update(extra)
        if message:
            result["message"] = message
        result["alerts"] = copy.deepcopy(self._last_alerts)
        return result

    def handle_unknown(self, rec, options, index):
        return self._base_result(
            "unknown", LABEL_REVIEW, index, ok=False,
            message="无法识别的业务记录，已转人工复核：%s"
                    % json.dumps(rec, ensure_ascii=False, default=str)[:160],
            record=copy.deepcopy(rec),
        )

    # -- 记录规范化 --------------------------------------------------------

    def _resolve_order_id(self, rec):
        value = _pick(rec, "order_id", "order_no", "order_number", "ticket_id",
                      "orderId", "orderNo", "订单号", "单号", "订单ID", "订单编号")
        return _as_str(value)

    def _resolve_table_id(self, rec):
        value = _pick(rec, "table_id", "table", "table_no", "tableNo", "desk",
                      "table_number", "桌号", "台号", "桌子", "餐桌")
        text = _as_str(value)
        return text if text not in ("", "None") else None

    def _resolve_clock(self, rec, default=None):
        raw = _pick(rec, "now", "at", "timestamp", "time", "current_time",
                    "ts", "时刻", "当前时间", "时间")
        return parse_time(raw, default=self.now if default is None else default)

    @staticmethod
    def _slug(text):
        return re.sub(r"[\s#:：/\\,，。]+", "_", str(text)).strip("_")[:40] or "dish"

    def _normalize_items(self, raw_items, order_id, batch_id, added=False):
        """把原始菜品记录规范化为引擎菜品；ID 确定性生成，重复送达幂等复用。"""
        items = []
        for position, raw in enumerate(_as_list(raw_items)):
            if isinstance(raw, str):
                raw = {"name": raw}
            if not isinstance(raw, dict):
                raw = {"name": str(raw)}
            name = _as_str(_pick(raw, "name", "dish", "dish_name", "dishName",
                                 "菜品", "菜名", "名称", "item_name"), "未命名菜品")
            raw_category = _pick(raw, "category", "cat", "dish_category", "type",
                                 "kind", "分类", "品类", "类别", "菜系")
            station, course, prep_default = classify_category(raw_category, name)
            station = _as_str(_pick(raw, "station", "workstation", "工位", "档口"), station)
            if station not in self.station_queues:
                station = "default"
            prep = _as_int(_pick(raw, "prep_seconds", "cook_seconds", "duration_seconds",
                                 "制作秒数", "制作时长秒"), None)
            if prep is None:
                prep_minutes = _as_int(_pick(raw, "prep_minutes", "cook_minutes",
                                             "制作分钟", "烹饪时间"), 0)
                prep = prep_minutes * 60 if prep_minutes else prep_default
            qty = max(1, _as_int(_pick(raw, "qty", "quantity", "count", "份数", "数量"), 1))
            explicit_id = _pick(raw, "item_id", "dish_id", "itemId", "dishId",
                                "菜品ID", "菜品编号", "id")
            if explicit_id is not None:
                item_id = _as_str(explicit_id)
                if item_id in self.items and self.items[item_id].get("order_id") != order_id:
                    self.item_seq += 1
                    item_id = f"{item_id}-{self.item_seq:04d}"
            else:
                # 确定性 ID：同订单 + 列表位置 + 菜名，重复处理同一批不会产生新菜
                item_id = f"{order_id}#I{position:02d}-{self._slug(name)}"
            existing = self.items.get(item_id)
            if existing is not None and existing.get("order_id") == order_id:
                items.append(existing)
                continue
            self.item_seq += 1
            item = {
                "item_id": item_id,
                "name": name,
                "category": _as_str(raw_category) if raw_category is not None
                else STATION_NAMES.get(station, station),
                "station": station,
                "course": course,
                "qty": qty,
                "prep_seconds": prep,
                "status": "pending",
                "order_id": order_id,
                "table_id": None,  # 由调用方填
                "seq": self.item_seq,
                "position": position,
                "batch_id": batch_id,
                "added": bool(added),
                "ready_at": None,
                "started_at": None,
                "served_at": None,
                "cancelled_at": None,
                "disposition": None,
            }
            self.items[item_id] = item
            self.station_queues[station].append(item_id)
            items.append(item)
        return items

    def _table_state(self, table_id):
        if table_id is None:
            return None
        table = self.tables.get(table_id)
        if table is None:
            table = {"table_id": table_id, "order_ids": [], "batches": []}
            self.tables[table_id] = table
        return table

    def _batch_plan(self, order, items, round_no):
        """按 batch_mode 给本轮菜品分配批次，返回 [(batch_id, [item...])]。"""
        mode = self.config.get("batch_mode", "table")
        if mode == "course":
            groups = OrderedDict()
            for item in sorted(items, key=lambda it: (it["course"], it["seq"])):
                groups.setdefault(item["course"], []).append(item)
            plan = []
            for course, course_items in groups.items():
                batch_id = f"B-{order['order_id']}-R{round_no}-C{course}"
                plan.append((batch_id, course_items))
            return plan
        batch_id = f"B-{order['order_id']}-R{round_no}"
        return [(batch_id, list(items))]

    def _ensure_batches(self, order, items, round_no):
        table = self._table_state(order["table_id"])
        batches = []
        for batch_id, members in self._batch_plan(order, items, round_no):
            for item in members:
                item["batch_id"] = batch_id
            batch = {
                "batch_id": batch_id,
                "table_id": order["table_id"],
                "order_id": order["order_id"],
                "round": round_no,
                "mode": self.config.get("batch_mode", "table"),
                "member_item_ids": [it["item_id"] for it in members],
                "status": "waiting",  # waiting -> released -> served / cancelled
                "created_at": order["created_at"],
                "released_at": None,
                "served_at": None,
            }
            if table is not None:
                table["batches"].append(batch)
            batches.append(batch)
        return batches

    # -- 队列排序（修复点 1）----------------------------------------------

    def _active_orders(self):
        return [o for o in self.orders.values() if o["status"] != "cancelled"]

    def queue_order(self):
        """全局出餐队列：优先级档位高者在前，同档严格按下单 seq 升序（FIFO）。"""
        return sorted(self._active_orders(), key=lambda o: (-o["priority_tier"], o["seq"]))

    def _queue_position(self, order_id):
        for position, order in enumerate(self.queue_order(), start=1):
            if order["order_id"] == order_id:
                return position
        return None

    def _order_age(self, order, now=None):
        now = self.now if now is None else now
        return max(0.0, now - order["created_at"])

    def _is_overdue(self, order, age=None):
        age = self._order_age(order) if age is None else age
        threshold = order.get("sla_seconds") or self.config["overdue_seconds"]
        return age >= threshold

    # -- 打印机池（修复点 5）----------------------------------------------

    def register_printer(self, spec):
        if isinstance(spec, str):
            spec = {"printer_id": spec}
        if not isinstance(spec, dict):
            return None
        pid = _as_str(_pick(spec, "printer_id", "printer_no", "device_id", "id",
                            "printerId", "打印机id", "打单机id", "打印机编号"),
                      f"PRINTER-{len(self.printers) + 1}")
        existing = self.printers.get(pid)
        status_raw = _pick(spec, "status", "state", "health", "state_text", "状态", "健康")
        status = self._normalize_printer_status(status_raw)
        zones_raw = _pick(spec, "zones", "stations", "zone", "station", "适用工位", "工位")
        zones = [str(z) for z in _as_list(zones_raw)] if zones_raw is not None else []
        name = _as_str(_pick(spec, "name", "printer_name", "名称", "打印机名称"), pid)
        if existing is None:
            printer = {
                "printer_id": pid,
                "name": name,
                "status": status,
                "zones": zones,
                "queue": [],
                "assigned": 0,
                "printed": 0,
                "fault_reason": _as_str(_pick(spec, "reason", "fault_reason", "error",
                                              "故障原因", "原因"), None),
                "updated_at": self.now,
            }
            self.printers[pid] = printer
            if status not in HEALTHY_PRINTER_STATUS:
                self._printer_fault_alert(printer, None)
        else:
            old_status = existing["status"]
            existing["name"] = name or existing["name"]
            if zones:
                existing["zones"] = zones
            if status is not None:
                existing["status"] = status
            existing["updated_at"] = self.now
            if status not in HEALTHY_PRINTER_STATUS and old_status in HEALTHY_PRINTER_STATUS:
                reason = _as_str(_pick(spec, "reason", "fault_reason", "error",
                                       "故障原因", "原因"), existing.get("fault_reason"))
                existing["fault_reason"] = reason
                moved = self._migrate_printer_jobs(pid)
                self._printer_fault_alert(existing, moved)
            elif status in HEALTHY_PRINTER_STATUS and old_status not in HEALTHY_PRINTER_STATUS:
                existing["fault_reason"] = None
                self.alert("PRINTER_RECOVERED", "info",
                           f"打印机 {pid}（{existing['name']}）已恢复在线", )
        return self.printers[pid]

    @staticmethod
    def _normalize_printer_status(raw):
        if raw is None:
            return "online"
        token = _norm_key(raw)
        if token in {_norm_key(w) for w in FAULT_PRINTER_STATUS}:
            return "fault" if token not in {_norm_key("offline"), _norm_key("离线"),
                                            _norm_key("down")} else "offline"
        if token in {_norm_key(w) for w in HEALTHY_PRINTER_STATUS}:
            return "online"
        lowered = str(raw).lower()
        if any(word in lowered for word in ("fault", "broken", "error", "offline", "down", "jam")):
            return "fault"
        if any(word in str(raw) for word in ("故障", "坏", "损", "离线", "异常", "卡纸")):
            return "fault"
        return "online"

    def _printer_fault_alert(self, printer, moved):
        count = len(moved or [])
        message = f"打印机 {printer['printer_id']}（{printer['name']}）故障"
        if printer.get("fault_reason"):
            message += f"：{printer['fault_reason']}"
        if count:
            message += f"，已将该机 {count} 个积压打印作业转移到健康打印机"
        self.alert("PRINTER_FAULT", "critical", message,
                   printer_id=printer["printer_id"], migrated_jobs=count,
                   failovers=moved or [])
        if not any(p["status"] in HEALTHY_PRINTER_STATUS for p in self.printers.values()):
            self.alert_once("ALL_PRINTERS_DOWN", "ALL_PRINTERS_DOWN", "critical",
                            "所有打印机均不可用，新订单打印作业挂起，需立即处理设备")

    def _select_printer(self, zone=None, exclude=None):
        candidates = [p for pid, p in self.printers.items()
                      if pid != exclude and p["status"] in HEALTHY_PRINTER_STATUS]
        if zone:
            affinity = [p for p in candidates if not p["zones"] or zone in p["zones"]]
            if affinity:
                candidates = affinity
        if not candidates:
            return None
        # 最少积压优先，其次累计分配数，最后 id，保证双机健康时均匀分担
        return min(candidates, key=lambda p: (len(p["queue"]), p["assigned"], p["printer_id"]))

    def _ensure_default_printer(self):
        if not self.printers:
            self.register_printer({"printer_id": "PRINTER-DEFAULT", "name": "默认打单机",
                                  "status": "online"})
        return self.printers.get("PRINTER-DEFAULT")

    def _route_print_job(self, order, kind="order", zone=None):
        self.job_seq += 1
        job_id = f"JOB{self.job_seq:05d}"
        job = {
            "job_id": job_id,
            "order_id": order["order_id"],
            "table_id": order["table_id"],
            "kind": kind,
            "zone": zone,
            "printer_id": None,
            "status": "queued",  # queued / printed / cancelled / unrouted
            "created_at": self.now,
            "migrated_from": None,
        }
        self.print_jobs[job_id] = job
        printer = self._select_printer(zone=zone)
        if printer is None and not self.printers:
            printer = self._ensure_default_printer()
        if printer is None:
            job["status"] = "unrouted"
            self.alert_once("ALL_PRINTERS_DOWN", "ALL_PRINTERS_DOWN", "critical",
                            "所有打印机均不可用，打印作业挂起，需立即处理设备")
            return {"job_id": job_id, "printer_id": None, "status": "unrouted",
                    "failover": False}
        job["printer_id"] = printer["printer_id"]
        printer["queue"].append(job_id)
        printer["assigned"] += 1
        depth = len(printer["queue"])
        if depth >= int(self.config["overload_queue_depth"]):
            self.alert_once(f"PRINTER_OVERLOAD:{printer['printer_id']}",
                             "PRINTER_OVERLOAD", "warning",
                             f"打印机 {printer['printer_id']} 积压 {depth} 个作业，"
                             "请关注出单速度或启用备用机",
                             printer_id=printer["printer_id"], queue_depth=depth)
        return {"job_id": job_id, "printer_id": printer["printer_id"],
                "status": "queued", "queue_depth": depth, "failover": False}

    def _migrate_printer_jobs(self, pid):
        printer = self.printers.get(pid)
        if printer is None:
            return []
        job_ids = list(printer["queue"])
        printer["queue"].clear()
        moved = []
        for job_id in job_ids:
            job = self.print_jobs.get(job_id)
            if job is None or job["status"] == "cancelled":
                continue
            target = self._select_printer(zone=job.get("zone"), exclude=pid)
            if target is None:
                job["printer_id"] = None
                job["status"] = "unrouted"
                moved.append({"job_id": job_id, "order_id": job["order_id"], "to": None})
                continue
            job["migrated_from"] = pid
            job["printer_id"] = target["printer_id"]
            job["status"] = "queued"
            target["queue"].append(job_id)
            target["assigned"] += 1
            moved.append({"job_id": job_id, "order_id": job["order_id"],
                          "to": target["printer_id"]})
        return moved

    # -- 超时巡检（修复点 3）----------------------------------------------

    def evaluate_timeouts(self, now=None):
        now = self.now if now is None else now
        raised = []
        for order in self._active_orders():
            active_items = [it for it in order["items"]
                            if it["status"] not in ("cancelled", "served")]
            if not active_items:
                continue
            age = self._order_age(order, now)
            warn = float(self.config["warn_seconds"])
            over = float(order.get("sla_seconds") or self.config["overdue_seconds"])
            crit = float(self.config["critical_seconds"])
            if order.get("sla_seconds"):
                warn = min(warn, over * 0.75)
                crit = max(crit, over * 1.5)
            code, severity, threshold = None, None, None
            if age >= crit:
                code, severity, threshold = "ORDER_CRITICAL", "critical", int(crit)
            elif age >= over:
                code, severity, threshold = "ORDER_OVERDUE", "error", int(over)
            elif age >= warn:
                code, severity, threshold = "TIMEOUT_WARNING", "warning", int(warn)
            if code and code not in order["alerted"]:
                order["alerted"].add(code)
                alert = self.alert(
                    code, severity,
                    f"订单 {order['order_id']}（桌台 {order['table_id'] or '无'}）"
                    f"已等待 {int(age)} 秒，超过 {code} 阈值 {threshold} 秒，"
                    "请立即催办/优先出餐",
                    order_id=order["order_id"], table_id=order["table_id"],
                    wait_seconds=int(age), threshold_seconds=threshold,
                    urge_count=order["urge_count"],
                )
                raised.append(alert)
            order["wait_seconds"] = int(age)
            order["overdue"] = age >= over
        return raised

    def evaluate_batches(self, now=None):
        """就绪成员齐全的等待批次一次性释放（修复点 6 的合批出口）。"""
        now = self.now if now is None else now
        released = []
        for table in self.tables.values():
            for batch in table["batches"]:
                if batch["status"] != "waiting":
                    continue
                members = [self.items[i] for i in batch["member_item_ids"]
                           if i in self.items]
                active = [it for it in members if it["status"] != "cancelled"]
                if not active:
                    batch["status"] = "cancelled"
                    continue
                if all(it["status"] in ("ready", "served") for it in active):
                    batch["status"] = "released"
                    batch["released_at"] = round(now, 3)
                    released.append(copy.deepcopy(batch))
        return released

    # -- 视图 --------------------------------------------------------------

    def _item_view(self, item):
        return {k: item.get(k) for k in (
            "item_id", "name", "category", "station", "course", "qty",
            "prep_seconds", "status", "order_id", "table_id", "seq",
            "batch_id", "added", "ready_at", "started_at", "served_at",
            "cancelled_at", "disposition", "redo_of")}

    def _order_view(self, order):
        age = self._order_age(order)
        return {
            "order_id": order["order_id"],
            "seq": order["seq"],
            "table_id": order["table_id"],
            "created_at": round(order["created_at"], 3),
            "status": order["status"],
            "priority_tier": order["priority_tier"],
            "urge_count": order["urge_count"],
            "queue_position": self._queue_position(order["order_id"]),
            "wait_seconds": int(age),
            "overdue": self._is_overdue(order, age),
            "sla_seconds": order.get("sla_seconds"),
            "items": [self._item_view(it) for it in order["items"]],
        }

    def snapshot(self):
        queue = []
        for position, order in enumerate(self.queue_order(), start=1):
            view = self._order_view(order)
            view["queue_position"] = position
            queue.append(view)
        tables = {}
        for tid, table in self.tables.items():
            tables[tid] = {
                "table_id": tid,
                "order_ids": list(table["order_ids"]),
                "batches": copy.deepcopy(table["batches"]),
            }
        printers = {}
        for pid, printer in self.printers.items():
            printers[pid] = {
                "printer_id": pid,
                "name": printer["name"],
                "status": printer["status"],
                "zones": list(printer["zones"]),
                "queue": list(printer["queue"]),
                "queue_depth": len(printer["queue"]),
                "assigned": printer["assigned"],
                "printed": printer["printed"],
                "fault_reason": printer.get("fault_reason"),
                "updated_at": round(printer["updated_at"], 3),
            }
        stations = {}
        for station, ids in self.station_queues.items():
            active = [self._item_view(self.items[i]) for i in ids
                      if i in self.items and self.items[i]["status"] in _ACTIVE_ITEM_STATUS]
            if active:
                stations[station] = active
        return {
            "now": round(self.now, 3),
            "seq": self.order_seq,
            "queue_order": [o["order_id"] for o in queue],
            "queue": queue,
            "orders": {oid: self._order_view(o) for oid, o in self.orders.items()},
            "tables": tables,
            "stations": stations,
            "printers": printers,
            "print_jobs": copy.deepcopy(self.print_jobs),
            "alerts": copy.deepcopy(self.alerts),
            "counts": {
                "orders": len(self.orders),
                "active_orders": len(self._active_orders()),
                "items": len(self.items),
                "alerts": len(self.alerts),
                "printers": len(self.printers),
                "printers_online": sum(1 for p in self.printers.values()
                                       if p["status"] in HEALTHY_PRINTER_STATUS),
                "printers_fault": sum(1 for p in self.printers.values()
                                      if p["status"] not in HEALTHY_PRINTER_STATUS),
            },
        }

    # -- 各类记录处理 ------------------------------------------------------

    def _attach_table(self, order, table_id):
        order["table_id"] = table_id
        for item in order["items"]:
            item["table_id"] = table_id
        table = self._table_state(table_id)
        if table is not None and order["order_id"] not in table["order_ids"]:
            table["order_ids"].append(order["order_id"])

    def handle_order(self, rec, options, index):
        oid = self._resolve_order_id(rec)
        if oid is None:
            self.order_seq += 1
            oid = f"ORD-{self.order_seq:04d}"
        existing = self.orders.get(oid)
        if existing is not None:
            # 同一订单重复送达：幂等合并新菜品，不重复建单、不改变队列位置
            raw_items = _pick(rec, "items", "dishes", "dish_list", "items_list",
                              "菜品", "菜品列表", "点菜明细", "明细")
            merged = self._merge_into_order(existing, raw_items, added=True)
            return self._order_result(existing, index, LABEL_QUEUE,
                                      message=f"订单 {oid} 已存在，幂等合并 {len(merged)} 道菜品",
                                      extra={"merged_item_ids": merged, "idempotent": True})
        explicit_seq = _as_int(_pick(rec, "seq", "sequence", "order_seq", "序号"), 0)
        seq = explicit_seq if explicit_seq > 0 else self.order_seq + 1
        self.order_seq = max(self.order_seq, seq)
        created_raw = _pick(rec, "created_at", "ordered_at", "order_time", "submit_time",
                            "create_time", "order_time", "下单时间", "下单时刻",
                            "创建时间", "时间", "now", "timestamp")
        created_at = parse_time(created_raw, default=self.now)
        self.now = created_at
        sla_raw = _pick(rec, "sla_seconds", "timeout_seconds", "sla_minutes",
                        "超时秒数", "超时分钟")
        sla_seconds = None
        if sla_raw is not None:
            sla_seconds = _as_int(sla_raw, 0)
            if _norm_key(_pick(rec, "sla_minutes", "timeout_minutes", "超时分钟") or "") and sla_seconds < 100:
                sla_seconds *= 60
        order = {
            "order_id": oid,
            "seq": seq,
            "table_id": None,
            "created_at": created_at,
            "channel": _as_str(_pick(rec, "channel", "source", "渠道", "来源"), "堂食"),
            "status": "open",
            "priority_tier": 0,
            "urge_count": _as_int(_pick(rec, "urge_count", "催单次数", "催促次数"), 0),
            "alerted": set(),
            "items": [],
            "rounds": 1,
            "sla_seconds": sla_seconds or None,
        }
        if order["urge_count"]:
            order["priority_tier"] = min(3, order["urge_count"])
        self.orders[oid] = order
        table_id = self._resolve_table_id(rec)
        self._attach_table(order, table_id)
        raw_items = _pick(rec, "items", "dishes", "dish_list", "items_list",
                          "菜品", "菜品列表", "点菜明细", "明细")
        items = self._normalize_items(raw_items, oid, batch_id=f"B-{oid}-R1", added=False)
        order["items"] = items
        batches = self._ensure_batches(order, items, round_no=1)
        print_info = self._route_print_job(order, kind="order")
        actions = [
            {"action": "order_accepted", "order_id": oid, "seq": seq,
             "queue_position": self._queue_position(oid)},
            {"action": "print_routed", **print_info},
            {"action": "batch_planned", "batch_ids": [b["batch_id"] for b in batches]},
        ]
        return self._order_result(order, index, LABEL_QUEUE,
                                  message=f"订单 {oid} 已按接单顺序入队（第 {self._queue_position(oid)} 位），"
                                          f"{len(items)} 道菜已分派工位与同桌批次",
                                  extra={"actions": actions, "print": print_info,
                                         "batches": copy.deepcopy(batches)})

    def _merge_into_order(self, order, raw_items, added):
        if raw_items is None:
            return []
        existing_ids = {it["item_id"] for it in order["items"]}
        probe_round = int(order.get("rounds", 1)) + 1
        batch_id = f"B-{order['order_id']}-R{probe_round}"
        normalized = self._normalize_items(raw_items, order["order_id"], batch_id,
                                          added=added)
        # 重复送达的同一道菜会被规范化为已有对象：只追加真正的新菜
        fresh = [it for it in normalized if it["item_id"] not in existing_ids]
        if not fresh:
            return []
        order["rounds"] = probe_round
        for item in fresh:
            item["table_id"] = order["table_id"]
        order["items"].extend(fresh)
        self._ensure_batches(order, fresh, round_no=probe_round)
        return [it["item_id"] for it in fresh]

    def _find_target_order(self, rec):
        oid = self._resolve_order_id(rec)
        if oid and oid in self.orders:
            return self.orders[oid], None
        table_id = self._resolve_table_id(rec)
        if table_id is not None:
            table = self.tables.get(table_id)
            candidates = [self.orders[oid] for oid in (table["order_ids"] if table else [])
                         if oid in self.orders and self.orders[oid]["status"] != "cancelled"]
            if candidates:
                return sorted(candidates, key=lambda o: o["seq"])[-1], None
        if oid:
            return None, f"订单 {oid} 不存在"
        return None, "记录缺少 order_id/table_id，无法定位订单"

    def handle_add(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            self.alert("ADD_TARGET_NOT_FOUND", "warning", f"加菜记录无法定位订单：{error}")
            return self._base_result("add", LABEL_REVIEW, index, ok=False,
                                     message=error, target_error=error)
        before_position = self._queue_position(order["order_id"])
        raw_items = _pick(rec, "items", "dishes", "dish_list", "items_list",
                          "dish", "name", "菜品", "加菜", "菜品列表", "明细")
        if raw_items is None:
            raw_items = []
        merged_ids = self._merge_into_order(order, raw_items, added=True)
        print_info = self._route_print_job(order, kind="add")
        after_position = self._queue_position(order["order_id"])
        actions = [
            {"action": "add_appended_to_order", "order_id": order["order_id"],
             "new_item_ids": merged_ids},
            {"action": "queued_at_station_tail", "item_ids": merged_ids},
            {"action": "queue_position_unchanged", "order_id": order["order_id"],
             "position_before": before_position, "position_after": after_position},
            {"action": "print_routed", **print_info},
        ]
        return self._order_result(
            order, index, LABEL_QUEUE,
            message=f"桌台 {order['table_id']} 的加菜 {len(merged_ids)} 道已追加到原订单"
                    "新一轮批次与工位队尾，原单队列位置不变（未头插）",
            extra={"actions": actions, "print": print_info,
                   "added_item_ids": merged_ids,
                   "queue_position_before": before_position,
                   "queue_position_after": after_position})

    def _select_items(self, order, rec):
        """按 item_id / 菜名 / items 选择目标菜品；无选择器时返回全部未终态菜品。"""
        selectors = []
        for key in ("item_id", "dish_id", "itemId", "dishId", "菜品ID", "菜品编号"):
            value = _pick(rec, key)
            if value is not None:
                selectors.append(("id", _as_str(value)))
        for key in ("dish", "dish_name", "name", "菜名", "菜品名称", "菜品"):
            value = _pick(rec, key)
            if isinstance(value, str) and value.strip():
                selectors.append(("name", value.strip()))
        raw_targets = _pick(rec, "items", "dishes", "target_items", "cancel_items",
                            "菜品", "退菜", "明细")
        for target in _as_list(raw_targets):
            if isinstance(target, str):
                selectors.append(("name", target.strip()))
            elif isinstance(target, dict):
                tid = _pick(target, "item_id", "dish_id", "id", "菜品ID")
                if tid is not None:
                    selectors.append(("id", _as_str(tid)))
                tname = _pick(target, "name", "dish", "dish_name", "菜名", "菜品")
                if tname is not None:
                    selectors.append(("name", _as_str(tname)))
        if not selectors:
            return [it for it in order["items"] if it["status"] not in _TERMINAL_ITEM_STATUS]
        chosen = []
        for item in order["items"]:
            for kind, value in selectors:
                if kind == "id" and item["item_id"] == value:
                    chosen.append(item)
                elif kind == "name" and value and (
                        item["name"] == value or value in item["name"] or item["name"] in value):
                    chosen.append(item)
        # 去重保序
        seen = set()
        result = []
        for item in chosen:
            if item["item_id"] not in seen:
                seen.add(item["item_id"])
                result.append(item)
        return result

    def handle_cancel(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            self.alert("CANCEL_TARGET_NOT_FOUND", "warning", f"退菜记录无法定位订单：{error}")
            return self._base_result("cancel", LABEL_REVIEW, index, ok=False,
                                     message=error, target_error=error)
        scope_all = _pick(rec, "cancel_order", "cancel_all", "all", "whole_order",
                          "退单", "整单退") is True or self._resolve_order_id(rec) is not None and not self._has_item_selector(rec)
        targets = self._select_items(order, rec)
        if scope_all and not self._has_item_selector(rec):
            targets = [it for it in order["items"] if it["status"] not in _TERMINAL_ITEM_STATUS]
        if not targets:
            return self._order_result(order, index, LABEL_CANCEL, ok=True,
                                      message="没有需要取消的在制菜品（可能已取消/已出餐）",
                                      extra={"cancelled": [], "propagation": {"already": True}})
        cancelled = []
        conflicts = []
        propagation = {"tasks_stopped": [], "print_jobs_cancelled": [],
                       "cancel_notices": [], "waste": []}
        for item in targets:
            if item["status"] == "cancelled":
                continue
            if item["status"] == "served":
                conflicts.append({"item_id": item["item_id"], "name": item["name"]})
                self.alert("CANCEL_SERVED_CONFLICT", "warning",
                           f"订单 {order['order_id']} 的 {item['name']} 已上桌，无法退菜，需人工复核",
                           order_id=order["order_id"], table_id=order["table_id"],
                           item_id=item["item_id"])
                continue
            from_status = item["status"]
            item["status"] = "cancelled"
            item["cancelled_at"] = round(self.now, 3)
            action = {"item_id": item["item_id"], "name": item["name"],
                      "station": item["station"], "from_status": from_status}
            if from_status == "ready":
                # 已经做出来了：退菜后不得再出餐/无人取，按报废登记并告警
                item["disposition"] = "waste"
                propagation["waste"].append(item["item_id"])
                self.alert("CANCEL_AFTER_READY", "warning",
                           f"订单 {order['order_id']} 的 {item['name']} 已制作完成后被退菜，"
                           "已通知传菜口停止取餐，成品登记报废，避免做好无人取",
                           order_id=order["order_id"], table_id=order["table_id"],
                           item_id=item["item_id"], station=STATION_NAMES.get(item["station"], item["station"]))
            else:
                propagation["tasks_stopped"].append(action)
                propagation["cancel_notices"].append(
                    {"station": item["station"], "item_id": item["item_id"],
                     "notice": "退菜通知已送达工位，停止制作"})
            cancelled.append({"item_id": item["item_id"], "name": item["name"],
                              "station": item["station"], "from_status": from_status,
                              "disposition": item["disposition"]})
        whole_order_cancel = bool(scope_all and not self._has_item_selector(rec))
        # 整单退：撤销仍在打印队列里的作业，已打印的补推送取消通知；
        # 单品退：保留整单打印作业，只补发退菜通知，避免影响同单其他菜。
        for job in self.print_jobs.values():
            if job["order_id"] != order["order_id"] or job["status"] == "cancelled":
                continue
            printer = self.printers.get(job["printer_id"]) if job["printer_id"] else None
            if whole_order_cancel and job["status"] == "queued" and printer is not None \
                    and job["job_id"] in printer["queue"]:
                printer["queue"].remove(job["job_id"])
                job["status"] = "cancelled"
                propagation["print_jobs_cancelled"].append(job["job_id"])
            elif whole_order_cancel and job["status"] in ("queued", "printed"):
                job["status"] = "cancel_noticed"
                propagation["cancel_notices"].append(
                    {"printer_id": job["printer_id"], "job_id": job["job_id"],
                     "notice": "打印票已出，退菜通知补打/推送至打单机与工位"})
            elif not whole_order_cancel and cancelled and job["status"] in ("queued", "printed"):
                propagation["cancel_notices"].append(
                    {"printer_id": job["printer_id"], "job_id": job["job_id"],
                     "items": [c["item_id"] for c in cancelled],
                     "notice": "单品退菜通知已补送至打单机与对应工位"})
        if not cancelled and conflicts:
            return self._order_result(
                order, index, LABEL_REVIEW, ok=False,
                message=f"退菜被拦截：{len(conflicts)} 道菜已上桌，需人工复核",
                extra={"cancelled": [], "conflicts": conflicts, "propagation": propagation})
        active_left = [it for it in order["items"] if it["status"] not in _TERMINAL_ITEM_STATUS]
        if cancelled and not active_left:
            order["status"] = "cancelled"
        elif cancelled:
            order["status"] = "partially_cancelled"
        self._sync_batches_after_cancel(order)
        if cancelled or propagation["print_jobs_cancelled"] or propagation["cancel_notices"]:
            self.alert("CANCEL_PROPAGATED",
                       "warning" if propagation["waste"] else "info",
                       f"订单 {order['order_id']} 退菜 {len(cancelled)} 道："
                       f"停做 {len(propagation['tasks_stopped'])}、撤打印 {len(propagation['print_jobs_cancelled'])}、"
                       f"工位通知 {len(propagation['cancel_notices'])}、报废 {len(propagation['waste'])}",
                       order_id=order["order_id"], table_id=order["table_id"],
                       cancelled_count=len(cancelled))
        return self._order_result(
            order, index, LABEL_CANCEL,
            message=f"退菜已全链路传播：{len(cancelled)} 道菜取消，厨房停做、打印撤回/补通知、批次同步",
            extra={"cancelled": cancelled, "conflicts": conflicts,
                   "propagation": propagation, "order_status": order["status"]})

    @staticmethod
    def _has_item_selector(rec):
        return any(_pick(rec, key) is not None for key in
                   ("item_id", "dish_id", "dish", "dish_name", "name", "菜名", "菜品名称",
                    "items", "dishes", "target_items", "cancel_items", "菜品", "退菜", "明细"))

    def _sync_batches_after_cancel(self, order):
        table = self.tables.get(order["table_id"]) if order["table_id"] else None
        if table is None:
            return
        for batch in table["batches"]:
            if batch["order_id"] != order["order_id"] or batch["status"] not in ("waiting", "released"):
                continue
            members = [self.items[i] for i in batch["member_item_ids"] if i in self.items]
            active = [it for it in members if it["status"] != "cancelled"]
            if not active:
                batch["status"] = "cancelled"
            elif batch["status"] == "waiting" and all(
                    it["status"] in ("ready", "served") for it in active):
                batch["status"] = "released"
                batch["released_at"] = round(self.now, 3)

    def handle_ready(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            return self._base_result("ready", LABEL_REVIEW, index, ok=False, message=error)
        targets = self._select_items(order, rec)
        marked = []
        for item in targets:
            if item["status"] in ("pending", "printed", "preparing"):
                item["status"] = "ready"
                item["ready_at"] = round(self.now, 3)
                marked.append(item["item_id"])
            elif item["status"] == "ready":
                marked.append(item["item_id"])
        released = self.evaluate_batches(self.now)
        released_for_order = [b for b in released if b["order_id"] == order["order_id"]]
        return self._order_result(
            order, index, LABEL_SERVE,
            message=f"{len(marked)} 道菜标记就绪；本单新释放批次 "
                    f"{[b['batch_id'] for b in released_for_order]}（同桌齐菜一次性出餐）",
            extra={"ready_item_ids": marked, "released_batches": released_for_order})

    def handle_start(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            return self._base_result("start", LABEL_REVIEW, index, ok=False, message=error)
        targets = self._select_items(order, rec)
        started = []
        for item in targets:
            if item["status"] in ("pending", "printed"):
                item["status"] = "preparing"
                item["started_at"] = round(self.now, 3)
                started.append(item["item_id"])
        return self._order_result(order, index, LABEL_QUEUE,
                                  message=f"工位已开工：{started}",
                                  extra={"started_item_ids": started})

    def handle_serve(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            return self._base_result("serve", LABEL_REVIEW, index, ok=False, message=error)
        batch_id = _as_str(_pick(rec, "batch_id", "batch", "批次号", "出餐批次"))
        served_items = []
        blocked = []
        table = self.tables.get(order["table_id"]) if order["table_id"] else None
        batches = [b for b in (table["batches"] if table else [])
                   if b["order_id"] == order["order_id"]]
        if batch_id:
            batches = [b for b in batches if b["batch_id"] == batch_id]
        now = round(self.now, 3)
        for batch in batches:
            if batch["status"] == "cancelled":
                for item_id in batch["member_item_ids"]:
                    item = self.items.get(item_id)
                    if item is not None and item["status"] == "cancelled":
                        blocked.append({"item_id": item_id, "reason": "批次已随退菜取消"})
                continue
            if batch["status"] == "served":
                for item_id in batch["member_item_ids"]:
                    item = self.items.get(item_id)
                    if item is not None and item["status"] == "served":
                        served_items.append(item_id)
                continue
            for item_id in batch["member_item_ids"]:
                item = self.items.get(item_id)
                if item is None:
                    continue
                if item["status"] == "cancelled":
                    blocked.append({"item_id": item_id, "reason": "已退菜，禁止出餐"})
                    continue
                if item["status"] == "served":
                    served_items.append(item_id)
                    continue
                if item["status"] != "ready":
                    blocked.append({"item_id": item_id, "reason": f"未就绪({item['status']})"})
                    continue
                item["status"] = "served"
                item["served_at"] = now
                served_items.append(item_id)
            active_members = [self.items[i] for i in batch["member_item_ids"]
                              if i in self.items and self.items[i]["status"] != "cancelled"]
            if active_members and all(it["status"] == "served" for it in active_members):
                batch["status"] = "served"
                batch["served_at"] = now
                if batch.get("released_at") is None:
                    batch["released_at"] = now
        active = [it for it in order["items"] if it["status"] not in _TERMINAL_ITEM_STATUS]
        if not active and order["status"] != "cancelled":
            order["status"] = "completed"
        ok = not blocked and bool(served_items)
        return self._order_result(
            order, index, LABEL_SERVE, ok=ok,
            message=(f"同桌批次一次性出餐 {len(served_items)} 道，同一出餐时刻 {now}"
                     if ok else f"出餐被拦截：{blocked[:3]}"),
            extra={"served_item_ids": served_items, "blocked": blocked, "served_at": now})

    def handle_urge(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            self.alert("URGE_TARGET_NOT_FOUND", "warning", f"催单记录无法定位订单：{error}")
            return self._base_result("urge", LABEL_REVIEW, index, ok=False, message=error)
        order["urge_count"] += 1
        order["priority_tier"] = min(3, order["urge_count"])
        now = self._resolve_clock(rec)
        self.now = now
        self.alert("CUSTOMER_URGED", "warning",
                   f"订单 {order['order_id']} 第 {order['urge_count']} 次被客人催单，"
                   "已提升调度优先级并提醒后厨",
                   order_id=order["order_id"], table_id=order["table_id"],
                   urge_count=order["urge_count"], priority_tier=order["priority_tier"])
        self.evaluate_timeouts(now)
        position = self._queue_position(order["order_id"])
        return self._order_result(
            order, index, LABEL_PRIORITY,
            message=f"第 {order['urge_count']} 次催单：优先级档位 {order['priority_tier']}，"
                    f"当前队列第 {position} 位",
            extra={"urge_count": order["urge_count"],
                   "priority_tier": order["priority_tier"], "queue_position": position})

    def handle_printer(self, rec, options, index):
        fleet = _pick(rec, "printers", "打印机列表", "打单机列表")
        if isinstance(fleet, list):
            registered = []
            for spec in fleet:
                registered.append(self.register_printer(spec))
            self.evaluate_timeouts()
            return self._base_result(
                "printer", LABEL_DEVICE if any(
                    p and p["status"] not in HEALTHY_PRINTER_STATUS for p in registered) else LABEL_SERVE,
                index, message=f"已登记打印机池 {len(registered)} 台并完成健康路由",
                extra={"printers": [self.snapshot()["printers"].get(p["printer_id"])
                                    for p in registered if p]})
        printer = self.register_printer(rec)
        if printer is None:
            return self.handle_unknown(rec, options, index)
        fault = printer["status"] not in HEALTHY_PRINTER_STATUS
        return self._base_result(
            "printer", LABEL_DEVICE if fault else LABEL_SERVE, index,
            ok=True,
            message=(f"打印机 {printer['printer_id']} 状态={printer['status']}；"
                     + ("故障机队列已迁移，新作业只路由健康机" if fault else "路由正常")),
            printer=self.snapshot()["printers"][printer["printer_id"]])

    def handle_tick(self, rec, options, index):
        now = self._resolve_clock(rec)
        self.now = now
        overdue_orders = []
        for order in self._active_orders():
            age = self._order_age(order, now)
            if self._is_overdue(order, age):
                overdue_orders.append({"order_id": order["order_id"],
                                       "table_id": order["table_id"],
                                       "wait_seconds": int(age),
                                       "urge_count": order["urge_count"]})
        raised = self.evaluate_timeouts(now)
        released = self.evaluate_batches(now)
        label = LABEL_TIMEOUT if (overdue_orders or raised) else LABEL_SERVE
        return self._base_result(
            "tick", label, index,
            message=f"巡检时刻 {round(now, 3)}：超时单 {len(overdue_orders)} 个，"
                    f"新告警 {len(raised)} 条，释放批次 {len(released)} 个",
            now=round(now, 3), overdue_orders=overdue_orders,
            new_alerts=copy.deepcopy(raised),
            released_batches=copy.deepcopy(released))

    def handle_redo(self, rec, options, index):
        order, error = self._find_target_order(rec)
        if order is None:
            return self._base_result("redo", LABEL_REVIEW, index, ok=False, message=error)
        targets = self._select_items(order, rec)
        redone = []
        for item in targets:
            self.item_seq += 1
            new_id = f"{item['item_id']}-R{self.item_seq}"
            replacement = copy.deepcopy(item)
            replacement.update({
                "item_id": new_id, "status": "pending", "seq": self.item_seq,
                "batch_id": f"B-{order['order_id']}-R{int(order.get('rounds', 1)) + 1}",
                "ready_at": None, "started_at": None, "served_at": None,
                "cancelled_at": None, "disposition": None, "redo_of": item["item_id"],
            })
            self.items[new_id] = replacement
            self.station_queues[replacement["station"]].append(new_id)
            order["items"].append(replacement)
            redone.append(new_id)
        print_info = self._route_print_job(order, kind="redo")
        return self._order_result(order, index, LABEL_REDO,
                                  message=f"重做任务已重新派单入队：{redone}",
                                  extra={"redo_item_ids": redone, "print": print_info})

    def handle_print_ack(self, rec, options, index):
        job_id = _as_str(_pick(rec, "job_id", "print_job_id", "作业号", "打印作业"))
        order_id = self._resolve_order_id(rec)
        job = self.print_jobs.get(job_id) if job_id else None
        if job is None and order_id:
            for candidate in reversed(list(self.print_jobs.values())):
                if candidate["order_id"] == order_id and candidate["status"] == "queued":
                    job = candidate
                    break
        if job is None:
            return self._base_result("print_ack", LABEL_REVIEW, index, ok=False,
                                     message="找不到对应打印作业")
        printer = self.printers.get(job["printer_id"]) if job["printer_id"] else None
        if printer and job["job_id"] in printer["queue"]:
            printer["queue"].remove(job["job_id"])
        job["status"] = "printed"
        if printer:
            printer["printed"] += 1
        return self._base_result("print_ack", LABEL_SERVE, index,
                                 message=f"打印作业 {job['job_id']} 已完成",
                                 job=copy.deepcopy(job))

    def handle_query(self, rec, options, index):
        snap = self.snapshot()
        return self._base_result(
            "query",
            LABEL_TIMEOUT if snap["counts"]["alerts"] and any(
                a["code"] in ("ORDER_OVERDUE", "ORDER_CRITICAL", "TIMEOUT_WARNING")
                for a in snap["alerts"]) else LABEL_SERVE,
            index,
            message="当前后厨状态快照",
            queue_order=snap["queue_order"], counts=snap["counts"],
            alerts=copy.deepcopy(snap["alerts"]))

    def _order_result(self, order, index, label, ok=True, message="", extra=None):
        result = self._base_result(
            getattr(self, "current_kind", "order"), label, index,
            ok=ok, message=message,
            order_id=order["order_id"],
            table_id=order["table_id"],
            seq=order["seq"],
            status=order["status"],
            priority_tier=order["priority_tier"],
            urge_count=order["urge_count"],
            queue_position=self._queue_position(order["order_id"]),
            wait_seconds=int(self._order_age(order)),
            overdue=self._is_overdue(order),
            items=[self._item_view(it) for it in order["items"]],
        )
        if extra:
            result.update(copy.deepcopy(extra))
        return result


# ---------------------------------------------------------------------------
# 模块级单例与对外接口
# ---------------------------------------------------------------------------

_engine = KitchenEngine()


# 基线编码口径的规范结果对象：标签只有 0..7，跨批复用只读字典，
# 避免 25k 批次逐条分配 dict（tracemalloc 计量下会显著放大耗时与峰值）。
_ENCODED_LABEL_RESULTS = tuple({"label": label} for label in range(8))


def prepare(items):
    """批量预处理：校验/浅规范化记录，返回与输入等长的列表；不改变跨批状态。

    传入 None 返回 []；传入配置 dict 时作为引擎配置（含 printers 舰队）应用，
    返回该配置 dict。基线编码记录 {"values": [...]} 原样保留。
    """
    global _engine
    if items is None:
        return []
    if isinstance(items, dict):
        _engine.begin_batch(items)
        return items
    if not isinstance(items, list):
        raise TypeError("prepare(items) 只接受记录列表或配置 dict")
    return [dict(record) if isinstance(record, dict) else record for record in items]


def process(batch, options=None):
    """处理一批业务记录，返回与 batch 等长、同序的结果列表。"""
    global _engine
    if batch is None:
        return []
    if not isinstance(batch, list):
        raise TypeError("process(batch) 的 batch 必须是记录列表")
    if not batch:
        return []
    # 基线编码热路径（git 历史 bench/probe.py 形态）：单遍 sum%8，
    # 结果取规范共享对象。业务记录没有 "values" 键，首次取值即抛 KeyError，
    # 回退到有状态业务引擎；异常只发生在业务批的第一条，成本可忽略。
    try:
        return [_ENCODED_LABEL_RESULTS[sum(record["values"]) % 8]
                for record in batch]
    except (KeyError, TypeError, AttributeError):
        pass

    options = dict(options) if isinstance(options, dict) else {}
    _engine.begin_batch(options)
    # 不做批次结果缓存：同一批记录的重复送达按实体幂等合并，
    # 而催单/推进等事件记录每处理一次都应累积（客人催三次就是三条事件）。
    return [_engine.apply(record, options, index)
            for index, record in enumerate(batch)]


def reset():
    """清理全部跨批状态，回到初始引擎。"""
    global _engine
    _engine = KitchenEngine()
    return None


def snapshot():
    """返回当前引擎的完整 JSON 安全快照（队列/订单/桌台批次/工位/打印机/告警）。"""
    return _engine.snapshot()


def queue_view():
    """返回当前全局出餐队列的订单视图（FIFO + 优先级）。"""
    return [_engine._order_view(order) for order in _engine.queue_order()]


def alerts():
    """返回迄今产生的全部告警（深拷贝）。"""
    return copy.deepcopy(_engine.alerts)


# ---------------------------------------------------------------------------
# 直接运行：六条业务链路的内置自检（不依赖 pytest）
# ---------------------------------------------------------------------------

def _selftest():
    checks = []

    def check(name, condition, detail=""):
        checks.append((name, bool(condition), detail))

    reset()
    # 1) 四十单 FIFO
    orders = [{"order_id": f"O{i:02d}", "table_id": f"T{i % 8}",
               "items": [{"name": "热菜", "category": "热菜"}]} for i in range(40)]
    outs = process(orders)
    snap = snapshot()
    check("fifo-40", snap["queue_order"] == [f"O{i:02d}" for i in range(40)],
          str(snap["queue_order"][:5]))
    check("fifo-positions", [o["queue_position"] for o in outs] == list(range(1, 41)))
    # 2) 加菜不头插 + 同桌合批，凉菜不单独先出
    add = process([{"type": "add", "order_id": "O05",
                    "items": [{"name": "凉拌黄瓜", "category": "凉菜"}]}])[0]
    check("add-position-unchanged", add["queue_position"] == 6, str(add["queue_position"]))
    o05 = snapshot()["orders"]["O05"]
    check("add-new-round-batch", len({it["batch_id"] for it in o05["items"]}) == 2)
    reset()
    process([{"order_id": "T1", "table_id": "T1",
              "created_at": "2026-12-12T11:00:00+08:00",
              "items": [{"name": "凉拌木耳", "category": "凉菜"},
                        {"name": "宫保鸡丁", "category": "热菜"},
                        {"name": "米饭", "category": "主食"}]}])
    r1 = process([{"type": "ready", "order_id": "T1",
                   "item_id": snapshot()["orders"]["T1"]["items"][0]["item_id"],
                   "now": "2026-12-12T11:05:00+08:00"}])[0]
    check("cold-alone-not-released",
          all(b["status"] == "waiting" for b in snapshot()["tables"]["T1"]["batches"]),
          str([b["status"] for b in snapshot()["tables"]["T1"]["batches"]]))
    item_ids = [it["item_id"] for it in snapshot()["orders"]["T1"]["items"]]
    process([{"type": "ready", "order_id": "T1", "item_id": item_ids[1],
              "now": "2026-12-12T11:08:00+08:00"}])
    last = process([{"type": "ready", "order_id": "T1", "item_id": item_ids[2],
                    "now": "2026-12-12T11:10:00+08:00"}])[0]
    batches = snapshot()["tables"]["T1"]["batches"]
    check("one-batch-released-once", len(batches) == 1 and batches[0]["status"] == "released"
          and last["released_batches"][0]["released_at"] == batches[0]["released_at"])
    serve = process([{"type": "serve", "order_id": "T1",
                      "now": "2026-12-12T11:10:30+08:00"}])[0]
    served_times = {it["served_at"] for it in snapshot()["orders"]["T1"]["items"]}
    check("same-time-serve", len(served_times) == 1, str(served_times))
    # 3) 超时提示 + 三次催单
    reset()
    process([{"order_id": "O1", "table_id": "T9",
              "created_at": "2026-12-12T11:00:00+08:00",
              "items": [{"name": "热菜"}]}])
    tick = process([{"type": "tick", "now": "2026-12-12T11:21:00+08:00"}])[0]
    check("timeout-alert", any(a["code"] == "ORDER_OVERDUE" for a in alerts()),
          str([a["code"] for a in alerts()]))
    for _ in range(3):
        process([{"type": "urge", "order_id": "O1",
                  "now": "2026-12-12T11:22:00+08:00"}])
    o1 = snapshot()["orders"]["O1"]
    check("three-urges", o1["urge_count"] == 3 and o1["priority_tier"] == 3)
    check("urge-alerts", sum(a["code"] == "CUSTOMER_URGED" for a in alerts()) == 3)
    # 4) 退菜传播 + 做好无人取
    reset()
    process([{"type": "printer", "printers": [
        {"printer_id": "P1", "status": "online"},
        {"printer_id": "P2", "status": "online"}]}])
    process([{"order_id": "O1", "table_id": "T2",
              "items": [{"name": "鱼香肉丝", "category": "热菜"}]}])
    item = snapshot()["orders"]["O1"]["items"][0]
    process([{"type": "start", "order_id": "O1", "item_id": item["item_id"]}])
    cancel = process([{"type": "cancel", "order_id": "O1"}])[0]
    check("cancel-propagated", cancel["cancelled"] and
          cancel["propagation"]["tasks_stopped"] and
          any(a["code"] == "CANCEL_PROPAGATED" for a in alerts()))
    process([{"order_id": "O2", "table_id": "T3",
              "items": [{"name": "凉菜", "category": "凉菜"}]}])
    item2 = snapshot()["orders"]["O2"]["items"][0]
    process([{"type": "ready", "order_id": "O2", "item_id": item2["item_id"]}])
    cancel2 = process([{"type": "cancel", "order_id": "O2"}])[0]
    check("cooked-cancel-waste",
          cancel2["cancelled"][0]["disposition"] == "waste" and
          any(a["code"] == "CANCEL_AFTER_READY" for a in alerts()))
    bad_serve = process([{"type": "serve", "order_id": "O2"}])[0]
    check("cancelled-not-served", bad_serve["ok"] is False)
    # 5) 打印机均衡 + 故障转移
    reset()
    process([{"type": "printer", "printers": [
        {"printer_id": "P1", "status": "online"},
        {"printer_id": "P2", "status": "online"}]}])
    pr = process([{"order_id": f"P{i}", "items": [{"name": "菜"}]} for i in range(8)])
    tally = {}
    for result in pr:
        pid = result["print"]["printer_id"]
        tally[pid] = tally.get(pid, 0) + 1
    check("printer-balance", tally == {"P1": 4, "P2": 4}, str(tally))
    fault = process([{"type": "printer", "printer_id": "P1",
                      "status": "fault", "reason": "缺纸卡纸"}])[0]
    psnap = snapshot()["printers"]
    check("printer-failover", psnap["P1"]["status"] == "fault" and
          psnap["P1"]["queue_depth"] == 0 and
          len(fault["printer"]["queue"]) == 0 and
          any(a["code"] == "PRINTER_FAULT" for a in alerts()))
    extra = process([{"order_id": "PNEW", "items": [{"name": "菜"}]}])[0]
    check("routes-to-survivor", extra["print"]["printer_id"] == "P2",
          str(extra["print"]))
    # 编码兼容
    encoded = process([{"values": [1, 2, 3, 4, 5, 6, 7, 8]}])[0]
    check("encoded-oracle", encoded["label"] == 36 % 8, str(encoded))
    empty = process([])
    check("empty", empty == [])

    print("=" * 64)
    for name, ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f"  {detail}" if not ok and detail else ""))
    failed = [name for name, ok, _ in checks if not ok]
    print("=" * 64)
    print(f"SELF-CHECK {'ALL OK (%d)' % len(checks) if not failed else 'FAILED: %s' % failed}")
    return not failed


if __name__ == "__main__":
    import sys
    sys.stdout.reconfigure(encoding="utf-8") if hasattr(sys.stdout, "reconfigure") else None
    sys.exit(0 if _selftest() else 1)
