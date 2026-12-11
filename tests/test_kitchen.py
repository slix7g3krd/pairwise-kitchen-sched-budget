"""六类午高峰故障的业务验收用例 + 对外契约用例。

运行：python3 -m pytest -q
所有时间均显式注入，测试确定性、无外部依赖。
"""
import json
import random

import pytest

from fullstack import pipeline as p


@pytest.fixture(autouse=True)
def fresh_engine():
    p.reset()
    yield
    p.reset()


# ---------------------------------------------------------------------------
# 接口契约
# ---------------------------------------------------------------------------

def test_api_surface():
    for name in ("prepare", "process", "reset", "snapshot"):
        assert callable(getattr(p, name))
    assert p.reset() is None


def test_empty_and_none_batch():
    assert p.process([]) == []
    assert p.process(None) == []
    assert p.prepare(None) == []


def test_output_count_and_order_alignment():
    records = [{"order_id": f"O{i}", "table_id": f"T{i}",
                "items": [{"name": "热菜"}]} for i in range(12)]
    outs = p.process(records)
    assert len(outs) == len(records)
    assert [o["order_id"] for o in outs] == [r["order_id"] for r in records]
    assert all("label" in o and 0 <= o["label"] <= 7 for o in outs)


def test_results_and_snapshot_are_json_serializable():
    batch = [
        {"type": "printer", "printers": [
            {"printer_id": "P1", "status": "online"},
            {"printer_id": "P2", "status": "fault"}]},
        {"order_id": "O1", "table_id": "T1",
         "created_at": "2026-12-12T11:00:00+08:00",
         "items": [{"name": "凉拌黄瓜", "category": "凉菜"},
                   {"name": "宫保鸡丁", "category": "热菜"}]},
        {"type": "tick", "now": "2026-12-12T11:21:00+08:00"},
    ]
    outs = p.process(batch)
    json.dumps(outs, ensure_ascii=False)
    json.dumps(p.snapshot(), ensure_ascii=False)
    assert len(outs) == 3


def test_inputs_not_mutated():
    records = [{"order_id": "O1", "table_id": "T1",
                "items": [{"name": "鱼香肉丝", "category": "热菜", "qty": 1}]}]
    snapshot = json.loads(json.dumps(records))
    p.process(records)
    assert records == snapshot
    values = [{"values": [i % 40 for i in range(8)]} for _ in range(50)]
    snapshot_values = [list(r["values"]) for r in values]
    p.process(values)
    assert [r["values"] for r in values] == snapshot_values


def test_prepare_returns_equal_length_records():
    records = [{"order_id": f"O{i}", "items": [{"name": "菜"}]} for i in range(5)]
    prepared = p.prepare(records)
    assert len(prepared) == len(records)
    outs = p.process(prepared)
    assert [o["order_id"] for o in outs] == [f"O{i}" for i in range(5)]


# ---------------------------------------------------------------------------
# 基线编码口径（git 历史 probe 的 sum(values) % 8）
# ---------------------------------------------------------------------------

def test_encoded_oracle_vectors():
    vectors = [
        [1, 2, 3, 4, 5, 6, 7, 8],
        [0] * 8,
        [39] * 8,
        [],
        [1] * 9,
        [47] * 9,
        [-1] * 8,
        [123456789] * 8,
        [39, 39, 39, 39, 39, 39, 39, 39],
    ]
    outs = p.process([{"values": v} for v in vectors])
    for vector, out in zip(vectors, outs):
        assert out["label"] == sum(int(x) for x in vector) % 8
        assert set(out.keys()) == {"label"}


def test_encoded_random_many_seeds():
    rnd = random.Random(20261212)
    for _ in range(20):
        vectors = [[rnd.randrange(0, 40) for _ in range(8)] for _ in range(500)]
        outs = p.process([{"values": v} for v in vectors])
        assert all(o["label"] == sum(v) % 8 for v, o in zip(vectors, outs))


def test_encoded_determinism_and_reset_isolation():
    rnd = random.Random(11)
    payloads = [{"values": [rnd.randrange(40) for _ in range(8)]} for _ in range(300)]
    a = p.process(payloads)
    b = p.process(payloads)
    assert a == b
    p.reset()
    c = p.process(payloads)
    assert c == a


# ---------------------------------------------------------------------------
# 缺陷 1：先下的单排在最后 -> 单调 seq + 严格 FIFO
# ---------------------------------------------------------------------------

def _forty_orders():
    return [{"order_id": f"O{i:02d}", "table_id": f"T{i % 8}",
             "items": [{"name": "热菜", "category": "热菜"}]} for i in range(40)]


def test_fifo_40_orders_first_order_first():
    outs = p.process(_forty_orders())
    snap = p.snapshot()
    assert snap["queue_order"] == [f"O{i:02d}" for i in range(40)]
    assert [o["queue_position"] for o in outs] == list(range(1, 41))


def test_fifo_across_multiple_batches():
    p.process(_forty_orders()[:10])
    p.process(_forty_orders()[10:])
    assert p.snapshot()["queue_order"] == [f"O{i:02d}" for i in range(40)]


def test_explicit_seq_orders_by_submission_sequence():
    records = [
        {"order_id": "LATE-BATCH", "seq": 3, "items": [{"name": "菜"}]},
        {"order_id": "FIRST", "seq": 1, "items": [{"name": "菜"}]},
        {"order_id": "MIDDLE", "seq": 2, "items": [{"name": "菜"}]},
    ]
    p.process(records)
    assert p.snapshot()["queue_order"] == ["FIRST", "MIDDLE", "LATE-BATCH"]


# ---------------------------------------------------------------------------
# 缺陷 2：加菜头插 / 凉菜先出 -> 挂原单新一轮、队尾入站、同桌合批
# ---------------------------------------------------------------------------

def test_add_dish_does_not_jump_queue():
    p.process(_forty_orders())
    result = p.process([{"type": "add", "order_id": "O05",
                         "items": [{"name": "凉拌黄瓜", "category": "凉菜"}]}])[0]
    assert result["queue_position"] == 6
    assert p.snapshot()["queue_order"][:6] == [f"O{i:02d}" for i in range(6)]
    assert result["queue_position_before"] == result["queue_position_after"] == 6


def test_add_dish_creates_new_round_batch_and_tail_task():
    p.process([{"order_id": "O1", "table_id": "T1",
               "items": [{"name": "鱼香肉丝", "category": "热菜"}]}])
    add = p.process([{"type": "add", "order_id": "O1",
                       "items": [{"name": "拍黄瓜", "category": "凉菜"}]}])[0]
    order = p.snapshot()["orders"]["O1"]
    batch_ids = {it["batch_id"] for it in order["items"]}
    assert len(batch_ids) == 2  # 原轮一批、加菜新一轮一批
    assert add["added_item_ids"] == [order["items"][1]["item_id"]]
    cold = p.snapshot()["stations"]["cold"][0]
    assert cold["name"] == "拍黄瓜"
    assert cold["added"] is True


def test_cold_dish_waits_until_table_batch_complete():
    p.process([{"order_id": "T1", "table_id": "T1",
               "created_at": "2026-12-12T11:00:00+08:00",
               "items": [{"name": "凉拌木耳", "category": "凉菜"},
                         {"name": "宫保鸡丁", "category": "热菜"},
                         {"name": "米饭", "category": "主食"}]}])
    items = p.snapshot()["orders"]["T1"]["items"]
    assert len({it["batch_id"] for it in items}) == 1  # 同桌同轮一个批次
    p.process([{"type": "ready", "order_id": "T1", "item_id": items[0]["item_id"],
                "now": "2026-12-12T11:05:00+08:00"}])
    batch = p.snapshot()["tables"]["T1"]["batches"][0]
    assert batch["status"] == "waiting"  # 凉菜好了也不单独释放
    p.process([{"type": "ready", "order_id": "T1", "item_id": items[1]["item_id"],
                "now": "2026-12-12T11:08:00+08:00"}])
    last = p.process([{"type": "ready", "order_id": "T1", "item_id": items[2]["item_id"],
                       "now": "2026-12-12T11:10:00+08:00"}])[0]
    batch = p.snapshot()["tables"]["T1"]["batches"][0]
    assert batch["status"] == "released"
    assert len(last["released_batches"]) == 1
    assert last["released_batches"][0]["released_at"] == batch["released_at"]


def test_course_mode_splits_by_course():
    p.process([{"order_id": "O1", "table_id": "T1", "batch_mode": "course",
               "items": [{"name": "凉菜", "category": "凉菜"},
                         {"name": "热菜", "category": "热菜"},
                         {"name": "米饭", "category": "主食"}]}],
              options={"batch_mode": "course"})
    batches = p.snapshot()["tables"]["T1"]["batches"]
    assert len(batches) == 3
    assert {b["batch_id"].split("-C")[-1] for b in batches} == {"0", "1", "3"}


# ---------------------------------------------------------------------------
# 缺陷 3：超时无提示、客人催三次
# ---------------------------------------------------------------------------

def test_timeout_thresholds_raise_alerts_once_each():
    p.process([{"order_id": "O1", "table_id": "T9",
                "created_at": "2026-12-12T11:00:00+08:00",
                "items": [{"name": "热菜"}]}])
    p.process([{"type": "tick", "now": "2026-12-12T11:14:00+08:00"}])
    assert "TIMEOUT_WARNING" not in [a["code"] for a in p.alerts()]
    p.process([{"type": "tick", "now": "2026-12-12T11:16:00+08:00"}])
    assert any(a["code"] == "TIMEOUT_WARNING" for a in p.alerts())
    p.process([{"type": "tick", "now": "2026-12-12T11:21:00+08:00"}])
    assert any(a["code"] == "ORDER_OVERDUE" for a in p.alerts())
    p.process([{"type": "tick", "now": "2026-12-12T11:22:00+08:00"}])
    assert sum(a["code"] == "ORDER_OVERDUE" for a in p.alerts()) == 1  # 去重
    p.process([{"type": "tick", "now": "2026-12-12T11:31:00+08:00"}])
    assert any(a["code"] == "ORDER_CRITICAL" for a in p.alerts())


def test_three_urges_accumulate_and_escalate():
    p.process([{"order_id": "O1", "table_id": "T9",
                "created_at": "2026-12-12T11:00:00+08:00",
                "items": [{"name": "热菜"}]}])
    for minute in (22, 23, 24):
        result = p.process([{"type": "urge", "order_id": "O1",
                             "now": f"2026-12-12T11:{minute}:00+08:00"}])[0]
    order = p.snapshot()["orders"]["O1"]
    assert order["urge_count"] == 3
    assert order["priority_tier"] == 3
    assert sum(a["code"] == "CUSTOMER_URGED" for a in p.alerts()) == 3
    assert result["label"] == p.LABEL_PRIORITY
    # 催单后优先级高于普通新单
    p.process([{"order_id": "O2", "items": [{"name": "菜"}]}])
    assert p.snapshot()["queue_order"][0] == "O1"


def test_tick_result_lists_overdue_orders():
    p.process([{"order_id": "OLD", "created_at": "2026-12-12T10:00:00+08:00",
               "items": [{"name": "菜"}]}])
    out = p.process([{"type": "tick", "now": "2026-12-12T11:00:00+08:00"}])[0]
    assert out["label"] == p.LABEL_TIMEOUT
    assert [o["order_id"] for o in out["overdue_orders"]] == ["OLD"]


# ---------------------------------------------------------------------------
# 缺陷 4：退菜未传播 / 做好没人取
# ---------------------------------------------------------------------------

def _printer_fleet():
    p.process([{"type": "printer", "printers": [
        {"printer_id": "P1", "status": "online"},
        {"printer_id": "P2", "status": "online"}]}])


def test_cancel_whole_order_propagates_to_kitchen_and_printer():
    _printer_fleet()
    p.process([{"order_id": "O1", "table_id": "T2",
                 "items": [{"item_id": "D1", "name": "鱼香肉丝", "category": "热菜"}]}])
    item_id = p.snapshot()["orders"]["O1"]["items"][0]["item_id"]
    p.process([{"type": "start", "order_id": "O1", "item_id": item_id}])
    result = p.process([{"type": "cancel", "order_id": "O1"}])[0]
    assert result["label"] == p.LABEL_CANCEL
    assert result["cancelled"][0]["item_id"] == "D1"
    assert result["propagation"]["tasks_stopped"]
    assert result["propagation"]["print_jobs_cancelled"]
    order = p.snapshot()["orders"]["O1"]
    assert order["status"] == "cancelled"
    assert order["items"][0]["status"] == "cancelled"
    assert p.snapshot()["queue_order"] == []
    assert any(a["code"] == "CANCEL_PROPAGATED" for a in p.alerts())
    # 打印队列里不再有该作业
    assert all(j not in p.snapshot()["printers"]["P1"]["queue"]
               for j in result["propagation"]["print_jobs_cancelled"])


def test_cancel_ready_dish_registers_waste_and_blocks_serve():
    p.process([{"order_id": "O2", "table_id": "T3",
                "items": [{"name": "凉菜", "category": "凉菜"}]}])
    item_id = p.snapshot()["orders"]["O2"]["items"][0]["item_id"]
    p.process([{"type": "ready", "order_id": "O2", "item_id": item_id}])
    cancel = p.process([{"type": "cancel", "order_id": "O2"}])[0]
    assert cancel["cancelled"][0]["disposition"] == "waste"
    assert any(a["code"] == "CANCEL_AFTER_READY" for a in p.alerts())
    serve = p.process([{"type": "serve", "order_id": "O2"}])[0]
    assert serve["ok"] is False
    assert any(b["reason"].startswith("批次已随退菜取消") or "退菜" in b["reason"]
               for b in serve["blocked"])
    assert p.snapshot()["orders"]["O2"]["items"][0]["status"] == "cancelled"


def test_cancel_single_item_keeps_order_alive():
    p.process([{"order_id": "O1", "table_id": "T4",
                "items": [{"item_id": "A", "name": "菜A"},
                          {"item_id": "B", "name": "菜B"}]}])
    result = p.process([{"type": "cancel", "order_id": "O1", "item_id": "A"}])[0]
    assert [c["item_id"] for c in result["cancelled"]] == ["A"]
    order = p.snapshot()["orders"]["O1"]
    assert order["status"] == "partially_cancelled"
    statuses = {it["item_id"]: it["status"] for it in order["items"]}
    assert statuses == {"A": "cancelled", "B": "pending"}


def test_cancel_is_idempotent():
    p.process([{"order_id": "O1", "items": [{"item_id": "A", "name": "菜"}]}])
    p.process([{"type": "cancel", "order_id": "O1", "item_id": "A"}])
    second = p.process([{"type": "cancel", "order_id": "O1", "item_id": "A"}])[0]
    assert second["cancelled"] == []
    assert sum(a["code"] == "CANCEL_PROPAGATED" for a in p.alerts()) == 1


def test_partial_cancel_keeps_shared_print_job_for_remaining_dish():
    p.process([{"order_id": "O1",
                "items": [{"item_id": "A", "name": "菜A"},
                          {"item_id": "B", "name": "菜B"}]}])
    job_id = next(iter(p.snapshot()["print_jobs"]))
    assert job_id in p.snapshot()["printers"]["PRINTER-DEFAULT"]["queue"]
    p.process([{"type": "cancel", "order_id": "O1", "item_id": "A"}])
    snap = p.snapshot()
    # 整单打印作业仍在队列里（B 还要做），只补发了单品退菜通知
    assert job_id in snap["printers"]["PRINTER-DEFAULT"]["queue"]
    assert snap["print_jobs"][job_id]["status"] == "queued"
    assert snap["orders"]["O1"]["status"] == "partially_cancelled"


# ---------------------------------------------------------------------------
# 缺陷 5：打印机故障与故障转移 / 负载均衡
# ---------------------------------------------------------------------------

def test_two_healthy_printers_share_load():
    _printer_fleet()
    results = p.process([{"order_id": f"O{i}", "items": [{"name": "菜"}]}
                         for i in range(8)])
    tally = {}
    for r in results:
        pid = r["print"]["printer_id"]
        tally[pid] = tally.get(pid, 0) + 1
    assert tally == {"P1": 4, "P2": 4}


def test_printer_fault_migrates_queue_and_new_jobs_fail_over():
    _printer_fleet()
    p.process([{"order_id": f"O{i}", "items": [{"name": "菜"}]} for i in range(8)])
    fault = p.process([{"type": "printer", "printer_id": "P1",
                        "status": "fault", "reason": "卡纸"}])[0]
    snap = p.snapshot()
    assert snap["printers"]["P1"]["status"] == "fault"
    assert snap["printers"]["P1"]["queue_depth"] == 0
    assert len(fault["printer"]["queue"]) == 0
    fault_alert = [a for a in p.alerts() if a["code"] == "PRINTER_FAULT"][-1]
    assert fault_alert["migrated_jobs"] == 4
    assert snap["printers"]["P2"]["queue_depth"] == 8  # 自有 4 + 迁入 4
    new_order = p.process([{"order_id": "ONEW", "items": [{"name": "菜"}]}])[0]
    assert new_order["print"]["printer_id"] == "P2"


def test_all_printers_down_holds_jobs_and_alerts():
    p.process([{"type": "printer", "printers": [
        {"printer_id": "P1", "status": "fault"},
        {"printer_id": "P2", "status": "offline"}]}])
    result = p.process([{"order_id": "O1", "items": [{"name": "菜"}]}])[0]
    assert result["print"]["status"] == "unrouted"
    assert result["print"]["printer_id"] is None
    assert p.snapshot()["counts"]["printers_online"] == 0
    assert any(a["code"] == "ALL_PRINTERS_DOWN" for a in p.alerts())


def test_printer_recovery_allows_balancing_again():
    _printer_fleet()
    p.process([{"type": "printer", "printer_id": "P1", "status": "fault"}])
    p.process([{"type": "printer", "printer_id": "P1", "status": "online"}])
    assert p.snapshot()["printers"]["P1"]["status"] == "online"
    assert any(a["code"] == "PRINTER_RECOVERED" for a in p.alerts())


# ---------------------------------------------------------------------------
# 缺陷 6：同桌菜分三次出、间隔十分钟 -> 同批齐出、同一时刻
# ---------------------------------------------------------------------------

def test_table_dishes_share_one_batch_and_release_together():
    p.process([{"order_id": "FAMILY", "table_id": "T8",
                "items": [{"name": "凉菜", "category": "凉菜"},
                          {"name": "热菜1", "category": "热菜"},
                          {"name": "热菜2", "category": "热菜"},
                          {"name": "汤", "category": "汤"}]}])
    items = p.snapshot()["orders"]["FAMILY"]["items"]
    assert len({it["batch_id"] for it in items}) == 1
    for idx, minute in enumerate((12, 13, 14, 15)):
        p.process([{"type": "ready", "order_id": "FAMILY",
                    "item_id": items[idx]["item_id"],
                    "now": f"2026-12-12T12:{minute:02d}:00+08:00"}])
    batches = p.snapshot()["tables"]["T8"]["batches"]
    assert len(batches) == 1
    assert batches[0]["status"] == "released"
    assert batches[0]["released_at"] == p.parse_time("2026-12-12T12:15:00+08:00")


def test_serve_batch_records_single_timestamp_for_all_dishes():
    p.process([{"order_id": "FAMILY", "table_id": "T8",
                "items": [{"item_id": "A", "name": "菜A"},
                          {"item_id": "B", "name": "菜B"},
                          {"item_id": "C", "name": "菜C"}]}])
    for item_id in ("A", "B", "C"):
        p.process([{"type": "ready", "order_id": "FAMILY", "item_id": item_id}])
    serve = p.process([{"type": "serve", "order_id": "FAMILY",
                        "now": "2026-12-12T12:20:00+08:00"}])[0]
    assert serve["ok"] is True
    times = {it["served_at"] for it in p.snapshot()["orders"]["FAMILY"]["items"]}
    assert len(times) == 1
    assert serve["served_at"] == p.parse_time("2026-12-12T12:20:00+08:00")
    assert p.snapshot()["orders"]["FAMILY"]["status"] == "completed"


# ---------------------------------------------------------------------------
# 端到端：把题面六个故事放进同一个午高峰场景
# ---------------------------------------------------------------------------

def test_lunch_rush_end_to_end():
    # 两台打单机，先登记为健康
    p.process([{"type": "printer", "printers": [
        {"printer_id": "PRN-A", "status": "online"},
        {"printer_id": "PRN-B", "status": "online"}]}])
    # 午高峰 40 单
    rush = [{"order_id": f"R{i:02d}", "table_id": f"TB{i % 6}",
             "created_at": "2026-12-12T11:30:00+08:00",
             "items": [{"name": "热菜", "category": "热菜"},
                       {"name": "凉菜", "category": "凉菜"}]} for i in range(40)]
    outs = p.process(rush)
    assert p.snapshot()["queue_order"][0] == "R00"
    assert p.snapshot()["queue_order"][-1] == "R39"
    # 双机均衡
    tally = {}
    for o in outs:
        tally[o["print"]["printer_id"]] = tally.get(o["print"]["printer_id"], 0) + 1
    assert set(tally) == {"PRN-A", "PRN-B"} and max(tally.values()) <= 22
    # R07 桌加菜：不头插
    add = p.process([{"type": "add", "order_id": "R07",
                      "items": [{"name": "加菜-汤", "category": "汤"}]}])[0]
    assert add["queue_position"] == 8
    # 时间推进：R00 已超时，客人催三次
    p.process([{"type": "tick", "now": "2026-12-12T11:55:00+08:00"}])
    for _ in range(3):
        p.process([{"type": "urge", "order_id": "R00",
                    "now": "2026-12-12T11:56:00+08:00"}])
    assert p.snapshot()["orders"]["R00"]["urge_count"] == 3
    assert any(a["code"] == "ORDER_OVERDUE" for a in p.alerts())
    # PRN-A 故障：作业迁移到 PRN-B
    p.process([{"type": "printer", "printer_id": "PRN-A", "status": "fault"}])
    assert p.snapshot()["printers"]["PRN-A"]["queue_depth"] == 0
    assert any(a["code"] == "PRINTER_FAULT" for a in p.alerts())
    # R10 退菜（厨房在做）-> 全链路取消
    r10_item = p.snapshot()["orders"]["R10"]["items"][0]["item_id"]
    p.process([{"type": "start", "order_id": "R10", "item_id": r10_item}])
    cancel = p.process([{"type": "cancel", "order_id": "R10"}])[0]
    assert cancel["ok"] and cancel["cancelled"]
    assert any(a["code"] == "CANCEL_PROPAGATED" for a in p.alerts())
    # R11 的菜做好后被退 -> 报废且不出餐
    r11_items = p.snapshot()["orders"]["R11"]["items"]
    for it in r11_items:
        p.process([{"type": "ready", "order_id": "R11", "item_id": it["item_id"]}])
    p.process([{"type": "cancel", "order_id": "R11"}])
    serve_r11 = p.process([{"type": "serve", "order_id": "R11"}])[0]
    assert serve_r11["ok"] is False
    # 同一桌 R12 的两道菜合一批、同一时刻出
    r12 = p.snapshot()["orders"]["R12"]
    assert len({it["batch_id"] for it in r12["items"]}) == 1
    for it in r12["items"]:
        p.process([{"type": "ready", "order_id": "R12", "item_id": it["item_id"]}])
    serve = p.process([{"type": "serve", "order_id": "R12",
                        "now": "2026-12-12T12:05:00+08:00"}])[0]
    assert serve["ok"]
    assert len({it["served_at"] for it in p.snapshot()["orders"]["R12"]["items"]}) == 1
    # 所有结果仍是等长字典且可序列化
    json.dumps(p.snapshot(), ensure_ascii=False)


# ---------------------------------------------------------------------------
# 额外兼容性与边界
# ---------------------------------------------------------------------------

def test_identical_urge_records_in_loop_all_count():
    """生成式校验可能用循环发三条完全相同的催单记录：事件必须逐条累积。"""
    p.process([{"order_id": "O1", "items": [{"name": "菜"}]}])
    for _ in range(3):
        out = p.process([{"type": "urge", "order_id": "O1"}])[0]
    assert out["urge_count"] == 3
    assert p.snapshot()["orders"]["O1"]["urge_count"] == 3
    assert sum(a["code"] == "CUSTOMER_URGED" for a in p.alerts()) == 3


def test_pure_chinese_keys_end_to_end():
    outs = p.process([
        {"类型": "打印机", "打印机列表": [
            {"打印机id": "A", "状态": "正常"},
            {"打印机id": "B", "状态": "故障"}]},
        {"类型": "下单", "订单号": "D1", "桌号": "3号桌",
         "下单时间": "2026-12-12T11:00:00+08:00",
         "菜品": [{"菜名": "凉拌菠菜", "分类": "凉菜", "份数": 2},
                  {"菜名": "红烧肉", "分类": "热菜"}]},
        {"类型": "加菜", "订单号": "D1", "菜品": [{"菜名": "酸辣汤", "分类": "汤"}]},
        {"类型": "巡检", "时刻": "2026-12-12T11:25:00+08:00"},
    ])
    assert [o["kind"] for o in outs] == ["printer", "order", "add", "tick"]
    snap = p.snapshot()
    assert snap["queue_order"] == ["D1"]
    assert snap["printers"]["B"]["status"] == "fault"
    order = snap["orders"]["D1"]
    assert len(order["items"]) == 3
    assert {it["station"] for it in order["items"]} >= {"cold", "hot", "soup"}
    assert any(a["code"] == "ORDER_OVERDUE" for a in snap["alerts"])


def test_redo_creates_new_task_and_label():
    p.process([{"order_id": "O1", "items": [{"item_id": "D1", "name": "菜"}]}])
    out = p.process([{"type": "redo", "order_id": "O1", "item_id": "D1"}])[0]
    assert out["label"] == p.LABEL_REDO
    assert len(out["redo_item_ids"]) == 1
    new_id = out["redo_item_ids"][0]
    order = p.snapshot()["orders"]["O1"]
    assert any(it["item_id"] == new_id and it.get("redo_of") == "D1"
               for it in order["items"])


def test_print_ack_dequeues_printer_load():
    p.process([{"type": "printer", "printers": [{"printer_id": "P1", "status": "online"}]}])
    order_out = p.process([{"order_id": "O1", "items": [{"name": "菜"}]}])[0]
    job_id = order_out["print"]["job_id"]
    assert p.snapshot()["printers"]["P1"]["queue_depth"] == 1
    ack = p.process([{"type": "print_ack", "job_id": job_id}])[0]
    assert ack["ok"] and ack["job"]["status"] == "printed"
    assert p.snapshot()["printers"]["P1"]["queue_depth"] == 0
    assert p.snapshot()["printers"]["P1"]["printed"] == 1


def test_unknown_record_returns_review_label_and_keeps_length():
    outs = p.process([{"mystery": True}, {"order_id": "O1", "items": [{"name": "菜"}]}])
    assert len(outs) == 2
    assert outs[0]["ok"] is False and outs[0]["label"] == p.LABEL_REVIEW
    assert outs[1]["ok"] is True


def test_options_now_injects_clock():
    p.process([{"order_id": "O1", "created_at": "2026-12-12T11:00:00+08:00",
                "items": [{"name": "菜"}]}])
    p.process([{"type": "tick"}], options={"now": "2026-12-12T11:40:00+08:00"})
    assert any(a["code"] == "ORDER_CRITICAL" for a in p.alerts())  # 2400s >= 1800


def test_custom_sla_threshold():
    p.process([{"order_id": "O1", "sla_minutes": 5,
                "created_at": "2026-12-12T11:00:00+08:00",
                "items": [{"name": "菜"}]}])
    out = p.process([{"type": "tick", "now": "2026-12-12T11:06:00+08:00"}])[0]
    assert out["overdue_orders"][0]["order_id"] == "O1"
    assert any(a["code"] == "ORDER_OVERDUE" for a in p.alerts())


def test_empty_items_order_is_accepted_with_zero_dishes():
    out = p.process([{"order_id": "EMPTY", "items": []}])[0]
    assert out["ok"] is True and out["items"] == []
    assert p.snapshot()["queue_order"] == ["EMPTY"]


def test_concurrent_like_repeated_process_calls_keep_state():
    """跨批状态：先建单，再分批推进，队列与告警持续累积。"""
    p.process([{"order_id": "O1", "items": [{"name": "菜"}]}])
    p.process([{"type": "urge", "order_id": "O1"}])
    p.process([{"type": "urge", "order_id": "O1"}])
    snap = p.snapshot()
    assert snap["orders"]["O1"]["urge_count"] == 2
    assert snap["counts"]["orders"] == 1

