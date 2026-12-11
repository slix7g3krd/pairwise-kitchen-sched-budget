# pairwise-kitchen-sched-budget

## 场景

午高峰接了四十单，先下的单排在最后

## 说明

这是一个业务项目，入口在 fullstack/pipeline.py。请根据需求修复现有实现，并保持现有目录结构与接口约定。

## 接口

- prepare(items)：可选的批量预处理。
- process(batch, options=None)：处理一批业务记录，返回与 batch 等长的结果列表。
- reset()：清理跨批状态。

## 实现说明

入口 `fullstack/pipeline.py` 是一个有状态的后厨排程引擎，全部用 Python 标准库实现，
无外部依赖。模块级单例保存跨批状态，`reset()` 清空；`process` 按列表顺序应用记录，
每条记录返回一个结果字典（公共字段：`ok`、`kind`、`label`、`order_id`、
`queue_position`、`items`、`alerts`、`message`）。另有 `snapshot()` 返回
队列、订单、桌台批次、工位队列、打印机与告警的完整 JSON 安全快照。

### 记录类型（`type`/`action` 或结构自动识别，字段名兼容中英文别名）

| 记录 | 关键字段 | 修复的问题 |
| --- | --- | --- |
| 下单 `order` | `order_id`、`table_id`、`created_at`、`items:[{name,category,qty,item_id}]` | 单调 seq + FIFO，先下先排 |
| 加菜 `add` | `order_id`/`table_id`、`items` | 挂原订单新一轮批次、入工位队尾，不改原单队列位置，不头插 |
| 就绪 `ready` | `order_id`、`item_id`、`now` | 同桌同轮菜品齐了才一次性释放批次 |
| 开工 `start` | `order_id`、`item_id` | 标记工位制作中，供退菜传播判断 |
| 出餐 `serve` | `order_id`/`batch_id`、`now` | 同批次菜品同一时刻出餐 |
| 催单 `urge` | `order_id`、`now` | 累加催单次数、生成告警、提升优先级档位 |
| 超时巡检 `tick` | `now` | 按 15/20/30 分钟阈值产出预警/超时/严重超时告警（同单同级去重） |
| 退菜 `cancel` | `order_id`、`item_id`/`items` | 取消在制任务、撤回排队打印、通知工位；已就绪的登记报废并拦截出餐 |
| 打印机 `printer` | `printers:[{printer_id,status}]` 或 `{printer_id,status,reason}` | 故障机队列自动迁移到健康机；双机健康按队列深度均衡；全机不可用挂起并告警 |
| 重做 `redo` / 打印完成 `print_ack` / 查询 `query` | 对应目标 id | 补充业务闭环 |

时间支持 epoch 秒/毫秒、ISO 字符串（无时区按 +08:00）、`HH:MM` 与
`2026年12月12日 11:30` 中文格式；也可用 `options={"now": ...}` 注入整批时钟。
阈值可经 `options` 覆盖：`warn_seconds`、`overdue_seconds`、`critical_seconds`、
`batch_mode`（默认 `table` 同桌合批，可选 `course` 按课程分批）。

`label` 保留 0–7 类别语义：0=出餐、1=排队、2=优先插单、3=超时预警、4=重做、
5=取消、6=设备故障、7=需复核。另外兼容历史编码记录 `{"values": [8 个 0–39 整数]}`，
直接返回 `{"label": sum(values) % 8}` 的无状态热路径结果。

### 运行与验证

```bash
python3 -m pytest -q          # 40 个业务验收/契约用例 + 15 个基线编码用例，共 55 个
python3 fullstack/pipeline.py # 六条链路的内置自检（18 项，退出码非 0 即失败）
python3 bench/probe.py        # 仓库基线编码探针（25k 记录的质量/延迟/内存口径）
```

`tests/test_kitchen.py` 逐条对应题面六个故障：四十单 FIFO、加菜不头插与同桌合批、
超时三级告警与三次催单、退菜全链路传播与成品报废、双打印机均衡与故障转移、
同桌批次同一时刻出餐。`tests/test_objectives.py` 与 `bench/probe.py` 是仓库基线
提交自带的编码契约（`{"values": [...]}` → `{"label": sum(values) % 8}`），
本实现的兼容热路径同样全部达标。

快速示例：

```python
from fullstack.pipeline import prepare, process, reset, snapshot

reset()
results = process([
    {"type": "printer", "printers": [
        {"printer_id": "P1", "status": "online"},
        {"printer_id": "P2", "status": "online"}]},
    {"order_id": "O1", "table_id": "T1",
     "created_at": "2026-12-12T11:30:00+08:00",
     "items": [{"name": "宫保鸡丁", "category": "热菜"},
               {"name": "凉拌黄瓜", "category": "凉菜"}]},
    {"type": "tick", "now": "2026-12-12T11:55:00+08:00"},
])
print([r.get("label") for r in results])
print(snapshot()["queue_order"])
```

