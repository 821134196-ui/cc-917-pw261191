# 多段确定性推理 · 一次一交付与故障恢复台

把大模型的多段推理抽象成 4 个纯确定性 CPU 算子，分别是 `tokenize → embed → reason → decode`。coordinator 和 3 个 worker 都是独立本地 OS 进程；coordinator 用 SQLite 账本维护中间值交付、fencing epoch、请求内单调输出序号和消费者 ACK 游标。

## 运行界面

```bash
python3 main.py
# 或 python3 -m segment_delivery.launcher
# 打开 http://127.0.0.1:8765/
```

默认启动：

- coordinator：`127.0.0.1:8765`
- worker-1/2/3：`127.0.0.1:8811`、`8812`、`8813`
- 状态库与日志：`.runtime/`

界面支持：

- 一键运行 **A：重新执行慢阶段**；
- 一键运行 **B：接管已交付中间值**；
- 并发运行 A/B，并模拟消费者在故障前确认 `seq=1,2`、恢复后继续确认 `seq=3,4`；
- 自定义故障段、故障类型、延迟、单段超时、目标 worker；
- 查看每个请求的序号审计、每段 attempt、worker 切换、epoch/fence、恢复选择和事件流；
- 模拟消费者拉取、单条按序 ACK、一键消费、跳号 ACK 拒绝。

## 无头跑通两条恢复路径

```bash
python3 run_demo.py
# 或 python3 -m segment_delivery.demo
```

该命令会在随机端口启动真实 coordinator + 3 个 worker 子进程，并发提交两个请求，自动完成：

1. 等待故障段之前的 `seq=1,2`；
2. 验证消费者不能用 `seq=2` 越过 `seq=1`；
3. 按序拉取并 ACK `[1,2]`；
4. 等待单段超时和 worker 切换；
5. 路径 A：账本无中间值，新 worker 重算慢阶段；
6. 路径 B：账本已有交付中间值，新 worker `/adopt` 校验并接管，不重算该算子、不新增输出；
7. 等待旧 worker 迟到/重复交付被 epoch fence 拒绝；
8. 恢复后只返回 `[3,4]`，确认 `[1,2]` 没有被重发；
9. 校验最终 checksum 与干净进程内重放完全一致。

## 测试

```bash
python3 -m unittest discover -s tests -v
```

其中包含真实多进程端到端测试，通常约 4 秒。

## 关键不变量

- 每个请求的输出 `seq` 从 1 开始连续递增：`[1,2,3,4]`。
- 每个 stage 的输出有唯一幂等键：`<request_id>:stage:<idx>`。
- 中间值只有在 coordinator 事务成功后才算“已交付下一段”。
- 超时后 stage epoch 递增；旧 worker 的迟到交付携带旧 epoch，会被拒绝并记录 `delivery.rejected_stale`。
- 恢复查账只有两种选择：
  - 无中间值 → `reexecute_slow_stage`，换不同 worker 重跑；
  - 有 `delivered_to_next=1` 的中间值 → `adopt_existing_intermediate`，换 worker 校验接管，不重算、不重复产生 seq。
- 消费者只能按连续序号 ACK；跳号 ACK 返回 `409`，重复 ACK 幂等成功。
- 所有算子是纯函数；相同 prompt/work units 的最终 SHA-256 与 worker 无关。

## HTTP API 摘要

```text
GET  /api/health
GET  /api/workers
GET  /api/requests
POST /api/requests
GET  /api/requests/{id}
GET  /api/requests/{id}/audit
GET  /api/audit
GET  /api/events?request_id={id}

POST /api/requests/{id}/consumer/poll
POST /api/requests/{id}/consumer/ack
POST /api/requests/{id}/consumer/consume-all

POST /internal/workers/register
POST /internal/deliver
```

故障规格示例：

```json
{
  "stage_idx": 2,
  "type": "slow_after_delivery",
  "pre_delivery_delay_ms": 700,
  "delay_ms": 2200,
  "on_attempt": 1
}
```

可用故障类型：`slow_before_delivery`、`slow_after_delivery`、`error_before_delivery`、`panic_after_delivery`。
