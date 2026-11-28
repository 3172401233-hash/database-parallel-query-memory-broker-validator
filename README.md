# database-parallel-query-memory-broker-validator
验证并行查询内存授予、回收和等待队列

> **注意**：本项目是一个*决策仿真*，不执行真实查询、不分配真实内存。
> 它只建模协调器（coordinator）在并行查询场景下的准入、回收与恢复决策。

## 功能

- **Grant broker**（`memory_broker/broker.py` 中的 `GrantBroker`）：
  - 输入：查询、worker、请求内存、当前 grant、已用内存、等待队列、失败事件；
  - 输出三类决策：`approve`（批准）、`wait`（排队）、`reclaim`（回收）；
  - 等待队列按 `(老化后优先级, 到达顺序)` 排序，aging 机制防止低优先级请求饥饿。
- **部分 worker 崩溃**：`worker_failed()` 只回收崩溃 worker 上 grant 的
  *未使用*部分；已被 operator 占用的内存继续计入预算（标记为 leaked），
  直到查询取消——避免"简单释放全部 grant"导致正在执行的 operator 超限。
- **幂等回收**：重复 `release()` 是安全的 no-op，重复排队请求也会被去重。
- **查询取消**：`cancel_query()` 释放该查询的全部 grant 并移除其排队请求。
- **持久化恢复**：所有事件追加写入 JSON-lines grant 日志；
  `GrantBroker.recover()` 重放日志重建状态，忽略重复 release，
  并输出恢复动作列表（`RecoveryAction`）。

## 运行测试

```bash
python -m unittest
```

测试覆盖：worker 崩溃后的保守回收、重复回收幂等性、等待队列饥饿（aging）、
查询取消、日志恢复一致性。兼容 Python 3.8.2+。

## 快速示例

```python
from memory_broker import Decision, GrantBroker

broker = GrantBroker(total_memory=100, log_path="grant_log.jsonl")
broker.register_worker("w1")
broker.register_worker("w2")

assert broker.request("q1", "w1", 60) is Decision.APPROVE
broker.record_usage("q1", "w1", 50)
assert broker.request("q2", "w2", 50) is Decision.WAIT  # 排队

actions = broker.worker_failed("w1")   # 只回收未用的 10，leaked 50 继续计费
print(broker.wait_order())             # q2 仍在等待
broker.cancel_query("q1")              # 释放 leaked 部分，q2 被批准

recovered, recovery_actions = GrantBroker.recover(100, "grant_log.jsonl")
```
