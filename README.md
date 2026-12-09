# kubernetes-etcd-defrag-window-planner

逐成员 etcd defrag 的维护窗口规划器。它把一次危险的全集群维护拆成
“同一时刻只动一个成员、每步都过安全护栏”的确定性状态机，并用一个
虚拟时间模拟器在毫秒级跑验收，无需真实 etcd 集群。

## 要解决的事故

逐成员 defrag 期间发生 leader 切换，同时多个控制面维护任务并发占用
etcd；apiserver 最终恢复，但 watch 客户端长时间断流。根因与控制点：

| 事故根因 | 本项目的控制点 |
| --- | --- |
| 多个维护任务并发争抢 etcd | 全集群唯一维护锁，带 TTL 租约、续约与 fencing token |
| defrag 阻塞成员，叠加故障导致 quorum 风险 | 准入要求“再离线一个成员仍多数派在线”，每步前后复检 |
| leader 切换不可控、watch 长时间断流 | follower 先、leader 最后；defrag leader 前先主动转移 leader |
| 客户端 P99 延迟飙升 | defrag 与延迟护栏并发运行，越过基线 3 倍前主动中止 |
| watch 断流时长无预算 | 10 秒累计断流预算，每次转移/defrag 先记账再执行 |
| 维护窗口被冲破 | 每步估算剩余窗口，不足即延后剩余成员，绝不在窗口内硬冲 |

## 硬性 SLO

- 执行期间不丢失 quorum（准入比“当前多数派”更严格，预留一个成员的故障余量）。
- 客户端 P99 请求延迟严格低于基线的 3 倍，越界即中止。
- watch 累计断流时间低于 10 秒，预算耗尽即中止。
- 整轮维护必须在维护窗口内完成，否则把剩余成员标记为 DEFERRED。

## 架构

```
defrag_planner/
├── clock.py        # Clock 协议 + 确定性虚拟时间内核（也支持真实 asyncio）
├── safety.py       # QuorumGuard / LatencyGuard / WatchBudget
├── locks.py        # TTL 租约维护锁、续约、fencing token
├── models.py       # 成员、计划、结果与 EtcdAdmin 协议
├── probes.py       # 延迟探针与 watch 监控协议
├── planner.py      # DefragPlanner 安全状态机
├── adapters/       # 真实 etcdctl / 探针适配器（生产环境）
└── simulator/      # 内存集群、负载、故障注入、验收套件（虚拟时间）
```

规划器只依赖 `Clock`、`EtcdAdmin`、`MaintenanceLock`、`LatencyProbe`、
`WatchMonitor` 这些协议，因此同一份状态机代码：

- 在 `simulator/` 上用虚拟时间做确定性验收；
- 在生产环境替换为 `adapters/etcdctl.py` 的真实 etcdctl 实现。

### 状态机流程

1. 获取维护锁（抢不到则全部 DEFERRED，绝不带锁外状态执行）。
2. 启动租约续约，准入检查 quorum 余量与 leader 存在性。
3. 每轮基于最新健康快照选下一个成员：follower 优先、leader 最后。
4. 若是 leader，先选健康 follower 做 leadership transfer 并计入 watch 预算。
5. defrag 与安全监控协程并发：监控持续消费延迟样本，护栏越界即取消。
6. 等待 watch 重连追平，复检 quorum / P99 / watch 预算 / 剩余窗口。
7. 任一护栏失败：安全中止，未完成成员标记 DEFERRED，释放维护锁。

运行期发生外部 leader 切换不会打乱顺序，因为下一轮循环会重新读取
leader 身份再决策。

## 运行

纯标准库，无第三方依赖，需要 Python 3.9+。

```bash
# 跑全部 10 个验收场景（退出码 0 表示全部 SLO 通过）
python -m defrag_planner acceptance

# JSON 形式输出，便于 CI 采集
python -m defrag_planner acceptance --json

# 干跑：估算窗口是否足够、给出顺序与准入在线成员数
python -m defrag_planner plan --members 5 --window 180

# 单元测试
python -m unittest discover -s tests
```

## 验收场景

`simulator/suite.py` 覆盖验收要求的多成员负载、成员故障、并发维护三类
输入，并补充边界场景：

| 场景 | 期望行为 |
| --- | --- |
| 3 / 5 成员正常负载 | 全部成员完成，所有 SLO 保持 |
| 执行中 follower 故障后恢复 | 等待恢复后继续，quorum 不破 |
| 开始前已有成员下线 | 准入拒绝，全部 DEFERRED，不执行任何 defrag |
| 并发维护占用锁后释放 | 串行等待，拿到锁后再执行 |
| 并发维护长期持锁 | 抢锁超时，安全中止且规划器从未持锁 |
| 维护窗口不足 | 部分完成后 DEFERRED，不冲破窗口 |
| 外部负载推高延迟 | 在 3 倍硬上限前中止 |
| watch 预算过紧 | 预算耗尽即中止 |
| 执行中外部 leader 切换 | 顺序自适应，仍全部完成且断流 < 10s |

## 生产接入

用 `adapters.EtcdctlAdmin` 替换模拟 admin，并提供真实探针：

```python
from defrag_planner import DefragPlanner, PlannerConfig
from defrag_planner.adapters import EtcdctlAdmin, EtcdCerts, EtcdLatencyProbe
from defrag_planner.clock import AsyncioClock

admin = EtcdctlAdmin(
    endpoints=["https://10.0.0.1:2379"],
    certs=EtcdCerts("ca.crt", "client.crt", "client.key"),
)
planner = DefragPlanner(
    clock=AsyncioClock(),
    admin=admin,
    lock=your_etcd_lease_lock,      # 生产环境用 etcd lease 实现同一协议
    config=PlannerConfig(window_seconds=180.0),
    latency_probe=EtcdLatencyProbe(admin, baseline_p99_ms=20.0),
    watch_monitor=your_watch_monitor,
)
result = await planner.run()
```

`MaintenanceLock` 在生产环境应落到 etcd lease + 事务写，语义与
`locks.InMemoryLeaseLock` 完全一致：TTL 兜底崩溃、fencing token 拒绝
陈旧持有者。
