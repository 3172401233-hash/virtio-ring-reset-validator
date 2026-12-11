# Virtio Ring Reset Validator

纯 Python 标准库实现的 virtio/vhost 复位、worker 替换和 virtqueue 重建代次校验器。它把题目中的“复用地址环 + 旧 worker 迟到通知 + 旧完成事件 + 队列深度变化”建模为确定性离散事件系统，同时运行安全代次状态机和故意不做栅栏的旧实现负面对照，输出不变量、 exactly-once 交付、内存上限、复位时延和吞吐/P99 SLO 报告。

这是进程内参考模型与回归工具，不启动虚拟机、不修改内核或真实 vhost。所有毫秒、I/O 服务时间和内存字节都是内置确定性记账；生产移植要点见 [`docs/DESIGN.md`](docs/DESIGN.md)。

## 一分钟运行

```bash
python3 --version
python3 -m unittest discover -s tests -p 'test_*.py' -v

python3 validate.py acceptance \
  --seeds 7,42,101,20261210 \
  --io-count 4096 \
  --output artifacts/virtio-ring-acceptance.json \
  --strict

python3 validate.py demo --seed 7 --io-count 1024 \
  --output artifacts/virtio-demo-report.json

bash run_checks.sh
```

测试只依赖 `unittest`，代码要求 Python 3.10+，无第三方依赖。当前验证环境为 Python 3.14.4；`bash run_checks.sh` 最近一次完整运行通过 22 个 unittest，并生成验收、demo 和旧对照产物。

## 当前验收结果

四 seed（`7,42,101,20261210`）每 seed 34 项门禁，外加 1 项独立复放门禁，共 `137/137` 通过；`--strict` 下进程退出码为 0。Seed 7 两次独立运行的报告指纹一致：`be78899f83e05d7243e791d6`。

| 合同 | 阈值 | 四 seed 实测 | 结果 |
| --- | ---: | ---: | --- |
| 复位/代次切换完成时间 | `<= 500 ms` | 正常提交最大 `2.500 ms`；故障回滚演练注入 `80 ms` 超时 | 通过 |
| 受影响设备吞吐比 | `safe / baseline >= 0.85` | `1.000000`（范围 `[1.000000, 1.000000]`） | 通过 |
| 受影响设备 P99 比值 | `safe / baseline <= 1.10` | 最差 `1.007100`（范围 `1.003838–1.007100`） | 通过 |
| 未受影响设备吞吐比 | `>= 0.99` | `1.000000` | 通过 |
| 未受影响设备 P99 比值 | `<= 1.02` | `1.000000` | 通过 |
| 重复完成 | `0` | `0` | 通过 |
| 未知 used 项 | `0` | `0` | 通过 |
| 描述符/used 越界 | `0` | `0` | 通过 |
| 未交付请求 | `0` | 每个 seed 全部 `5120/5120`（受影响 `4096` + 背景设备 `1024`） | 通过 |
| 陈旧通知/完成栅栏 | 必须拒绝 | 每 seed 拒绝 `24` 个旧通知、`6` 个旧完成 | 通过 |
| 失败回滚 | 保留上一可用状态 | 故障演练 `1` 次回滚、`2` 次提交，零违规且 I/O 全交付 | 通过 |
| 确定性复放 | 指纹一致 | seed 7 两次指纹相同 | 通过 |

性能基线使用相同 seed、相同 `4096` 个受影响请求、相同 `1024` 个未受影响设备请求、相同到达时间和服务时间随机序列，但不注入代次切换。延迟从原始负载到达时间计算到 guest 消费 used 环，因此包含切换等待和描述符背压重试。

### 内存上限峰值

下表峰值取四 seed 验收战役的最大值。字节数是模型中的显式记录和 virtio 环线格式记账，不是 Python RSS；每个类别同时执行条目数和字节数上限，超限会转换为事务回滚或提交背压。

| 容器 | 峰值条目 | 条目上限 | 峰值字节 | 字节上限 |
| --- | ---: | ---: | ---: | ---: |
| 描述符所有权/请求记账 | `27` | `4096` | `57,728` | `17,301,504` |
| pending notification | `18` | `1024` | `2,880` | `163,840` |
| pending completion | `26` | `4096` | `4,992` | `786,432` |
| 离散事件堆 | `5,126` | `200,000` | `656,128` | `25,600,000` |
| worker 状态（含暂存候选） | `3` | `8` | `12,288` | `32,768` |
| 当前/暂存代次记录 | `10` | `70` | `2,560` | `17,920` |
| 环后备存储 | `6` 个队列 | `32` 个队列 | `39,984` | `16,777,216` |
| trace 记录 | `42` | `200,000` | `10,752` | `51,200,000` |
| 总模型内存 | 当前计数受 `64 MiB` 总上限约束 | — | — | `67,108,864` |

环结构按真实 virtio 尺寸计算：`16*queue_size` 描述符、`4+2*queue_size` avail、`4+8*queue_size` used，即 `8+26*queue_size` 字节。环后备数组按 `max_queue_size=256` 固定映射并在不同代次间复用，不会因队列深度变化无限分配新环。

### 负面对照

`virtio_ring_reset_validator.legacy.run_legacy_incident(seed)` 故意保留题目中的无栅栏交错，seed 7 稳定复现：

- `8` 个新 guest 请求观察到重复完成，共 `10` 次额外完成事件；
- `8` 个重建描述符因旧游标抢占和旧 worker 所有权错位而永久不可见；
- `2` 个旧描述符索引（`8`、`15`）写入新的 `queue_size=8` used 环，构成越界完成；
- 旧 worker 迟到通知消费 `7` 个新 avail 条目；
- `12` 个旧代次 used 写入进入复用环；
- `2` 个越界 used ID 被 guest 判定为未知完成。

验收门禁要求安全实现中上述错误计数全部为零，同时要求旧对照的所有病理计数大于零。

## 故障剧本

默认性能战役在受影响设备 `dev-a` 的 4 个 virtqueue 上交替执行以下代次切换；未受影响设备 `dev-b` 的 2 个队列只运行背景 I/O：

| 模拟时间 | 事件 | 安全行为 |
| ---: | --- | --- |
| `220 ms` | reset，队列深度 `32 -> 16`，复用环地址 | 准备新布局；fence 旧代次；排空旧请求；原子重置环和 guest 视图；提交新一代 |
| `390 ms` | vhost worker 替换 | 暂存新 worker；排空旧 worker；保留环游标和进度；原子切换 owner；回收旧 worker |
| `560 ms` | reset + worker 替换，深度 `16 -> 64` | 新环、新 worker 和新代次作为一个事务提交 |
| `730 ms` | reset，深度 `64 -> 16` | 清理复用环、描述符所有权和 guest 分配器 |
| `900 ms` | worker 替换 | 旧通知/完成携带旧 worker/代次，提交后全部拒绝 |
| 每次提交后 `+18/+20 ms` | 注入旧 worker 迟到通知和旧完成 | 只增加 stale rejection/trace，不修改任何新队列游标或 used 条目 |
| 独立故障演练 | 第三次组合切换注入 `quiesce_timeout` | `80 ms` 后回滚候选代次和 worker，保留上一可用状态；后续 I/O 全部完成 |
| 全程 | `dev-b` 持续 I/O | 不参与 `dev-a` 事务，吞吐/P99 与基线比值为 `1.000000` |

## 安全语义

- 每个 `(device, queue)` 在任一时刻只有一个当前代次；代次同时绑定环布局、队列深度、地址和 worker。
- 通知和完成信封携带 `generation + worker_id`。不匹配当前代次时直接丢弃，不读取或推进新环。
- 复位/重建是事务：候选配置和内存先校验/预留；fence 与 drain 后才提交；失败时回滚候选资源并保留旧状态。
- 环地址复用不等于环身份复用。新代次重置 avail/used 索引、槽位、设备游标和描述符所有权；guest 重建 outstanding/head 分配器。
- 每个描述符 head 在同一代次内只能被设备认领一次；每个请求只调度一个有效完成；guest 对同一 head 的多条 used 记录计入重复完成。
- 队列深度变化后，所有 head 和 used id 都按当前 `queue_size` 做边界检查；旧索引不能越界访问新环。
- 没有空闲 descriptor head 时提交事件重试，形成显式背压；内存上限触发拒绝或回滚，不产生越界、重复完成或静默丢失。
- worker 替换不泄漏旧 worker 预算和注册表条目；重复 12 次替换/复位后 worker 与 generation 记账仍回到当前队列数。
- 未受影响设备拥有独立队列、环、worker 和指标，受影响设备事务不会阻塞其事件流。

## 编程使用

```python
from virtio_ring_reset_validator import CampaignConfig, run_simulation, run_acceptance

config = CampaignConfig(seed=7, io_count=4096, transition_count=6)
safe = run_simulation(config, mode="safe")
assert safe["ok"] is True
assert safe["counters"]["delivered"] == safe["counters"]["submitted"]
print(safe["fingerprint"], safe["affectedDevice"]["p99Ms"])

report = run_acceptance(
    seeds=[7, 42],
    io_count=1024,
    output="artifacts/custom-acceptance.json",
    strict=True,
)
assert report["overallPassed"]
```

也可以使用 CLI：

```bash
python3 validate.py run --seed 7 --io-count 2048 --mode safe
python3 validate.py acceptance --seeds 7,42 --io-count 1024 --strict
python3 validate.py demo --seed 7 --io-count 1024
python3 validate.py legacy --seed 7
```

## 模块结构

- `virtio_ring_reset_validator/models.py`：配置、virtio 环结构、代次、worker、请求、事件、违规和 SLO 常量。
- `virtio_ring_reset_validator/bounded.py`：`MemoryBudget` 双上限记账、百分位和比值工具。
- `virtio_ring_reset_validator/metrics.py`：延迟摘要和确定性指纹。
- `virtio_ring_reset_validator/rings.py`：`RingBacking`、guest descriptor 分配、used 消费和 `DescriptorOwnership`。
- `virtio_ring_reset_validator/generation.py`：代次协调器、事务提交/回滚和 worker 注册表。
- `virtio_ring_reset_validator/engine.py`：离散事件堆、负载生成、通知/完成/guest poll、切换 drain、陈旧事件注入、审计和报告。
- `virtio_ring_reset_validator/legacy.py`：无栅栏旧实现的确定性事故复现和病理计数。
- `virtio_ring_reset_validator/acceptance.py`：单 seed 对照、34 项门禁、多 seed 战役、复放和 JSON 报告。
- `virtio_ring_reset_validator/cli.py`、`__main__.py`、`validate.py`、`run_acceptance.py`：命令行入口。
- `tests/`：22 个 `unittest`，覆盖有界内存、环语义、代次事务/回滚、端到端不变量、故障演练、旧对照、复放和 CLI。
- `docs/DESIGN.md`：状态机、时序、不变量、内存公式、SLO 方法和真实 vhost 移植映射。

## 产物

- `artifacts/virtio-ring-acceptance.json`：四 seed 完整门禁、安全/基线报告、故障演练、旧对照、内存峰值和复放指纹。
- `artifacts/virtio-demo-report.json`：seed 7 单 seed 演示摘要。
- `artifacts/virtio-legacy-incident.json`：旧行为负面对照计数和事故细节。
- `artifacts/run-checks.log`、`artifacts/unittest.log`：最近一次检查和测试输出。
- `artifacts/workspace.json`：任务快照元数据。

## 模型边界

该仓库验证的是可移植的代次所有权状态机和验收方法，不声称已经在真实 QEMU/KVM/vhost 中修改或测试。真实部署还需要处理 eventfd 回调生命周期、RCU/锁顺序、`VHOST_SET_VRING_ADDR/NUM/BASE` 握手、guest 复位协议、内存热插拔、真实 RSS/sk_buff 记账以及硬件延迟测量。`docs/DESIGN.md` 第 7 节给出了对应的生产移植和压力测试要点。
