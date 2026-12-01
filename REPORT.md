# 切换期间监听资源并存数量 — 结论与实测报告

环境：Linux 6.6.87.2-microsoft-standard-WSL2（x86_64），Python 3.11.2，
`/proc/sys/net/ipv6/bindv6only = 0`，loopback `127.0.0.1` / `::1` 均可用。
全部数字来自仓库内真实套接字实验与测试，可按文末命令复现。

## 1. 直接回答：一次切换需要并存多少监听资源

本层的切换策略是**先把新配置的完整监听集全部绑定并 listen，再关闭旧代
监听套接字**（而不是先关旧的再绑新的，那样会有新连接被 RST 的空窗，也
不存在“并存”）。因此切换峰值的监听套接字数为：

```
峰值并存监听套接字 = 旧代监听套接字数 + 新代监听套接字数
```

每种拓扑的监听套接字数量：

| 拓扑 | 真实套接字 | 内核 `/proc` LISTEN 行 |
| --- | ---: | --- |
| `dualstack`（`AF_INET6 [::]:P`, `IPV6_V6ONLY=0`） | 1 | 1 行（`/proc/net/tcp6`，全零地址） |
| `split`（`AF_INET 127.0.0.1:P` + `AF_INET6 [::1]:P`，v6only=1） | 2 | 2 行（`/proc/net/tcp` + `tcp6`） |

完整矩阵（代码见 `dualstack_layer/diag.py::switch_resource_matrix`）：

| 旧 ＼ 新 | dualstack (1) | split (2) |
| --- | ---: | ---: |
| **dualstack (1)** | **2**（1+1） | **3**（1+2） |
| **split (2)** | **3**（2+1） | **4**（2+2） |

**题目场景“同一服务在双栈与两套独立监听之间切换”的答案是 3 个监听套接字
同时并存**：旧拓扑的 1 或 2 个 + 新拓扑的 2 或 1 个。其中最典型的
`dualstack → split`：旧双栈 1 个（同时覆盖 v4/v6）+ 新 split 2 个
（v4、v6 各一）= **3**；反向 `split → dualstack` 同样是 **3**。
同拓扑重建（仅换 handler/配置但拓扑不变）时为 2（dual→dual）或 4
（split→split）。

口径说明：这里统计的是**监听套接字（listener socket）/ 监听资源**，每个占
1 个文件描述符。切换期间已被 accept 的连接各占 1 个普通连接 fd，它们不
属于监听资源，并且按代钉扎在原处理器上、随旧连接关闭自然排空，不计入上表
峰值。若把连接 fd 也算作“资源”，则峰值还要加上切换时刻仍存活的旧代连接
数——本实验的 12 条长连接在整个切换过程中全部保留在 gen 1。

## 2. 实测验证（内核独立计数，不是只看自记账）

测试在切换的 `on_coexist(old, new)` 回调（新旧两套监听都已打开、旧代尚未
退役的确定性窗口）里解析 `/proc/net/tcp` 与 `/proc/net/tcp6` 的
`state=0A` 行，逐行计数。`reports/experiment-output.txt`（全量实验，
`python3 scripts/run_experiment.py`）记录：

```
RESULT switch old=dualstack new=split ok=True declared_peak=3 proc_peak=3 rows_after=2 ... consistent=True
RESULT switch old=split new=dualstack ok=True declared_peak=3 proc_peak=3 rows_after=1 ... consistent=True
RESULT switch old=dualstack new=split ok=True declared_peak=3 proc_peak=3 rows_after=2 ... consistent=True
RESULT switch old=split new=split     ok=True declared_peak=4 proc_peak=4 rows_after=2 ... consistent=True
RESULT fleet clients=12 pings=480 affinity_mismatches=0 worker_errors=0
ANSWER dualstack<->split one switch needs 3 coexisting listener sockets (old 1 + new 2)
ANSWER split->split needs 4; dualstack->dualstack needs 2
EXPERIMENT_OK
```

- `declared_peak`：层按代计数（旧集合 + 新集合）。
- `proc_peak`：切换窗口内 `/proc` 实际 LISTEN 行数——与声明值完全一致
  （3/3/3/4），证明并存资源真实存在且数量准确。
- `rows_after`：旧代退役后内核只剩新集合的行数（2/1/2/2），证明旧监听套接
  字确实关闭、没有泄漏。
- 同一窗口内还发起了 4 个真实探针连接（2×IPv4 + 2×IPv6），全部收到合法
  标签应答；`SO_REUSEPORT` 下它们可能被旧代或新代接受，两者都正确服务。
- 结构化数据见 `reports/experiment-results.json`。

单元测试 `tests/test_listener_layer.py::TestSwitchTransitions` 把四种转换
都固化为断言（含 `/proc` 行数、回调内探针正则、切换后新连接归新代、切换前
连接仍返回 `gen=1 handler=h-old`、旧代会话排空），连续多次运行稳定
（`python3 -m unittest discover -s tests` → `Ran 22 tests ... OK`，
见 `reports/test-output.txt`；含 `serve.py` 与实验脚本的子进程测试，
`-W error::ResourceWarning` 下同样通过）。

## 3. 切换期间的部分端口占用测试

“旧配置还可能占着其中一个地址”被建模为一个**不设置 `SO_REUSEPORT` 的遗留
监听套接字**（`LegacyHolder`，模拟上一版配置/外来进程仍占着某个地址）。
内核语义经探针实测（`/tmp/probe_sockets.py`、`/tmp/probe_sockets2.py` 的
矩阵）：

- 重叠地址上，只要冲突任一方没有 `SO_REUSEPORT`，`bind` 即
  `EADDRINUSE (errno 98)`；带 `SO_REUSEPORT` 的新套接字也无法与不带它的
  旧持有者共享。
- 地址/族不重叠时（如遗留占 `127.0.0.1:P`，新监听 `::1:P`）可以共存。

两个端到端场景（实验 Part 3 与测试 `TestPartialOccupancyDuringUpdate`）：

### 场景 A：启动新配置时，旧配置占着 IPv4 地址

- 遗留套接字监听 `127.0.0.1:P`；服务以 `split`（`127.0.0.1:P` +
  `[::1]:P`）启动。
- 结果：第一个规格（IPv4）绑定即 `EADDRINUSE`，`start` 返回
  `ok=False, failed_label=split-ipv4, failed_errno=98`；服务状态
  `failed`、`ready=False`、`active=None`。
- 回滚核证：`/proc` 中该端口只剩遗留者 1 行；`[::1]:P` 连接被拒绝
  （`v6_refused=True`），即**没有因一半绑定成功而被声明可用**。
- 删除遗留占用后同一配置重试成功，IPv4/IPv6 客户端均收到
  `handler=occ-recovered` 的应答（实验输出中的 recovery 两行）。

### 场景 B：运行中切换，候选集半绑定后失败，旧代继续服务

- 当前受管旧代是仅监听 `[::1]:P` 的 IPv6-only 代（gen 1,
  `h-v6only`）；另有遗留 v4 持有者占 `127.0.0.1:P`。
- 新配置的规格顺序故意把 `[::1]:P` 放在前面：候选 v6 套接字凭借
  `SO_REUSEPORT` 与 gen 1 同地址共存并绑定成功（`rolled_back` 前已有 1 个
  兄弟套接字），随后 v4 规格撞上遗留者 → `EADDRINUSE`。
- `build_listener_set` 立即关闭已绑定的候选 v6 兄弟（
  `rolled_back_sockets=1`）；`ReloadResult.ok=False`。
- 失败后 `/proc` 签名恰好是
  `['ipv4:0100007F', 'ipv6:00000000000000000000000001000000']`
  （遗留 v4 + 旧代 v6，候选残留为零）；快照仍是
  `active_generation=1 / handler=h-v6only / ready=True`。
- 切换前建立的 v6 长连接在失败的 reload 之后 ping，仍返回
  `gen=1 handler=h-v6only`；失败后新建的 v6 连接同样由 gen 1 接受。
- 删除遗留者后再次 reload 到标准 split：成功，峰值 `1(旧v6) + 2(新split)
  = 3`，新 v4/v6 连接携带 `gen=3 handler=h-full`（失败尝试占用了 gen 2
  编号，代际号单调递增），旧钉扎连接仍为 gen 1。

## 4. 连接亲和性测试（IPv4 + IPv6 同时）

- `TestServerBothFamilies::test_concurrent_v4_and_v6_clients`：8 个线程
  （4 v4 + 4 v6）各 10 次 ping，全部应答标签与接入时代一致。
- `TestFleetAcrossSwitch::test_many_v4_v6_clients_straddle_dual_to_split_to_dual`：
  6 v4 + 6 v6 共 12 条长连接在屏障后开始持续 ping，主线程在其流量中连续
  完成 dual→split（峰值 3）与 split→dual（峰值 3）两次切换，切换 hook 内
  另有 24 个短时突发连接；断言每条连接的所有应答都包含其 WELCOME 中的
  `gen=1 handler=fleet-h0 family=<v4|v6>`，结果零错配。
- 全量实验同构：12 客户端 × 40 轮 = **480 次带标签 ping，
  `affinity_mismatches=0, worker_errors=0`**。
- 四种转换的专项测试还验证：切换前连接在切换完成后仍由旧 handler 应答，
  关闭这些连接后旧代 `wait_sessions_drained` 归零，而新代继续服务。

## 5. 复现

```bash
cd /workspace
python3 -m unittest discover -s tests -v     # 22 tests OK（约 7 秒）
python3 scripts/run_experiment.py            # 全量现场实验，退出码 0
python3 scripts/run_experiment.py --quick   # 快速版（子进程测试同款）
python3 scripts/serve.py --port 41080 --mode dualstack  # 常驻服务，可手动连 v4/v6
```

关键代码入口：

- 原子绑定/回滚：`dualstack_layer/sockets.py::build_listener_set`
- 代际切换状态机与计数：`dualstack_layer/server.py::ReloadableServer._activate`
- 连接代际钉扎：`dualstack_layer/generation.py::Connection` / `Generation`
- 资源矩阵与 `/proc` 计数：`dualstack_layer/diag.py`

## 6. 设计备注与边界

1. **为什么默认 `SO_REUSEPORT`**：同端口同地址的两代监听要无空窗重叠，
   Linux 要求冲突套接字全部设置 `SO_REUSEPORT`（已实测）。它带来切换窗口内
   内核在旧/新监听间做连接分发的语义；窗口很短（hook 后立即退役旧代，
   accept 线程 100ms 轮询粒度内退出），且窗口内落到旧代的连接本来就应留在
   旧处理器，与亲和性模型一致。若部署环境不希望 REUSEPORT，可在
   `ListenConfig(reuseport=False)` 关闭；此时同地址更新需改为“先关旧监听
   再绑新”的有空窗策略，或更换端口/地址集合——本层的原子性与代际亲和保证
   不变，只是共存矩阵不再适用。
2. **就绪判定**：`ReloadableServer.ready` 只在“完整新集合 bind+listen 成功
   并发布”后置位；首次启动失败为 `status=failed`；运行中 reload 失败保持
   旧代 `serving/ready`。调用方应以 `ReloadResult.ok` 与 `snapshot()` 作为
   健康检查/负载均衡摘挂依据，而不是绑定过程中的局部状态。
3. **测试端口**：测试用 `free_tcp_port()` 向内核申请空闲端口后立即使用，
   单机顺序运行稳定（已连续多轮验证）；高并发并行测试时可能存在端口复用
   竞争，可改为固定端口段或由测试框架分配。
4. 本实现面向本机实验与中等规模服务；handler 采用每连接一线程，生产高并发
   可把 `Generation` 的分发替换为 asyncio/线程池而不改变代际与原子切换
   语义。
