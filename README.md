# dualstack_layer — 代际安全的双栈 / 双监听套接字层

本机同时跑 IPv4 与 IPv6 客户端的真实 TCP 监听层。同一个服务可以在两种监听
拓扑之间热切换：

- **`dualstack`（双栈，1 个监听套接字）**：一个 `AF_INET6` 套接字绑定
  `::` 并显式设置 `IPV6_V6ONLY=0`，同时接收原生 IPv6 连接和 IPv4 映射连接
  （`::ffff:127.0.0.1`，内部归一化为 `127.0.0.1`）。
- **`split`（两套独立监听，2 个监听套接字）**：一个 `AF_INET` 套接字
  （默认 `127.0.0.1`）加一个 `AF_INET6` 套接字（默认 `::1`，
  `IPV6_V6ONLY=1`），两条协议栈路径完全独立；主机地址可改成
  `0.0.0.0` / `::` 监听所有网卡。

纯 Python 标准库实现（Python ≥ 3.10），无第三方依赖。

## 题目要求与实现对应

| 要求 | 实现 / 证据 |
| --- | --- |
| 本机同时跑 IPv4、IPv6 客户端 | `tests/test_listener_layer.py::TestServerBothFamilies`、`TestFleetAcrossSwitch`；`scripts/run_experiment.py` 启动 6+6 长连接客户端 |
| 真实套接字监听层，双栈或两套独立监听可选 | `dualstack_layer/config.py`、`sockets.py`（真实 `socket/bind/listen/accept`，`/proc/net/tcp{,6}` 可核对） |
| 旧配置可能仍占着其中一个地址 | `tests` 里的 `LegacyHolder`（无 `SO_REUSEPORT` 的残留监听）覆盖 v4/v6 单侧占用；实验 Part 3 两个场景 |
| 更新配置后已接受连接留在原处理器 | 每个连接在 accept 时绑定 `generation` + `handler_id`（`generation.py::Connection`）；切换只停旧代 accept 循环、关旧监听套接字，**不动已建立连接和旧 handler 线程**；测试用带标签协议逐条校验 |
| 一半绑定成功不得声明可用 | `build_listener_set` 全量绑定、任一失败即关闭本次全部已建套接字并抛 `BindSetError`；新代全部 listen 成功后才原子发布；`ReloadResult.ok=False`、`snapshot().ready=False/保持旧代` |
| 切换期间部分端口占用与连接测试 | `TestPartialOccupancyDuringUpdate`（3 个场景）、`TestSwitchTransitions`（4 种切换，hook 内采样 `/proc` 行数并发起 v4/v6 连接） |
| 一次切换需要并存多少监听资源 | 矩阵 + 实测峰值，见 [REPORT.md](REPORT.md)：**dualstack↔split 峰值 3 个监听套接字（旧 1 + 新 2）**；split→split 为 4；dual→dual 为 2 |

## 快速开始

```bash
# 全部测试（22 个，真实套接字，约 7 秒）
python3 -m unittest discover -s tests -v

# 或用 pytest（仓库自带 conftest.py / pyproject.toml 路径配置）
python3 -m pytest -q

# 现场实验：12 个 v4/v6 并发客户端 + 4 次切换 + 2 个部分占用场景
python3 scripts/run_experiment.py

# 快速版（测试套件中的子进程测试使用）
python3 scripts/run_experiment.py --quick

# 或启动一个常驻的带标签 echo 服务，手动用 v4/v6 客户端打
python3 scripts/serve.py --port 41080 --mode dualstack   # 或 --mode split
```

产物：

- `reports/experiment-output.txt` — 全量实验完整输出（含每次切换的声明峰值与
  `/proc` 实测峰值）。
- `reports/experiment-results.json` — 结构化测量结果。
- `reports/test-output.txt` — 测试套件 verbose 输出。
- `REPORT.md` — 并存监听资源数量的结论与证据。

## 最小用法

```python
from dualstack_layer import ReloadableServer, ListenConfig, Mode, TaggedEcho, TagClient

server = ReloadableServer(TaggedEcho("handler-v1"))
server.start(ListenConfig(port=41080, mode=Mode.DUALSTACK), TaggedEcho("handler-v1"))
server.wait_ready(5)

# IPv4 / IPv6 客户端同时连同一个端口
v4 = TagClient("ipv4", "127.0.0.1", 41080)
v6 = TagClient("ipv6", "::1",     41080)
print(v4.welcome.family, v4.ping())   # ipv4 ... gen=1 handler=handler-v1
print(v6.welcome.family, v6.ping())   # ipv6 ... gen=1 handler=handler-v1

# 热切换到两套独立监听；旧连接仍由 handler-v1 服务
result = server.reload(
    ListenConfig(port=41080, mode=Mode.SPLIT),
    TaggedEcho("handler-v2"),
    on_coexist=lambda old, new: print("coexisting listeners:",
                                      old.listener_count() + new.listener_count()),
)
assert result.ok and result.coexisting_listeners == 3

v4.ping("still-old")   # 该连接是切换前接受的 -> 回复仍带 gen=1 handler=handler-v1
new = TagClient("ipv4", "127.0.0.1", 41080)
print(new.welcome)     # gen=2 handler=handler-v2
server.stop()
```

## 切换时序与资源计数

一次成功的配置更新分四步（`server.py::_activate`）：

1. **绑定新代全集**：在旧代继续服务的同时，按新配置逐个
   `socket → setsockopt → bind → listen`。任一步失败：关闭本次已创建的全部
   新套接字，返回 `ok=False`，旧代原样运行。
2. **启动新代 accept 循环**：新套接字已真实可接受连接；此时旧、新监听套接字
   同时存在（共存窗口，`on_coexist(old, new)` 回调在此触发，测试在此采样
   `/proc/net` 并打连接）。
3. **原子发布**：锁内把 `active` 指向新代、置 `ready`。只有全集绑定成功才会
   走到这一步。
4. **退役旧代**：置停止事件、等待旧 accept 线程退出、关闭**旧的监听套接字**；
   旧代已接受的连接套接字与 handler 线程不受影响，继续服务直到对端关闭。

因此一次切换的监听资源峰值 = `旧代监听套接字数 + 新代监听套接字数`：

| 旧 \ 新 | dualstack (1) | split (2) |
| --- | ---: | ---: |
| **dualstack (1)** | 2 | **3** |
| **split (2)** | **3** | 4 |

为了让同端口的新旧两代能够重叠绑定，本层默认对自己的监听套接字设置
`SO_REUSEADDR` + `SO_REUSEPORT`（Linux 实测必需；见下）。若占用者是没有设置
`SO_REUSEPORT` 的旧配置/外来进程，新套接字即使带 `SO_REUSEPORT` 也会收到
`EADDRINUSE`——这正是“旧配置还占着其中一个地址”的部分占用场景，层会按
第 1 步整体回滚。

> 计数口径：表中是**监听套接字（listener socket）**数量，每个占 1 个 fd。
> 已建立连接是普通连接 fd，不属于监听资源，且按代钉住、随旧 handler 自然
> 排空，不计入该峰值。

## 实测的内核绑定语义（Linux 6.6 / WSL2，Python 3.11）

开发前用 ` /tmp` 探针脚本矩阵验证了以下结论（测试中也固化为断言）：

1. 不带 `SO_REUSEPORT` 时，dual `[::]:P(v6only=0)` 与 `127.0.0.1:P`、
   `::1:P(v6only=1)`、`0.0.0.0:P` 之间任意重叠绑定都 `EADDRINUSE`；只有
   `127.0.0.1:P` 与 `::1:P` 这种族/地址都不重叠的组合可共存。
2. 所有冲突套接字都带 `SO_REUSEPORT` 时，旧 dual + 新 split、split + split、
   dual + dual 均可重叠绑定，`/proc/net/tcp{,6}` 中每个监听套接字对应一行
   `state=0A`（REUSEPORT 重复绑定各有独立 inode 行），可作为共存数量的独立
   核证。
3. 只要冲突双方有一方未设 `SO_REUSEPORT`（模拟旧配置残留），双向都
   `EADDRINUSE`；族/地址不重叠（如旧 `127.0.0.1:P` 纯 v4 持有者 + 新
   `::1:P`）仍可共存。
4. dual 套接字接受 IPv4 客户端时 `accept()` 得到 `AF_INET6` 连接，对端为
   `::ffff:127.0.0.1`；本层归一化为 `ipv4/127.0.0.1`，实验输出的
   `family=ipv4|ipv6` 反映客户端真实族。

## 模块布局

```
dualstack_layer/
  config.py     # Mode / ListenConfig / ListenerSpec，双栈 vs 双监听的规格生成
  sockets.py    # build_listener_set：真实建套接字 + 全有或全无绑定/回滚
  generation.py # Generation（selector accept 线程）、Connection（代际钉扎）
  protocol.py   # TaggedEcho 行协议（WELCOME/PING/PONG，标签含 gen+handler）
  client.py     # TagClient：真实 v4/v6 测试客户端
  server.py     # ReloadableServer：原子切换状态机、ReloadResult/Snapshot/统计
  diag.py       # /proc/net LISTEN 行计数、共存资源矩阵
scripts/
  run_experiment.py  # 可运行的现场实验与测量报告生成器
  serve.py           # 常驻带标签 echo 服务（--mode dualstack|split），供手动 v4/v6 实验
tests/
  test_listener_layer.py     # 19 个单元/集成测试（真实套接字）
  test_experiment_script.py  # 实验脚本与 serve.py 的子进程端到端测试（3 个）
reports/         # 实测输出与 JSON 报告
REPORT.md        # 切换并存监听资源数量结论
```

## 测试覆盖（22 个，全部通过）

- 配置规格与资源矩阵数值；
- `ListenerSet` 双栈/双监听的真实 `/proc` 行数；
- 单侧占用时的原子回滚（v4 被占→v6 兄弟回滚；v6 被占→v4 兄弟回滚；dual
  被 v4 通配占用）；
- 双栈同时服务真实 v4/v6 客户端、split 两个独立端点、8 客户端并发；
- 四种切换（dual→split=3、split→dual=3、split→split=4、dual→dual=2）：
  hook 内 `/proc` 峰值断言、切换窗内 v4/v6 探针、切换后新连接归新代、
  切换前连接持续由旧 handler 服务并可排空；
- 部分占用下启动失败→不 ready→清除占用后恢复；半绑定候选回滚且旧代继续
  服务→清除占用后成功切换；
- 12 客户端跨 dual→split→dual 两次切换的 480 次带标签 ping，零亲和破坏；
- 关闭后监听端口拒绝连接；
- 实验脚本 `--quick` 子进程端到端断言；`serve.py` 分别以 dualstack/split
  启动后同时服务 v4/v6 客户端。
