# 系统重采样核查服务（Systematic Resampling Audit API）

室内定位粒子滤波在做**系统重采样（systematic resampling）**时，偶尔会丢掉
仍然带有权重的候选走廊。本服务用 FastAPI 对一整轮重采样做精确核查：

- 输入按**累积顺序**排列的粒子 ID、走廊号、**有限十进制对数权重**；
- 给定待查走廊、计划抽数 `N` 与实采父粒子前缀；
- 第 `j` 抽（从 0 编号）探测累积点 `x_j = (u + j) / N`，整轮共用一个从
  `[0, 1/N)` 均匀抽取的偏移量 `u`；
- 前缀无法重放时，**只报首个冲突抽次**；
- 能重放时，返回 `u` 的**完整可行区间**（左闭右开），以及整轮**未抽中该
  走廊**的两个概率：开抽前的无条件概率、已知前缀后的条件概率。

## 数学约定

设归一化权重 `w_i`、累积和 `s_i = Σ_{k≤i} w_k`，粒子 `i` 拥有左闭右开的
累积区间 `[s_{i-1}, s_i)`（`s_{-1}=0`，`s_{M-1}=1`）。

1. **单抽约束**：第 `j` 抽选中粒子 `i` 当且仅当
   `u ∈ [N·s_{i-1} − j, N·s_i − j)`，再与合法域 `[0, 1/N)` 取交。
2. **前缀重放**：把前缀中每个抽次对应的约束区间逐次相交；交集为空的
   第一个抽次即 `first_conflict_draw`，否则交集就是 `u` 的完整可行区间。
3. **未抽中概率**：把所有“某一抽选中目标走廊粒子”的 `u` 区间求并集并
   合并，可行域内未被覆盖的长度占比即未抽中概率。
   - 开抽前：在整个 `[0, 1/N)` 上测量；
   - 已知前缀：在前缀可行区间 `[L, R)` 上做条件测量
     （`u` 在该区间内条件均匀）。

## 精度与平移不变性

全部计算使用 Python `Decimal`，工作精度 60 位：

- 有限十进制对数权重被**逐字精确解析**，拒绝 `NaN`/`Infinity`；
- 归一化直接计算 `w_i = e^(a_i−max a) / Σ_k e^(a_k−max a)`。公共常数
  （包括题目要求的 ±1000）在减法里**逐位抵消**，因此所有对数权重统一
  加/减 1000 后，判定完全一致，区间端点与概率的精确十进制字符串逐位
  相同（远严于 1e-9 的要求）；
- `e^-100000` 这类在 float64 下会下溢成 0 的权重仍被保留；
- 输出同时给出 float 值与 `*_exact` 精确十进制字符串。

## API

`POST /api/resampling/check`

```json
{
  "particle_ids": ["p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"],
  "corridors": [0, 1, 0, 1, 0, 1, 0, 1],
  "log_weights": ["0", "0", "0", "0", "0", "0", "0", "0"],
  "target_corridor": 1,
  "n": 2,
  "observed_parent_prefix": ["p0"]
}
```

响应（能重放）：

```json
{
  "replayable": true,
  "first_conflict_draw": null,
  "feasible_u_interval": {
    "lower_inclusive": 0.0,
    "upper_exclusive": 0.25,
    "lower_inclusive_exact": "0",
    "upper_exclusive_exact": "0.250",
    "notation": "[lower, upper)",
    "u_domain": "[0, 1/N)"
  },
  "miss_probability_before_prefix": 0.5,
  "miss_probability_given_prefix": 1.0,
  "target_corridor_weight": 0.5,
  "target_corridor_weight_exact": "0.500"
}
```

不能重放时只返回 `replayable=false` 与 `first_conflict_draw`，其余为
`null`。另有 `GET /health` 健康检查；非法输入返回 HTTP 422。

自动生成的交互文档：服务启动后访问 `/docs`。

## 运行

### 方式一：Docker Compose（题目要求）

```bash
docker compose up --build
# 服务监听 http://localhost:8000
./scripts/run_demo.sh            # 跑完整演示序列
```

镜像基于 `python:3.11-slim-bookworm`，运行时依赖已 vendor 到 `./vendor`
（cp311 manylinux wheel），**镜像构建不需要访问包索引**；容器内以非 root
用户运行，自带健康检查。

### 方式二：本机直接运行（无 Docker 环境时的回退）

```bash
./scripts/run_local.sh           # 等价于 uvicorn app.main:app
./scripts/run_demo.sh
```

## 演示场景：等权交错走廊

8 个等权粒子，走廊号 `0/1` 交错，`N=2`，待查走廊 1（占一半质量）。
`u ∈ [0, 0.5)` 时：第 0 抽在 `u<0.25` 选 `p0`（走廊 0），否则选 `p1`
（走廊 1）；第 1 抽在 `u<0.25` 选 `p4`（走廊 0），否则选 `p5`（走廊 1）。

| 请求 | 可行 u 区间 | 开抽前未抽中 | 已知前缀后未抽中 |
|---|---|---|---|
| 无前缀（基线） | `[0, 0.5)` | 0.5 | 0.5 |
| **补报一抽** `p0` | `[0, 0.25)` | 0.5 | **1.0** |
| **补报一抽** `p1` | `[0.25, 0.5)` | 0.5 | **0.0** |
| 前缀 `[p0, p5]` | 不可重放，**首个冲突抽次 = 1** | — | — |
| 全部对数权重 +1000 / −1000 | 与对应原请求**逐位相同** | 同 | 同 |

补报一抽如何改变概率：观察到 `p0` 把 `u` 压缩进 `[0, 0.25)`，此时两抽都
落在走廊 0，条件未抽中概率从 0.5 跳到 **1.0**；观察到 `p1` 则跳到 **0.0**。
完整原始响应见 `docs/demo_output.txt`，请求体见 `examples/`。

## 测试

```bash
./scripts/run_tests.sh           # 138 个测试（98 个原有 + 40 个流式解码）
```

- 与一份**独立的 float64 参考实现**（枚举全部切换边界做穷举分段）随机
  对拍 40 组，端点与概率误差全部 < 1e-9；
- 20 万次蒙特卡洛仿真校验无条件/条件未抽中概率；
- 平移不变性在十进制字符串层面断言端点与概率**逐位相等**；
- 半开区间边界归属、未知前缀 ID、`NaN/Infinity`、布尔值、超长前缀等
  边界与校验测试；
- `tests/test_streaming.py` 覆盖流式改造：6 个仓内样例的**每个字节切点**
  两切块与逐字节发送、含 UTF-8 多字节/`\u` 代理对/长数字/转义的刁钻帧
  300 组随机切分、ASGI 分块端点与整块响应逐字段相等、顶层 `}` 后正文未
  结束时挂起等待、大帧挂起期间小帧并发完成、尾随第二值与中途语法错误 422。

## 大帧流式接收与内存对比

定位站上传 5 万粒子帧时，旧实现经 FastAPI/Starlette 先 `Request.body()`
把整份 JSON 正文拼成一个 `bytes`，再 `Request.json()` 用 `json.loads` 建出
完整对象树；这两份副本在 Pydantic 校验与 `analyze` 期间都仍被 `Request`
持有，接收/解码峰值 RSS 随帧大小抬高。

新版新增 `app/streaming.py`（仅标准库）的 schema 感知增量解析器，端点改为
直接迭代 `request.stream()`：

- 每个 ASGI 块即时解析，**不保留整份正文、不建通用 JSON 树**，三个粒子数组
  以原生类型直接累积；
- 跨块状态机保证**任意分块与整块结果完全一致**，切点可落在 UTF-8 多字节
  字符、`\uXXXX`（含代理对合并）、JSON 数字或 `true/false/null` 中间；
- 字段顺序任意；重复键按 JSON 语义取最后值；
- 顶层右花括号到达后只允许空白，**正文传完且整帧校验通过后才返回核查结果**；
  尾随第二个 JSON 值或垃圾字节返回 422；语法错误在出错字节确定时即抛出，
  上传方在发送途中就能收到 422；
- 大帧送到顶层 `}` 后若正文尚未结束（如 chunked 终止块未发），处理协程
  挂在 `receive()` 上等块，事件循环照常处理小帧请求；
- 服务端不保存任何请求级会话状态，断线后整帧重传可正常核查。

请求/响应的字段、HTTP 状态码与 `{"detail": ...}` 错误形状保持不变；5 万帧
上原版与新版的成功响应逐字段一致（对比脚本自动断言）。

### 实测方法与结果

`scripts/bench_compare.py`（仅用标准库驱动；服务端依赖 `vendor/`）：

```bash
python3 scripts/bench_compare.py gen-frame     # 生成 bench_data/frame_50k.json
python3 scripts/bench_compare.py compare --runs 5
python3 scripts/bench_compare.py verify --url http://127.0.0.1:8000
```

`compare` 从 `git HEAD` 物化**原版**快照到 `.benchrun/original-src/`，与当前
**新版**用同一解释器、同一 `vendor/`（与 Dockerfile 相同的 cp311 manylinux
wheel）分别启动；两边先跑 6 个仓内小样 + 5 万帧预热，再各测 5 次 16 KiB
分块的 5 万帧。驱动以约 200 µs 间隔采样 `/proc/<server_pid>/statm`，RSS
窗口为「首个 body 字节发送 → 服务端 `scripts/bench_server.py` 写入的
`analyze` 入口标记」（`CLOCK_MONOTONIC` 跨进程同时钟），同时记录末块发送到
首响应字节/响应完成的耗时。机器：8 CPU / 15 GiB，Linux x86_64，
Python 3.11.2。完整逐次数据见 `bench_results/metrics.json` 与
`bench_results/benchmark_report.md`。

| 变体 | 窗口峰值 RSS 中位 (KB) | 窗口峰值 min/max (KB) | RSS@analyze 中位 (KB) | 末块→首字节 中位 (ms) |
|---|---:|---:|---:|---:|
| 原版（git HEAD 整帧缓冲） | **75 512**（≈73.7 MiB） | 71 676 / 76 552 | 68 140 | 2 802 |
| 新版（流式增量解码） | **60 896**（≈59.5 MiB） | 59 512 / 61 932 | 60 896 | 2 984 |

**新版窗口峰值 RSS 中位数比原版低约 19%（约 14.6 MB），且 5 次测量中新版
最大值（61 932 KB）仍低于原版最小值（71 676 KB）。** 末块→响应耗时两者同
量级（耗时主体是 5 万粒子的 60 位 Decimal 归一化/`exp`，约 2–4 s，随共享
主机负载波动）；新版用标准库字节状态机替代 C 级 `json.loads`，解码 CPU
约 0.4–0.5 s（整块口径实测 446 ms vs `json.loads` 18 ms），已用批量字符串
扫描把热点从逐字节降到 C 级正则扫描。RSS 窗口的采样样本数新版远多于原版
（解码窗口更长、增长更平滑），峰值捕捉充分。

`verify` 子命令对任意在跑的服务执行 63 项关键请求核对（6 个小样 × 整块/
6 种固定块长/随机切点、UTF-8 与数字中间切分、字段换序、4 类尾随值 422、
纯空白尾随 200、首块 `{,` 即时 422、chunked 大帧停在顶层 `}` 期间小帧先
查完、终止块后大帧 200、两次 abort 后整帧重传），本次实测 **63/63 通过**。

> 环境说明：本次交付沙箱内没有 Docker 守护进程，且当前用户无 root、无
> 用户命名空间权限（`unshare -Urm` 被拒），无法在此实际执行
> `docker compose up`。已用与镜像同一的 Python 3.11 运行时和 `vendor/`
> cp311 wheel 以容器等价方式（`PYTHONPATH=vendor python -m uvicorn
> app.main:app`）启动服务完成全部实测；`docker-compose.yml` 与 Dockerfile
> 已做 YAML/路径/产物校验。在具备 Docker 的机器上 `docker compose up --build`
> 后，可用 `python3 scripts/bench_compare.py verify --url
> http://127.0.0.1:8000` 直接核对 Compose 服务。

## 目录

```
app/
  main.py            FastAPI 应用；/check 改为流式入口，请求/响应契约不变
  streaming.py       增量、分块安全的 schema 感知 JSON 解析器（仅标准库）
  resampling.py      Decimal 精确核查核心（未改动）
vendor/              镜像内运行时依赖（离线构建，cp311 manylinux wheel）
examples/            6 个演示请求
scripts/
  run_demo.sh        跑完整演示序列
  run_local.sh       本机 uvicorn 启动（用 vendor）
  run_tests.sh       pytest
  bench_compare.py   5 万帧生成 + 原版/新版 RSS/延迟对比 + 63 项 live 核对
  bench_server.py    对比用带 analyze 起点 RSS 标记的服务启动器
tests/               98 个原有测试 + 40 个流式解码测试（共 138）
bench_data/          生成的 5 万粒子帧 frame_50k.json
bench_results/       benchmark_report.md / metrics.json 实测产物
docs/                演示实测输出
Dockerfile, docker-compose.yml, requirements*.txt
```
