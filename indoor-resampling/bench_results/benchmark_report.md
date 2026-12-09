# 原版 vs 流式新版：接收/解码峰值 RSS 与末块延迟实测报告

- 生成时间：2026-12-09T00:31:14+0000
- 机器：Linux-7.0.0-42-generic-x86_64-with-glibc2.36 (x86_64)，8 CPU，内存 15.46 GiB
- 驱动 Python：3.11.2；服务解释器：`/usr/bin/python3`
- 依赖：# Pinned runtime dependencies, pre-installed into ./vendor for offline image, # builds. Re-vendor with:, #   python -m pip install --target vendor -r requirements.txt, fastapi==0.165.2, uvicorn[standard]==0.56.0（`vendor/` 内 cp311 manylinux wheel，与 Dockerfile 的 python:3.11-slim-bookworm 运行时一致）
- 帧：`bench_data/frame_50k.json`，50000 粒子，1887421 字节，sha256 `e00e57f2cb9ca12f46be283b…`
- 测量：每轮客户端按 16384 字节分块发送；每个变体 5 次；预热 = 6 个仓内小样 + 1 次 5 万帧
- RSS 窗口：驱动进程以 ~200 µs 间隔采样 `/proc/<server_pid>/statm`，窗口起点为首个 body 块发送前，终点为服务端 `bench_server.py` 包裹的 `analyze` 入口标记（`CLOCK_MONOTONIC` 跨进程同时钟）；`RSS@analyze` 为标记时刻 `/proc/self/status VmRSS`。

## 汇总（中位数 / 最小 / 最大）

| 变体 | 窗口峰值 RSS 中位 (KB) | 窗口峰值 min/max (KB) | RSS@analyze 中位 (KB) | 末块→首字节 中位 (ms) | 末块→响应完成 中位 (ms) |
|---|---:|---:|---:|---:|---:|
| 原版（git HEAD 整帧缓冲） | **75512** | 71676 / 76552 | 68140 | 2802.3 | 2802.4 |
| 新版（流式增量解码） | **60896** | 59512 / 61932 | 60896 | 2984.0 | 2984.0 |

**RSS 判定：通过：新版窗口峰值 RSS 中位数低于原版。**

## 逐次测量

| 变体 | run | 窗口峰值 RSS (KB) | RSS@analyze (KB) | 窗口样本数 | 末块→首字节 (ms) | 末块→响应完成 (ms) | 发送耗时 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| original | 0 | 71676 | 64364 | 177 | 4025.2 | 4025.2 | 1.6 |
| original | 1 | 73640 | 66308 | 295 | 3186.5 | 3186.5 | 2.4 |
| original | 2 | 75512 | 68140 | 152 | 2462.8 | 2462.8 | 1.3 |
| original | 3 | 75540 | 68168 | 134 | 2802.3 | 2802.4 | 1.2 |
| original | 4 | 76552 | 69180 | 195 | 2442.0 | 2442.0 | 1.5 |
| new | 0 | 59576 | 59576 | 2783 | 3885.7 | 3885.7 | 26.1 |
| new | 1 | 59512 | 59508 | 2176 | 3384.8 | 3384.8 | 22.5 |
| new | 2 | 61172 | 61172 | 1951 | 2923.0 | 2923.0 | 17.0 |
| new | 3 | 60896 | 60896 | 1839 | 2928.8 | 2928.9 | 23.5 |
| new | 4 | 61932 | 61932 | 1942 | 2984.0 | 2984.0 | 12.4 |

## 关键请求核对（新版服务，63/63 通过）

| 检查 | 结果 | 明细 |
|---|---|---|
| health | PASS | {'status': 'ok'} |
| sample/1_equal_weight_no_prefix.json/whole | PASS | HTTP 200, 237 bytes |
| sample/1_equal_weight_no_prefix.json/chunk-size-1 | PASS | HTTP 200, last-chunk->first-byte 1.5 ms |
| sample/1_equal_weight_no_prefix.json/chunk-size-2 | PASS | HTTP 200, last-chunk->first-byte 1.3 ms |
| sample/1_equal_weight_no_prefix.json/chunk-size-3 | PASS | HTTP 200, last-chunk->first-byte 3.4 ms |
| sample/1_equal_weight_no_prefix.json/chunk-size-7 | PASS | HTTP 200, last-chunk->first-byte 1.9 ms |
| sample/1_equal_weight_no_prefix.json/chunk-size-64 | PASS | HTTP 200, last-chunk->first-byte 1.8 ms |
| sample/1_equal_weight_no_prefix.json/chunk-size-4096 | PASS | HTTP 200, last-chunk->first-byte 1.7 ms |
| sample/1_equal_weight_no_prefix.json/random-cuts | PASS | cuts=[38, 73, 84, 99, 168, 179, 194, 196] |
| sample/2_one_draw_reported_p0.json/whole | PASS | HTTP 200, 241 bytes |
| sample/2_one_draw_reported_p0.json/chunk-size-1 | PASS | HTTP 200, last-chunk->first-byte 1.4 ms |
| sample/2_one_draw_reported_p0.json/chunk-size-2 | PASS | HTTP 200, last-chunk->first-byte 1.4 ms |
| sample/2_one_draw_reported_p0.json/chunk-size-3 | PASS | HTTP 200, last-chunk->first-byte 1.4 ms |
| sample/2_one_draw_reported_p0.json/chunk-size-7 | PASS | HTTP 200, last-chunk->first-byte 1.6 ms |
| sample/2_one_draw_reported_p0.json/chunk-size-64 | PASS | HTTP 200, last-chunk->first-byte 2.5 ms |
| sample/2_one_draw_reported_p0.json/chunk-size-4096 | PASS | HTTP 200, last-chunk->first-byte 1.7 ms |
| sample/2_one_draw_reported_p0.json/random-cuts | PASS | cuts=[23, 84, 98, 100, 147, 152, 154, 157] |
| sample/3_one_draw_reported_p1.json/whole | PASS | HTTP 200, 241 bytes |
| sample/3_one_draw_reported_p1.json/chunk-size-1 | PASS | HTTP 200, last-chunk->first-byte 2.1 ms |
| sample/3_one_draw_reported_p1.json/chunk-size-2 | PASS | HTTP 200, last-chunk->first-byte 4.1 ms |
| sample/3_one_draw_reported_p1.json/chunk-size-3 | PASS | HTTP 200, last-chunk->first-byte 4.8 ms |
| sample/3_one_draw_reported_p1.json/chunk-size-7 | PASS | HTTP 200, last-chunk->first-byte 2.4 ms |
| sample/3_one_draw_reported_p1.json/chunk-size-64 | PASS | HTTP 200, last-chunk->first-byte 2.3 ms |
| sample/3_one_draw_reported_p1.json/chunk-size-4096 | PASS | HTTP 200, last-chunk->first-byte 2.4 ms |
| sample/3_one_draw_reported_p1.json/random-cuts | PASS | cuts=[23, 84, 98, 100, 147, 152, 154, 157] |
| sample/4_prefix_conflict.json/whole | PASS | HTTP 200, 247 bytes |
| sample/4_prefix_conflict.json/chunk-size-1 | PASS | HTTP 200, last-chunk->first-byte 2.9 ms |
| sample/4_prefix_conflict.json/chunk-size-2 | PASS | HTTP 200, last-chunk->first-byte 2.2 ms |
| sample/4_prefix_conflict.json/chunk-size-3 | PASS | HTTP 200, last-chunk->first-byte 2.3 ms |
| sample/4_prefix_conflict.json/chunk-size-7 | PASS | HTTP 200, last-chunk->first-byte 2.1 ms |
| sample/4_prefix_conflict.json/chunk-size-64 | PASS | HTTP 200, last-chunk->first-byte 2.4 ms |
| sample/4_prefix_conflict.json/chunk-size-4096 | PASS | HTTP 200, last-chunk->first-byte 2.9 ms |
| sample/4_prefix_conflict.json/random-cuts | PASS | cuts=[19, 70, 102, 104, 111, 148, 156, 167] |
| sample/5_shift_plus_1000.json/whole | PASS | HTTP 200, 265 bytes |
| sample/5_shift_plus_1000.json/chunk-size-1 | PASS | HTTP 200, last-chunk->first-byte 2.5 ms |
| sample/5_shift_plus_1000.json/chunk-size-2 | PASS | HTTP 200, last-chunk->first-byte 1.5 ms |
| sample/5_shift_plus_1000.json/chunk-size-3 | PASS | HTTP 200, last-chunk->first-byte 1.7 ms |
| sample/5_shift_plus_1000.json/chunk-size-7 | PASS | HTTP 200, last-chunk->first-byte 1.5 ms |
| sample/5_shift_plus_1000.json/chunk-size-64 | PASS | HTTP 200, last-chunk->first-byte 1.6 ms |
| sample/5_shift_plus_1000.json/chunk-size-4096 | PASS | HTTP 200, last-chunk->first-byte 1.6 ms |
| sample/5_shift_plus_1000.json/random-cuts | PASS | cuts=[25, 85, 87, 110, 136, 149, 159, 171] |
| sample/6_shift_minus_1000.json/whole | PASS | HTTP 200, 273 bytes |
| sample/6_shift_minus_1000.json/chunk-size-1 | PASS | HTTP 200, last-chunk->first-byte 1.3 ms |
| sample/6_shift_minus_1000.json/chunk-size-2 | PASS | HTTP 200, last-chunk->first-byte 1.9 ms |
| sample/6_shift_minus_1000.json/chunk-size-3 | PASS | HTTP 200, last-chunk->first-byte 2.0 ms |
| sample/6_shift_minus_1000.json/chunk-size-7 | PASS | HTTP 200, last-chunk->first-byte 2.4 ms |
| sample/6_shift_minus_1000.json/chunk-size-64 | PASS | HTTP 200, last-chunk->first-byte 2.1 ms |
| sample/6_shift_minus_1000.json/chunk-size-4096 | PASS | HTTP 200, last-chunk->first-byte 2.2 ms |
| sample/6_shift_minus_1000.json/random-cuts | PASS | cuts=[13, 44, 71, 104, 132, 158, 162, 177] |
| tricky/whole | PASS | HTTP 200 |
| tricky/splits-inside-utf8-and-number | PASS | 24 cuts, HTTP 200 |
| field-order/reordered | PASS | HTTP 200 |
| trailing/second-object-422 | PASS | HTTP 422, detail={'detail': 'invalid JSON request at byte 238: unexpected trailing content after the top-level JSON object (only whitespace is allowed)'} |
| trailing/second-number-422 | PASS | HTTP 422, detail={'detail': 'invalid JSON request at byte 239: unexpected trailing content after the top-level JSON object (only whitespace is allowed)'} |
| trailing/second-string-422 | PASS | HTTP 422, detail={'detail': 'invalid JSON request at byte 239: unexpected trailing content after the top-level JSON object (only whitespace is allowed)'} |
| trailing/second-literal-422 | PASS | HTTP 422, detail={'detail': 'invalid JSON request at byte 239: unexpected trailing content after the top-level JSON object (only whitespace is allowed)'} |
| trailing/whitespace-only-200 | PASS | HTTP 200 |
| early-syntax/422-while-uploading | PASS | HTTP 422 in 1 ms before the rest was sent; body=b'{"detail":"invalid JSON request at byte 2: expected an object key string or \'}\'"}' |
| large-50k/chunked-equivalence | PASS | 1887421 bytes, HTTP 200 |
| concurrency/small-frame-during-big-pause | PASS | small sample-2 HTTP 200 in 3 ms (conditional miss=1.0) |
| concurrency/big-frame-after-terminator | PASS | big HTTP 200, last-chunk->response 0 ms |
| reconnect/retransmit-attempt-1 | PASS | HTTP 200 |
| reconnect/retransmit-attempt-2 | PASS | HTTP 200 |

## 复现

```bash
cd indoor-resampling
python3 scripts/bench_compare.py gen-frame
python3 scripts/bench_compare.py compare --runs 5
# 或对 Docker Compose 启动的服务只跑行为核对：
docker compose up --build -d
python3 scripts/bench_compare.py verify --url http://127.0.0.1:8000
```

> 注：本沙箱无 Docker 守护进程且无 root/用户命名空间权限，RSS 对比由同一 Python 3.11 与 `vendor/` 中与镜像相同的 cp311 wheel 直接启动两个变体完成；Docker Compose 构建路径见 README。
