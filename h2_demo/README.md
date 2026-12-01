# 慢盘背压演练 · HTTP/2 单连接多路复用

## 场景

一块慢盘拖住了其中一份下载。值班员需要确认：**同一条 HTTP/2 连接上的其他响应
（另一份下载、健康检查）仍然能正常收完**，同时内存里"已收未写"的文件正文不能
无限制堆积。

本项目用 Flask 做演练控制台、用 Python `h2` 库实现 HTTP/2（h2c，prior knowledge）
客户端与服务端：

* 一条 HTTP/2 连接上并发下载两份各 **128 KiB** 的样例文件；
* 网页可分步收包，可单独暂停/恢复任一份文件的**写盘**；
* 下载途中随时可发健康检查（同连接上的新流）；
* 暂停期间，另一份下载与健康响应照常收完；
* 已收未写的**文件正文合计始终 ≤ 64 KiB**（运行期强校验，违反即记录并在页面标红）；
* 恢复写盘后，落盘文件与样例 **sha256 逐字节一致**；
* 页面显示每个流的状态/接收/写盘/待写进度，以及待写正文峰值。

## 架构

```
浏览器 (HTTP/1.1, 轮询 JSON)
   │  http://localhost:8000
   ▼
Flask 控制台 (gunicorn, 单 worker)
   │  app/engine.py：后台线程里的 asyncio + h2 客户端
   │  一条 h2c 连接（流 #1、#3 下载；#5、#7… 健康检查）
   ▼  h2c prior knowledge, TCP 9000
h2 服务端 (app/h2_server.py，asyncio + h2)
   ├─ /file/1  -> /data/samples/sample1.bin (128 KiB，8 KiB/帧)
   ├─ /file/2  -> /data/samples/sample2.bin
   └─ /healthz -> {"status":"ok"}
```

浏览器自身无法对 h2c 暴露逐流流控/暂停语义，因此浏览器只操作 Flask 控制 API，
真正的 HTTP/2 流量由 `engine.py` 发起，全部流复用同一条连接。

## 64 KiB 上限是怎么保证的

1. 客户端 SETTINGS 把**每流初始窗口**设为 28672 B（28 KiB），连接窗口保持
   h2 默认 65535 B。两条文件流在途文件正文理论上限 28672×2 = 57344 B，
   始终 < 64 KiB，并给健康响应预留至少 8191 B 连接窗口。
2. 关闭 h2 的自动流控（`auto_flow_control = False`）。DATA 帧到达后先进入每流
   内存队列（"已收未写"），**只有在数据 `write + fsync` 落盘之后**才调用
   `acknowledge_received_data()` 发 WINDOW_UPDATE。
3. 暂停某份写盘 → 该流不再归还窗口 → 服务端在该流上阻塞等待窗口；连接上的
   其他流不受影响。健康流响应极小且立即归还窗口，保证随时可收。
4. 每收到一个 DATA 帧都重新计算"文件流待写合计"，超 64 KiB 即记入
   `violations` 并在页面标红；同时持续记录观测峰值。

实测峰值约 32–49 KiB（受暂停时机与在途帧影响），全程无违反。

## 用 Docker Compose 启动（推荐）

```bash
cd h2_demo
docker compose up --build
# 浏览器打开 http://localhost:8000
```

容器内入口 `scripts/entrypoint.sh` 会先生成两份确定性 128 KiB 样例，
再启动 h2 服务端（9000，仅容器内）和 gunicorn + Flask（8000，对外暴露）。
样例与下载文件位于命名卷 `h2-data`（挂载到 `/data`）。

### 页面操作

1. **① 开始双路下载**：同一条 h2 连接发起流 #1、#3；
2. 任一文件卡片上点 **暂停写盘 / 恢复写盘**；
3. **② 发送健康检查**：下载途中（含暂停期间）新开流请求 `/healthz`；
4. **收包模式：连续/分步** 切换；分步模式下点 **收一步** 精确放行一次读包；
5. 页面每 500 ms 刷新：各流进度、待写字节、待写峰值、64 KiB 不变量状态、事件日志；
6. **重置演练**：关连接、删下载文件、计数清零。

## 不用 Docker 的本地运行

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
scripts/run_local.sh .venv/bin/python     # 监听 :8000（Flask）与 :9000（h2）
```

## 自动化验证

```bash
python tests/verify_drill.py http://127.0.0.1:8000 \
    "$PWD/samples" "$PWD/downloads"
```

覆盖：单连接双路下载、暂停后接收量被流控冻结、暂停期间另一路收完、
暂停/双暂停下健康检查正常、恢复后 sha256 逐字节一致、分步收包、
64 KiB 不变量全程校验与峰值统计。

### 本机实测结果（两次运行均全部通过）

```
[PASS] 双路下载在同一条 h2 连接上发起
[PASS] stream0 暂停后接收量被流控冻结（持续 1.2s 无新增 DATA）
[PASS] stream0 暂停期间 stream1 照常收完（131072/131072 B，sha256 一致）
[PASS] 暂停期间健康检查正常返回  -> {"status":"ok"}
[PASS] 两路均暂停时健康检查仍正常返回（连接窗口预留）
[PASS] 恢复后两份文件均写盘完成，sha256 均与样例一致
[PASS] sample1.bin / sample2.bin 与样例逐字节一致
[PASS] 分步模式可逐步推进收包
[PASS] 待写正文峰值未超 64 KiB（实测峰值 32768–49152 B）
全部通过 ✔
```

极限立即暂停测试：暂停瞬间接收量被硬顶在 40960 B（28 KiB 窗口 + 暂停前
在途帧），之后不再增长，恢复后完整落盘且校验一致。

## 目录

```
h2_demo/
├── app/
│   ├── __init__.py        # Flask 应用与控制 API
│   ├── engine.py          # h2 客户端引擎：流控背压、暂停/恢复、分步、健康检查
│   ├── h2_server.py       # h2c 服务端：/file/1 /file/2 /healthz
│   └── templates/index.html
├── scripts/
│   ├── entrypoint.sh      # 容器入口
│   ├── run_local.sh       # 无 Docker 本地运行
│   └── make_samples.py    # 生成两份确定性 128 KiB 样例
├── tests/verify_drill.py  # 端到端验证
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 设计说明与未完成项

* **明文 h2c，无 TLS**：本地演练用 prior-knowledge 明文 HTTP/2，无需证书；
  浏览器不能直接讲 h2c，所以由 Python 引擎代讲，这是本架构的固有边界，
  不是缺陷。若要浏览器直连，需要再加 ALPN/h2 over TLS 的网关。
* **单 worker 是有意为之**：`H2Engine` 存活在 gunicorn worker 进程内的
  后台线程中，多 worker 会产生多条独立连接，违背"一条连接"的演练前提。
* **慢盘模拟方式**：每个 8 KiB 数据块落盘都 `fsync`，写盘延迟真实可见，
  便于观察待写缓冲；没有引入人工 sleep。
* **本沙箱无 Docker 守护进程**，无法实际执行 `docker compose up`；
  Compose/Dockerfile 已做静态与配置校验，并用等价的本地双进程布局
  （h2 服务端 + gunicorn/Flask，含 gunicorn 启动冒烟）完成全部功能验证。
  在有 Docker 的机器上可直接按上文启动。
* 健康检查超时按 5 s 处理；当前样例为本地回环，始终毫秒级返回。
