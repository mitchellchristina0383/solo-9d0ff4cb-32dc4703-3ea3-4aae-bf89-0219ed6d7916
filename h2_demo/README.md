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
* **单路写盘故障处理**：任一路 `open/write/flush/fsync` 报错（真实磁盘错误或
  网页故障注入）时，出错路**当场标为失败**，关闭句柄并删除本次写出的同名
  残件；该路待写、在途及随后收到的正文全部丢弃，并把这些字节占用的
  流窗口与连接窗口额度通过 WINDOW_UPDATE 归还。writer 循环按流隔离异常，
  不会被一路故障打死——另一路在**同一条 HTTP/2 连接**上收完并通过
  sha256 校验，健康检查也从这条连接正常返回；两路已收未写文件正文合计
  始终 ≤ 64 KiB。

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

## 写盘报错的故障处理（本次修复）

### 修复前的故障现象（已在本沙箱复现）

让 `/file/1` 的写盘真实失败（例如把 `downloads/sample1.bin` 预建成同名目录，
`open("wb")` 抛 `IsADirectoryError`；或任何 `write/fsync` 错误）后，旧代码：

1. `_drain()` 里的写盘异常没有被捕获，直接穿透 `_writer_loop()`，**唯一的
   写盘协程任务被异常打死**（实测 `writer_task.exception() = IsADirectoryError`）；
2. 出错流的 `status` 永远停在 `running`，页面一直显示"下载中"，`error` 为空；
3. writer 按 `streams` 顺序先处理出错流，异常后排在后面的另一路**再也不会被
   drain**，接收量卡在流控窗口上限（实测两路都停在 24576 B、`written=0`）；
4. 本次写出的同名部分文件残件留在下载目录；
5. 出错路已收未写的字节从未 `acknowledge_received_data`，窗口额度不归还，
   服务端在该流（以及共享连接窗口）上阻塞。

### 修复后的处理链路（`app/engine.py`）

* `Stream` 增加 `index`、`discarded`（失败后丢弃的正文字节）、
  `written_chunks`；`pending = received - written - discarded`，失败流的
  待写立即归零，64 KiB 合计口径不受残量影响。
* `_drain()` 的写盘段整体 `try/except`，任何 `OSError`（含故障注入抛出的
  模拟错误）都交给新的 `_fail_stream(st, exc)`；`_writer_loop()` 另外对
  每个流包了一层兜底 `try/except`，**单流故障绝不可能杀死 writer**。
* `_fail_stream()` 在引擎事件循环上一次性完成：
  1. 立即置 `status="error"`、写入中文错误原因、`paused=False`、记录完成时间；
  2. 关闭文件句柄，`os.remove(download_dir/<name>)` 清掉**本次**写出的同名
     残件（文件不存在视为正常；若路径是外部预置目录等无法删除的情况，只记
     日志、不递归删除非本次写出的东西）；
  3. 以 `received - written`（覆盖队列里的块和抛出时已 `popleft` 的在途块）
     调用一次 `conn.acknowledge_received_data(n, sid)`——h2 会同时生成
     流 #sid 与流 #0（连接）的 WINDOW_UPDATE，把这些字节占用的额度全部归还；
     清空该流队列并把字节计入 `discarded`；
  4. `await self._flush()` 把 WINDOW_UPDATE 立即发出，并写事件日志。
* `_dispatch()` 收到 `status=="error"` 文件流的后续 DATA 时，**不再入队**，
  直接计入 `received/discarded` 并逐帧 `acknowledge_received_data` 归还窗口；
  服务端因此能把该流剩余正文快速推完（实测失败流最终 `received=131072`），
  而这些字节从不进入"已收未写"统计。
* `set_paused()` 对已 `error` 的流直接忽略，避免暂停/恢复操作覆盖失败态。
* 快照始终返回两张文件卡（开始前为 `idle` 占位），并新增 `fault_armed`、
  `discarded`、`ended` 字段；`pending_file_bytes` 用新的 `pending` 口径。

### 网页故障注入（演练入口）

健康磁盘上无法自然产生写盘错误，因此控制台内置了**一次性故障注入**（仅演练
用，不影响正常下载路径）：

* 顶部按钮 **「🧪 单路写盘故障演练（sample1）」**：等价于
  `重置 → POST /api/fault/0 {armed:true} → POST /api/start`，一键复现
  "单路报错 + 另一路正常"；
* 每张文件卡片上有 **「注入写盘故障 / 取消故障注入」** 按钮
  （`POST /api/fault/<0|1>`，body `{"armed": true|false}`），可在开始前或
  下载途中武装；故障在该流**第二次写盘**时触发——第一个 8 KiB 块已真实
  `write+flush+fsync`，因此盘上会留下一个 8192 B 的同名部分文件，正好被
  失败处理删除（测试用 `os.remove` 间谍实测删除时大小为 8192 B）；
* 故障一次性触发后自动解除武装；`重置演练` 经 `_init()` 清空武装集合与全部
  计数。
* 顺带修复了页面健康检查按钮的一个既有渲染 bug：`/api/health` 返回
  `{result, state}` 包装，旧 JS 把包装对象直接交给 `render()`，会在
  `s.files.forEach` 处抛错，导致点击后健康结果不刷新；现在正确渲染
  `j.state` 并单独显示 `result.body`。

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
3. **🧪 单路写盘故障演练（sample1）**：一键执行"重置→武装 sample1 写盘故障
   →开始"，观察出错卡立即变红（错误原因、已丢弃字节、残件删除日志），
   sample2 在原连接上收完且 sha256 一致；也可在卡片上单独点
   **注入写盘故障 / 取消故障注入** 选择任一路；
4. **② 发送健康检查**：下载途中（含暂停期间、单路故障之后）新开流请求
   `/healthz`，结果直接显示在指标卡；
5. **收包模式：连续/分步** 切换；分步模式下点 **收一步** 精确放行一次读包；
6. 页面每 500 ms 刷新：各流进度、待写字节、**已丢弃（故障正文）字节**、
   待写峰值、64 KiB 不变量状态、事件日志；
7. **重置演练**：关连接、删下载文件、清除故障武装与计数。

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

故障处理专项（本次新增）：

```bash
python tests/verify_fault.py http://127.0.0.1:8000 \
    "$PWD/samples" "$PWD/downloads"
```

覆盖（全部走网页所用的同一个 Flask JSON API）：
页面含故障控件 → 开始前武装 → 一键序列（重置/武装/开始）→ 出错路
0.01 s 级当场 `error` 且原因含写盘错误 → 一次性解除武装 → 失败流
`pending=0、discarded>0`、随后收到的正文被丢弃式收满 128 KiB →
同名残件已删除 → 另一路在原连接收满并 sha256 一致、落盘字节一致 →
连接保持、无 64 KiB 违反、峰值 ≤ 64 KiB → 故障后健康检查从同连接返回
`{"status":"ok"}` → 重置后无故障正常双路下载全部校验通过 → 健康检查正常。

另有一个 jsdom 页面驱动脚本（沙箱内临时使用，不在仓库中）加载真实
`templates/index.html`，把 `fetch` 桥接到运行中的 Flask，实际点击
「🧪 单路写盘故障演练」、卡片级「注入写盘故障」、健康检查、重置、
「① 开始双路下载」，断言 DOM 徽标/进度/丢弃计数/日志/健康结果，
本轮 19/19 通过。

### 本机实测结果（2026-12-01，本沙箱 Python 3.11 + h2 4.4.1 + Flask 3.1.3 + gunicorn 23）

* `tests/verify_fault.py`（gunicorn 单 worker gthread + `app.h2_server`
  本地双进程布局，与容器 entrypoint 相同的启动方式）：**28/28 全部通过 ✔**。
  关键观测：出错路在发起后约 0.01 s 即 `error`；故障时刻日志
  `丢弃待写/在途正文 16384 B 并归还连接与流窗口额度；已删除本次写出的
  同名残件 sample1.bin`；失败流最终 `received=131072 / written=8192 /
  discarded=122880 / pending=0`；`os.remove` 间谍实测被删残件大小为
  **8192 B**（首个 fsync 块）；另一路 `131072/131072 sha_ok=true`；
  健康流 `#5 → {"status":"ok"}`；`violations=[]`，引擎记录峰值 24576 B。
* 真实 OS 写错误路径（把下载目录里的 `sample1.bin` 预建成同名目录，
  `open("wb")` 抛 `IsADirectoryError`；以及只读目录触发
  `PermissionError`）：修复前 writer 任务异常死亡、两路停在 24576 B、
  出错路永远 `running`（已用脚本复现并留存输出）；修复后出错路立即
  `error`、writer/reader 任务存活、另一路完成且 sha 一致、健康检查正常。
* jsdom 驱动真实网页：**19/19 通过**（一键故障演练、卡片级注入、
  故障后健康检查渲染、重置后正常双路、sha 一致、不变量提示均符合预期）。
* `tests/verify_drill.py` 回归：34 项中 33 项通过；唯一失败项
  「stream0 暂停后已收未写正文保留在内存（`pending_frozen > 0`）」是
  **既有测试时序竞态**：本沙箱 /tmp 为 overlay、每 8 KiB 写+fsync 仅约
  0.74 ms，测试在 start 后固定 sleep 50 ms 再暂停，暂停到达时该路已
  128 KiB 全部写完（快照 `131072 -> 131072, pending=0`）。用 git HEAD
  的**未修改原始代码**在独立端口（8001/9001）跑同一脚本，得到完全相同的
  1 项失败，证明与本次修复无关；该套件中确定性的分步暂停断言
  （`w0=73728 < w1=131072`）及其余暂停/健康/恢复/分步/校验/峰值检查
  全部通过。在磁盘更慢或调度更紧的 Docker 主机上，原套件按作者记录
  可全部通过。

```
[PASS] 双路下载在同一条 h2 连接上发起
[PASS] stream0 暂停后接收量被流控冻结（持续 1.2s 无新增 DATA）
[PASS] stream0 暂停期间 stream1 照常收完（131072/131072 B，sha256 一致）
[PASS] 暂停期间健康检查正常返回  -> {"status":"ok"}
[PASS] 两路均暂停时健康检查仍正常返回（连接窗口预留）
[PASS] 恢复后两份文件均写盘完成，sha256 均与样例一致
[PASS] sample1.bin / sample2.bin 与样例逐字节一致
[PASS] 分步模式可逐步推进收包（steps=9）
[PASS] 分步+暂停：stream0 停止写盘且 stream1 继续（w0=73728 w1=131072）
[PASS] 待写正文峰值未超 64 KiB（实测峰值 32768 B）
```

### 更早的本机实测结果（原作者记录，两次运行均全部通过）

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
│   ├── __init__.py        # Flask 应用与控制 API（含 /api/fault/<i>）
│   ├── engine.py          # h2 客户端引擎：流控背压、暂停/恢复、分步、健康检查、写盘故障隔离与窗口归还
│   ├── h2_server.py       # h2c 服务端：/file/1 /file/2 /healthz
│   └── templates/index.html
├── scripts/
│   ├── entrypoint.sh      # 容器入口
│   ├── run_local.sh       # 无 Docker 本地运行
│   └── make_samples.py    # 生成两份确定性 128 KiB 样例
├── tests/
│   ├── verify_drill.py  # 暂停/恢复/分步/背压端到端验证
│   └── verify_fault.py  # 写盘故障处理专项验证（单路报错 + 另一路正常）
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
* **故障注入是演练夹具，不是生产故障机制**：`/api/fault/<i>` 只在引擎内
  抛出一次性 `OSError`，用于在健康磁盘上稳定复现写盘失败路径；真实
  `open/write/fsync` 异常走的是同一个 `_fail_stream()` 处理链路（已用同名
  目录 `IsADirectoryError`、只读目录 `PermissionError` 两种真实 OS 错误
  验证）。容器内以 root 运行时 `chmod` 类磁盘只读模拟不生效，因此网页演练
  统一使用内置注入；要在 Docker 里演练真实权限错误，可把下载卷挂为只读或
  在卷内预置同名目录。
* **本沙箱无 Docker 守护进程**（无 `docker`/`podman` 二进制、
  `/var/run/docker.sock` 不存在、非 root 且 user namespace 被禁、
  `registry-1.docker.io` 不可达、静态 Docker/Compose 二进制下载被网络重置），
  因此本轮**无法字面执行 `docker compose up`**。已做的等价验证：按
  `scripts/entrypoint.sh` 的同款布局启动 `python -m app.h2_server`（9000）
  + `gunicorn --workers 1 --worker-class gthread --threads 8 app:app`
  （8000），跑通 `verify_fault.py`（28/28）、`verify_drill.py`（33/34，
  唯一失败为快速磁盘上的既有暂停时序竞态，HEAD 原始代码同样失败）与
  jsdom 驱动的真实页面点击（19/19）；`docker-compose.yml` 经 PyYAML
  解析校验通过，内容与归档一致未改动。在有 Docker 的机器上执行
  `cd h2_demo && docker compose up --build` 后打开 http://localhost:8000，
  即可按上文「页面操作」试跑单路报错与两路正常下载。
* **已知测试时序敏感点**：`verify_drill.py` 第一段在 start 后固定等 50 ms
  再暂停；在 fsync 极快的盘（如本沙箱 overlay，约 0.74 ms/8 KiB）上，
  暂停可能晚于整路完成，导致 `pending_frozen > 0` 断言失败（接收量冻结、
  恢复后校验等其余断言仍通过）。慢盘/Docker 卷或有负载的机器上通常稳定
  通过；故障专项 `verify_fault.py` 不依赖该时序。
* 健康检查超时按 5 s 处理；当前样例为本地回环，始终毫秒级返回。
