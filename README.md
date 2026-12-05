# A2A Retry Idempotency Lab

A2A 消息重试、并发执行、进程崩溃与业务幂等占位的独立实验记录。对应文章《A2A 消息重试的幂等边界与副作用重复执行测量》。

## 适用范围

- Windows 10 22H2，Python 3.12.10。
- `a2a-sdk 1.4.0`。
- 服务端显式使用 `LegacyRequestHandler` 与 `InMemoryTaskStore`。
- 同版本导出为 `DefaultRequestHandler` 的 `DefaultRequestHandlerV2` 未覆盖，不能把这里的现象直接外推到 V2、持久化任务存储或其他 A2A 实现。
- 执行器只写本地追加式 JSONL 账本，不调用模型，也不代表外部业务系统的事务实现。
- 网关中的 `owner` 来自未认证的 `X-Caller-Id`，仅用于实验分组。

## 目录

- `server.py`：A2A 服务、任务状态控制、账本与故障注入。
- `client.py`：JSON-RPC `SendMessage` / `GetTask` 客户端及响应解析。
- `run_matrix.py`：200 次主矩阵。
- `guard_gateway.py`：消息摘要、响应重放、在途等待、TTL 与 SQLite 业务原子占位。
- `failure_matrix.py`：记账前后崩溃对照，各 5 次。
- `concurrent_business.py`：不同 `messageId` 的业务键并发实验。
- `legacy_business_gateway.py`：先查缓存、后写缓存的竞态对照网关。
- `boundary_lab.py`、`recovery_lab.py`、`persistence_lab.py`：ListTasks、历史裁剪、TTL、网关重启和任务恢复单点实验。
- `terminal_evidence.py`：同键异载荷与崩溃恢复的终端取证输出。
- `validate_data.py`：正式数据的 145 项一致性断言。
- `data/`：正式矩阵、汇总和关键单点实验结果。
- `logs/`：正文样本对应的执行事件、账本及一次重新抓取的 `NoTaskQueue` 异常栈。

原始记录只包含本地地址、随机实验 ID、任务 ID、消息 ID、进程号和时间，不含 GitHub 令牌或账号凭据。

## 安装

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

也可以不创建虚拟环境，直接使用已安装上述依赖的 Python 3.12。

## 校验已有数据

```powershell
python validate_data.py
```

预期输出：

```json
{
  "checks": 145,
  "passed": 145,
  "failed": 0,
  "failures": []
}
```

这些断言检查样本数量、同键重试载荷、账本数量、崩溃前后计数和业务并发结果，不是通用单元测试套件。

## 复现主矩阵

先启动服务：

```powershell
python server.py --port 9201 --task-mode
```

在另一个终端执行：

```powershell
python run_matrix.py --endpoint http://127.0.0.1:9201/a2a --port 9201 --n 20 --output matrix-main-rerun.jsonl
python analyze.py matrix-main-rerun.jsonl
```

每次试验按 `run_id` 筛选账本。重复复现时请使用新的输出文件名，避免覆盖 `data/matrix-main-exact.jsonl` 正式记录。

## 复现消息护栏

保持 9201 上游服务运行，启动网关：

```powershell
python guard_gateway.py --port 9202 --upstream http://127.0.0.1:9201/a2a --db guard-main.sqlite3
```

另一个终端执行：

```powershell
python run_matrix.py --endpoint http://127.0.0.1:9202/a2a --port 9201 --n 20 --output matrix-guard-rerun.jsonl
python analyze.py matrix-guard-rerun.jsonl
```

业务原子占位使用独立数据库启动：

```powershell
python guard_gateway.py --port 9202 --upstream http://127.0.0.1:9201/a2a --db guard-business-atomic.sqlite3 --business-atomic
```

然后运行：

```powershell
python concurrent_business.py --endpoint http://127.0.0.1:9202/a2a --n 10 --output matrix-business-atomic-rerun.jsonl
```

旧版“先查后写”竞态对照：

```powershell
python legacy_business_gateway.py --port 9215 --upstream http://127.0.0.1:9201/a2a
python concurrent_business.py --endpoint http://127.0.0.1:9215/a2a --n 10 --output matrix-business-legacy-rerun.jsonl
```

旧版网关在缓存检查后人为等待 400 ms，用于放大并记录两个请求都通过检查的交错；该延迟不代表正常网关性能。

## 复现崩溃对照

`failure_matrix.py` 会自行启动、停止独立端口上的服务：

```powershell
python failure_matrix.py --n 5 --port 9214 --output matrix-failure-rerun.jsonl
```

`before_effect` 以退出码 81 结束，`after_effect` 以退出码 82 结束。重启时通过 `A2A_DISABLE_FAULTS=1` 禁用第二次请求的故障退出。

## 恢复与终端样本

```powershell
python recovery_lab.py lost --endpoint http://127.0.0.1:9201/a2a
python boundary_lab.py ttl --endpoint http://127.0.0.1:9202/a2a --wait 2.5
python boundary_lab.py history --endpoint http://127.0.0.1:9201/a2a
python terminal_evidence.py conflict
```

`persistence_lab.py`、`guard_restart_probe.py` 和崩溃恢复脚本涉及手动重启对应服务，运行前请阅读脚本中的端口与状态文件约定。

## 主要计数

- 主矩阵：10 个场景，每场景 20 次，共 200 次。
- 消息护栏矩阵：10 个场景，每场景 20 次，共 200 次。
- 崩溃对照：记账前、记账后各 5 次。
- 旧版业务竞态：10 组，每组 2 个并发请求。
- 原子业务占位：10 组，每组 2 个并发请求。

网关和恢复脚本用于测量语义边界，不是可直接部署的高可用组件。多副本互斥、外部业务系统事务、完整客户端恢复状态机和 `DefaultRequestHandlerV2` 均未在本仓库中验证。
