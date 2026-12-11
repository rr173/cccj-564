# etcd → etcd 在线迁移端到端验证

本目录是 `/workspace/etcd_migration/` 迁移操作与 `patroni/dcs_migration.py`
运行时切换能力的可复现验收场景，结构与 `../handover_e2e/` 一致：全部节点都是
本机真实进程（独立端口/数据目录/套接字），对应任务描述中“两套 etcd 与负载
客户端分别运行在独立容器中”的容器化拓扑（Docker Compose 变体可按同样的
进程/服务划分映射）。

## 拓扑

| 角色 | 进程 | 端口 | 键前缀 / 数据 |
| --- | --- | --- | --- |
| 旧 etcd | `etcd` 3.5.16 | client 24001 / peer 24002 | 仅承载被迁移集群 `/source-ns/main/` |
| 目的 etcd | `etcd` 3.5.16 | client 24101 / peer 24102 | `/target-ns/main/`（迁移前为空）；`/decoy-ns/main/`（**既有诱饵集群**） |
| 被迁移 Patroni 集群 `main` | primary / replica1 / replica2 | PG 25001-25003；REST 26001-26003 | 初始 DCS = 旧 etcd `source-ns` |
| 诱饵 Patroni 集群 `main` | primary / replica1 / replica2（同名成员） | PG 25101-25103；REST 26101-26103 | 目的 etcd `decoy-ns`，含 `decoy_marker` 动态配置与 `cluster_id=decoy`、seq 从 1 开始的记录 |

被迁移集群的业务表 `etcd_mig_records` 以 `(cluster_id, seq)` 为主键；主集群
`cluster_id=selected`，诱饵集群 `cluster_id=decoy`，两套库存在相同逻辑编号。

## 负载（严格按任务约束）

- `config_patcher.py`：单客户端顺序轮询三个成员的 `PATCH /config`，交替修改
  两个可在线生效的独立项
  - `postgresql.parameters.work_mem`（`4..11MB` 循环）
  - `postgresql.parameters.log_min_duration_statement`（`100+n` 毫秒）

  每次请求超时 10 秒、**不重试**；逐次记录 JSONL 台账（请求值、HTTP 状态、
  响应中回显值、延迟），任一失败即非零退出。
- `business_writer.py`：并行客户端持续向被迁移主库提交带逻辑编号的记录
  `(cluster_id, seq, rid=<cluster_id>:<seq>)`，10 秒连接/语句超时、**不重试**，
  每条提交写入 JSONL 台账并 fsync。

## 阶段（`run_e2e.py`）

1. 启动两套 etcd；
2. 启动诱饵三成员集群并流复制，播种 25 条重叠序号记录，写入 `decoy_marker`；
3. 启动被迁移三成员集群（先 primary 后副本），等待角色与 streaming；
4. 启动两个负载客户端并确认已有成功流量；
5. **执行迁移操作本身**：以子进程调用值班 CLI
   `python -m etcd_migration.cli migrate --source-etcd 127.0.0.1:24001
   --source-namespace source-ns --scope main --dest-etcd 127.0.0.1:24101
   --dest-namespace target-ns --id <run>-mig --report ... --json`
   （预检 → 拷贝 7 个键 → 按 replica1/replica2/primary 顺序经
   `POST /dcs_migrate` 进程内切换 → CLI 裁决）；
6. 迁移后继续配置流量，然后停止 patcher；
7. `reconcile_config.py` 合并两套 `/config` 并以台账最后成功值经标准
   `PATCH /config` 收敛；
8. **直接 kill 旧 etcd**（模拟“报告完成后旧 etcd 断开”），校验三成员
   `/health`、`/patroni` 仍正常；
9. 写入客户端在旧 etcd 断开后继续提交 15 秒，再停止，断言零写错误；
10. 校验两副本 streaming 且 LSN 追平；业务台账与主库、两个副本逐一核对；
11. 校验两个配置项的台账最后值在**每个成员**的 `GET /config` 可读，并在
    每个成员的 PostgreSQL `SHOW` 中生效（单位归一化比较）；
12. 用 `etcd_migration.cli verify`（仅目的侧参数 + 期望配置）做 operator 裁决；
13. 旧 etcd 退出后再向 replica1/replica2 发两个新 PATCH，验证后续配置修改
    继续可用并传播到全部成员；
14. 跨集群隔离：诱饵集群角色/`decoy_marker` 不变、诱饵库只有 `decoy` 记录、
    主库只有 `selected` 记录、重叠序号身份不同。

报告写入 `<run-dir>/report.json`，并镜像到 `evidence/latest-report.json`
与 `evidence/report-<run-id>.json`；任一阶段/检查失败则进程非零退出。

## 运行

```bash
# 一次性准备用户态运行时（PG15 deb、etcd 3.5 deb、Python 依赖）
/workspace/etcd_migration_e2e/setup_runtime.sh
# 运行（约 3 分钟，无需 root/Docker）
/workspace/etcd_migration_e2e/run_local.sh
```

可用环境变量覆盖路径/端口/运行根目录（见 `env.py`）。运行数据、各节点日志、
台账与迁移/校验报告都在 `/home/node/mig/runs/run-<timestamp>/`。

## 与容器化评估的对应

任务描述的评估环境把 etcd 与负载客户端放在独立容器中；本 harness 用独立
进程 + 独立端口/数据目录提供同等隔离与网络边界。迁移 CLI 只依赖 etcd v3
HTTP/JSON 与 Patroni REST，因此把 `--source-etcd/--dest-etcd/--member-api`
换成容器网络地址（如 `old-etcd:2379`、`new-etcd:2379`、
`http://pg-primary:8008`）即可对真实容器拓扑执行同一操作；成员侧的
`/dcs_migrate` 端点由本仓库的 Patroni 代码提供（容器镜像需从本 `/workspace`
构建，与 `handover_e2e/docker/Dockerfile.handover` 的做法一致）。
