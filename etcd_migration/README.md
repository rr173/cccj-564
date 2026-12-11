# Patroni 在线 etcd 迁移操作（etcd → 独立 etcd）

本目录提供把一套正在服务的 Patroni（etcd3 DCS）集群从旧 etcd 在线迁移到
另一套独立 etcd（可指定命名空间）的完整操作：

- `etcd_v3.py` —— 纯标准库的 etcd v3 HTTP/JSON 客户端（KV range/put、lease）。
- `migrator.py` —— 迁移编排库：预检、键空间拷贝、逐成员运行时切换、完成裁决。
- `cli.py` —— 值班人员使用的命令行：`migrate` / `status` / `verify`。
- `patroni/dcs_migration.py`（位于 Patroni 包内）—— 成员进程内的 DCS 后端
  运行时切换管理器，配合 `POST /dcs_migrate`、`GET /dcs_status` REST 端点
  （`patroni/api.py`、`patroni/__main__.py` 已接线）。

端到端验证（两套 etcd、同构诱饵集群、严格 PATCH/写入负载、跨命名空间隔离）
见 `../etcd_migration_e2e/`。

## 为什么不能“改配置 + reload”

Patroni 的 DCS 客户端在进程启动时由 `patroni.dcs.get_dcs(config)` 构造一次
（`patroni/__main__.py` 的 `Patroni.__init__`）。`POST /reload` / SIGHUP 只会
重新读取 YAML 并刷新重试/TTL 等参数（`Patroni.reload_config` →
`dcs.reload_config`），**不会用新的 `etcd3.hosts` 重建 etcd 客户端**。因此把
成员配置里的 etcd3 地址改成新 etcd 再在线重载后，运行中的成员仍在旧 etcd
上读写集群状态。重启 Patroni 进程虽然会让它读到新配置，但本版本在收到
SIGTERM 时会按关闭流程停止 PostgreSQL（见 `patroni/ha.py` 的 `Ha.shutdown`
与 `ShutdownGuard`），REST API 也会短暂不可用——无法满足迁移窗口内
`PATCH /config` 与主库写入全部在 10 秒超时内成功、无需调用方重发的要求。

本操作采用“**先搬迁数据，再在每个 Patroni 进程内原子切换 DCS 客户端**”的
方式：不重启 Patroni、不重启 PostgreSQL、不改变主从角色，REST 端口全程可用。

## 迁移协议

设当前集群 scope 为 `<scope>`，旧命名空间 `<old-ns>`，目的 etcd 与命名空间
`<new-etcd>`、`<new-ns>`（目的命名空间内尚无该集群；另一命名空间可以存在
同名 scope/同名成员的诱饵集群）。Patroni 的 etcd 键前缀为
`/<namespace>/<scope>/`（路径归一化与 `AbstractDCS._base_path` 一致）。

1. **预检**：连接两套 etcd；列举旧前缀全部键（`initialize` 集群身份、
   `leader`、`members/<name>`、`config`、`history`、`failsafe`、`sync` 等）；
   从旧 DCS 成员记录的 `api_url`（或显式 `--member-api`）发现成员 REST API；
   确认恰好一个 primary；确认目的前缀下没有 `initialize`（防止覆盖）。
2. **键空间拷贝**：把旧前缀下每个键按相对路径写到目的前缀
   `/<new-ns>/<scope>/...`，**只拷贝值，不携带 lease**（lease ID 是 etcd
   集群本地概念）。拷贝后逐键比对值。`leader` 与 `members/*` 复制后是持久键，
   成员切换后会用新 lease 重新注册/续约。
3. **逐成员运行时切换**（先副本、后原主库）：对每个成员调用
   `POST /dcs_migrate`，请求体给出目的 `hosts`、`namespace`、`scope`、
   幂等 `id` 与 `persist_config=true`。成员侧 `DcsMigrationManager`：
   - 用新配置构造全新的 `Etcd3` DCS 客户端并读取目的集群；
   - 校验目的 `initialize`（PostgreSQL 系统标识/集群身份）与当前集群一致，
     不一致返回 `409 identity_mismatch`，绝不切换；
   - （可选）把新 etcd 地址/命名空间持久化回该成员的 Patroni YAML，保证
     将来进程重启也落在新 etcd；
   - 在锁内把 `patroni.dcs`、`ha.dcs`、`ha._failsafe._dcs` 三个长期引用
     原子指向新客户端；中断旧客户端的 watch 流并唤醒 HA 循环；
   - 成员随后在新 etcd 上重新发布 member 键、主库重新续约 leader 键。
   切换期间该成员的 REST API 与 PostgreSQL 始终在线。
4. **动态配置收敛**：迁移窗口内 `PATCH /config` 可能命中仍在旧 etcd 的
   成员（写旧 `/config`）或已切换的成员（写新 `/config`）。负载客户端
   停止后，用 `etcd_migration_e2e/reconcile_config.py`（或等价流程）合并
   两套 `/config`，并以 PATCH 客户端台账中**每个配置项最后一次成功响应的
   值**为准，经主库的标准 `PATCH /config`（带 mod_revision CAS）写回目的
   集群；Patroni 的 watch/HA 循环随即在所有成员上生效。
5. **完成裁决**：`verify` 检查每个成员 `GET /dcs_status` 的 active prefix
   都是目的前缀；目的 etcd 上 `initialize`（身份）、`leader`（原主）、
   `members`（全部成员）、`config`（生效配置）齐全且与旧店一致；每个成员
   `GET /config` 可读；角色仍为一主多从；复制状态 streaming 且追平。
6. **断开旧 etcd**：裁决完成后即可停掉/断开旧 etcd。成员的 HA 循环已全部
   使用新 etcd；PostgreSQL 复制与业务写入不经过 etcd，因此不受影响。断开
   前后主库确认的业务记录由 PostgreSQL 持久化与流复制保证不丢、副本追平。
7. **后续配置修改**：旧 etcd 退出后，`PATCH /config` 仍走新 etcd，功能
   不变（E2E 中在断开旧 etcd 后继续发起 PATCH 并验证全成员传播）。

跨命名空间/跨集群隔离：工具只读写精确的 `/<selected-ns>/<scope>/` 前缀；
目的 etcd 上其他命名空间里的同名集群、以及两个 PostgreSQL 中相同逻辑编号
的业务记录均不受影响（E2E 用 `decoy-ns/main` 同名三成员集群与
`cluster_id='decoy'`、seq 从 1 开始的记录验证）。

## 用法

```bash
# 0) 依赖：工具本身只用标准库；被切换的 Patroni 需要其常规依赖。
#    E2E 运行时准备见 ../etcd_migration_e2e/setup_runtime.sh。

# 1) 执行迁移（值班人员指定当前集群与目的 etcd 地址、命名空间）
python3 -m etcd_migration.cli migrate \
  --source-etcd 10.0.0.11:2379 --source-namespace old-ns --scope main \
  --dest-etcd  10.0.0.21:2379 --dest-namespace new-ns \
  [--member-api http://pg-primary:8008 [--member-api http://pg-replica1:8008 ...]] \
  [--id migrate-20261211-01] [--report /var/log/etcd-migration/report.json] --json

# 2) 查看当前由哪一套 etcd 管理（迁移前后均可；每成员给出 active prefix/endpoints）
python3 -m etcd_migration.cli status \
  --source-etcd 10.0.0.11:2379 --source-namespace old-ns --scope main \
  --dest-etcd  10.0.0.21:2379 --dest-namespace new-ns --json

# 3) 完成裁决（旧 etcd 断开后只需目的侧参数；可带期望配置项）
python3 -m etcd_migration.cli verify \
  --dest-etcd 10.0.0.21:2379 --dest-namespace new-ns --scope main \
  --member-api http://pg-primary:8008 --member-api http://pg-replica1:8008 \
  --expected-config postgresql.parameters.work_mem=13MB \
  --expected-config postgresql.parameters.log_min_duration_statement=9999 \
  --json
```

退出码：`0` 迁移/校验完成；`2` 预检条件不满足（集群为空、目的已存在、
身份不一致、成员 API 不可达等，可修正后用同一 `--id` 安全重跑）；
`3` 迁移已执行但切换/裁决未完成（可重试，同 `--id` 幂等）；`1` 其他错误。

在容器化部署中，`--dest-etcd` 必须是 **Patroni 成员容器可达**的地址
（通常用目的 etcd 的容器网络名，如 `new-etcd:2379`）；`--member-api` 同理
使用成员的 REST 地址（或省略，自动采用旧 DCS 中发布的 `api_url`）。
`persist_config` 由成员进程把新地址写回其配置文件（要求该文件对 Patroni
运行用户可写；只读挂载时可由部署流程预先更新文件，运行时切换仍立即生效，
但下次进程重启前需保证文件已更新）。

## 端点契约

`GET /dcs_status` →

```json
{
  "state": "completed",
  "member": "primary", "scope": "main", "namespace": "new-ns",
  "active_dcs": {"dcs_class": "Etcd3", "dcs": "etcd3",
                 "prefix": "/new-ns/main", "endpoints": ["10.0.0.21:2379"]},
  "record": {"id": "...", "state": "completed", "result": {"sysid": "...", "leader": "primary", ...}}
}
```

`POST /dcs_migrate` 请求体：

```json
{"id": "mig-...:primary", "dcs": "etcd3",
 "namespace": "new-ns", "scope": "main",
 "hosts": ["10.0.0.21:2379"], "persist_config": true}
```

响应 `200` 完成（同 `id` 重放返回同一结果）、`202` 进行中、`400` 请求非法、
`409` 目的为空/身份不一致/已有迁移在途、`502` 目的不可达。
