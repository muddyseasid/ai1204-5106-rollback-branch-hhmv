> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 零担干线班次增量索引发布与停运线路撤单回滚 (`freight_lane_index`)

面向公路零担（LTL）干线运输调度场景的纯 Python 3.11 标准库后端引擎。围绕干线班车余舱变更流、起讫点（OD）城市对倒排与时效向量双模索引段、SQLite WAL 世代指针环、极端天气停运紧急撤单回滚与零失效班次守恒核验构建七个物理隔离子系统。

## 核心能力与状态流转

1. **余舱变更流校验与半开时刻表去重（`waybill_stream_buf`）**：对班次余舱变更流执行有限数值检查、半开区间 `[depart_epoch_min, arrive_epoch_min)` 车台时刻冲突识别、事件幂等去重与按班次单调高水位防回退。
2. **OD 倒排与时效向量双模索引段（`corridor_dual_index`）**：构建起讫点城市对/干线走廊/中转枢纽倒排列表与 6 维 L2 归一化时效余舱向量，并按 `(generation_id, policy_digest, tombstone_digest)` 缓存失效。
3. **SQLite WAL 世代指针环（`lane_version_ring`）**：通过 `BEGIN IMMEDIATE` 事务与乐观锁 `expected_generation` CAS 原子切换活跃世代指针，支持不可变世代快照留存与历史世代原子回退。
4. **数值稳定双模检索排序（`route_matcher_core`）**：仅读取活跃世代并叠加墓碑过滤，提供最大值平移 Softmax/LogSumExp 概率校准、空命中安全返回、单条与拼批严格不变检索及确定性平局决胜。
5. **极端天气停运撤单回滚（`weather_halt_rollback`）**：响应暴雪/大雾/高速封路停运通告，自动评估波及班次与余舱规模，支持定向走廊停运新世代发布或整代回退，并签发 HMAC-SHA256 停运撤单回滚凭证。
6. **停运墓碑清理与旧段压缩（`orphan_route_pruner`）**：扫描悬空倒排引用、墓碑残留及过期班次，执行无孤儿段压缩并清理环保护窗口外的历史索引段。
7. **重放守恒核验与原子快照导出（`dispatch_snapshot_db`）**：校验 WAL 班次与双模索引段数量、剩余吨位/方量一致，针对所有已停运走廊执行零僵尸班次实测探针，并通过临时文件 `fsync + os.replace` 原子导出带 SHA-256 摘要的 JSON 快照。

## 快速启动

### 1. 运行全量测试（零第三方依赖）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行内置 CLI 场景

```bash
# 正常增量发布 -> 检索 -> 暴雪停运撤单 -> 压缩 -> 零僵尸审计
PYTHONPATH=src python3 -m freight_lane_index.cli demo

# 脏流拦截 -> CAS 冲突拦截 -> 极端 Logit 稳定校准 -> 强制整代回退审计
PYTHONPATH=src python3 -m freight_lane_index.cli degraded
```

### 3. 启动 HTTP 服务

```bash
PYTHONPATH=src python3 -m freight_lane_index.server --host 0.0.0.0 --port 8000 --db /tmp/freight_lane_index.db
```

### 4. Docker Compose 部署

```bash
docker compose up --build
# 健康检查
curl http://127.0.0.1:18306/healthz
# 路由清单
curl http://127.0.0.1:18306/routes
```

## 目录结构

- `configs/corridor_index_policy.json`：双模索引特征缩放权重、温度系数、停运整代回退阈值与环保留策略
- `docs/DEPTH.md`：七模块隔离架构与工程陷阱登记
- `docs/SPEC.md`：数据契约、SQLite WAL 表结构、CLI 与 HTTP 接口规范
- `sample_data/`：正常干线班次流、降级脏数据流、调度检索样本与极端天气封路通告
- `src/freight_lane_index/core/`：SQLite WAL 仓储与原子 JSON 落盘
- `src/freight_lane_index/<subpackage>/`：七个独立领域子包，跨模块仅经 `contracts.py`、`service.py` 或 `__init__.py` 衔接
- `tests/`：七个模块专项单测与全链路端到端集成测试
