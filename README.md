> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 高铁快运车次舱位增量索引与停运撤单回滚 (`rail_parcel_index`)

面向高铁快运调度与揽收路由检索的纯 Python 3.11 标准库后端服务，负责车次余重变更流接入、站点经停走廊与载重分桶双模倒排索引构建、停运车厢墓碑压缩、SQLite WAL 原子世代切换、防停运漏检的临时停运撤舱回滚以及跨模块索引一致性稽核。

## 运行环境

- Python 3.11+（零第三方依赖，纯标准库）
- 默认 HTTP 服务端口：`18505`（容器内 `8000`）

## 快速命令

```bash
# 运行完整增量发布、检索缓存失效、停运撤单回滚与对账演示
PYTHONPATH=src python3 -m rail_parcel_index.cli demo

# 运行脏数据退化演示（未来时刻穿越拦截、陈旧 CAS 拒绝、零命中安全指标）
PYTHONPATH=src python3 -m rail_parcel_index.cli degraded

# 启动标准库 HTTP JSON 服务
PYTHONPATH=src python3 -m rail_parcel_index.server --host 127.0.0.1 --port 18505

# 运行全套单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

## HTTP 接口清单

- `GET /healthz`：服务健康检查与当前活跃世代指针
- `GET /routes`：导出已注册路由清单
- `POST /api/v1/deltas/apply`：增量余重事件校验与 WAL 落库
- `POST /api/v1/index/publish`：构建压缩段并原子发布新索引世代
- `POST /api/v1/index/rollback`：执行天气/晚点停运撤舱并发布回滚世代
- `POST /api/v1/index/restore`：把误撤世代系统裁决恢复到撤舱前并签发恢复凭据（同场景重试幂等）
- `POST /api/v1/routes/search`：按起讫站走廊、最小载重与温控条件检索可用车次
- `POST /api/v1/compaction/sweep`：清理已停运或余重归零车厢墓碑
- `GET /api/v1/audit/snapshot`：输出跨模块核验报告、恢复裁决依据与世代历史
