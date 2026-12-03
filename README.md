# 冷存录波包调阅平台（Flask + Docker Compose）

检修员复核振动异常时反复调阅冷存录波包的演示平台：内置 5 份带 SHA-256 校验值的
样例冷包，支持申请调阅、下载、归还，恢复过程可暂停/继续，可模拟冷包损坏，
并实时查看调阅单状态与热卷用量。

## 目录结构

```
app/
  app.py               # Flask 应用（页面 + JSON API + 后台恢复线程）
  templates/index.html # 调阅台页面（2 秒自动刷新）
  requirements.txt
  Dockerfile
docker-compose.yml     # 一键启动
tests/test_flow.py     # 端到端实测脚本
```

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

环境变量（compose 中已给默认值）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HOT_QUOTA_BYTES` | 67108864（64 MiB） | 热卷字节限额 |
| `RESTORE_CHUNK_BYTES` | 1048576（1 MiB） | 恢复分块大小 |
| `RESTORE_CHUNK_DELAY` | 0.15 | 每块恢复耗时（秒），模拟冷盘慢速恢复 |

冷盘（`/data/cold`）与热卷（`/data/hot`）用 named volume 持久化；冷包原件与
`manifest.json` 校验清单首次启动时生成，之后直接加载。

## 规则实现

- **冷盘保留原件**：恢复只是从冷盘读出拷贝，原件永不改动；“模拟损坏”只是在
  恢复读取时注入坏块，用于演示校验失败。
- **同包并发调阅合用一次恢复**：恢复进行中或已就绪的同包申请，直接挂到同一
  热副本上，只计一份占用；校验通过后各单调阅同一文件下载。
- **热卷按字节限额**：副本在恢复开始即按整包大小预留计入占用（拷贝中也占额）。
- **装不下时回收闲置副本**：按最久未用顺序回收“无未归还调阅单”的就绪副本；
  有未归还单的副本一律保留；回收完仍放不下则拒绝申请（HTTP 409）。
- **恢复失败**：删除 `.part` 残件并释放本次预留占用；等这份副本的调阅单置为
  “失败”并带校验错误信息；其他已可下载的调阅单不受影响。
- **暂停/继续**：恢复中的副本可暂停（进度停滞、占用保留），再继续。
- **归还**：调阅单归还后副本转为闲置，可被自动/手动回收。

## 页面与 API

页面：热卷用量条、冷包表（申请调阅/模拟损坏）、热副本表（暂停/继续/回收）、
调阅单表（下载/归还）。

JSON API（实测脚本使用）：`GET /api/status`、`POST /api/orders`、
`POST /api/orders/<id>/return`、`POST /api/packages/<id>/corrupt`、
`POST /api/copies/<id>/pause`、`POST /api/reset`，下载走
`GET /orders/<id>/download`。

## 实测

```bash
pip install requests
BASE_URL=http://localhost:8080 python3 tests/test_flow.py
```

实测脚本覆盖四个场景：A 同包并发调阅、B 恢复失败、C 热卷限额/回收/拒绝、
D 暂停/继续。本仓库最近一次实测结果见下文“实测结果”。

## 注意

- 调阅单/热副本状态保存在进程内存中，故须单进程运行（gunicorn 已固定
  `--workers 1 --threads 16`）；重启后热卷清空、调阅单不保留。
- `POST /api/reset` 会清空全部状态并擦除热卷，仅用于演示与实测。
