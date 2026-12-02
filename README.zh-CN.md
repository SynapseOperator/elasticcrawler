# ElasticCrawler

[English](README.md) · [简体中文](README.zh-CN.md)

[![CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml) [![MIT 许可证](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

ElasticCrawler 用自建 Web 靶场研究网页发现、任务交付与故障恢复。可以运行单节点基线，也可以启动通过 Redis Streams 通信的独立 Fetcher 和 Parser。分布式爬取结果保存到 PostgreSQL，再与 SimWeb 的独立真值逐一核对页面、正文摘要和完整链接图。

## 当前可用

| 组件 | 当前能力 |
| --- | --- |
| SimWeb | 单个 Python 进程按 Host 和路径返回 HTML，提供真实链接、robots 规则和可复现的故障场景。 |
| 真值与校验 | 导出规范 URL、响应正文大小、摘要和出链；从种子遍历导出的图，检查覆盖情况。 |
| 单节点爬虫 | asyncio/aiohttp 抓取、精确准入、分 Host 限速、robots、lxml 线程池或进程池、JSONL 记录与对账。 |
| 分布式爬虫 | 独立的 Fetcher 与 Parser 副本、分层消费组、原子 URL 准入、PostgreSQL 页面和边、事务发件箱与受控消息重放。 |
| 分区控制面（P3） | 64 个固定 Host 分区、虚拟节点哈希环、动态成员、限时排空与基于 fencing token 的消息交付。 |
| 自动故障恢复（P4） | 健康节点自动认领已失效的交付，从已提交的 SQL 结果重放派生任务；全局关闭检查覆盖 PEL、交付绑定和未发布 Outbox。 |
| 可观测性（P5） | 只读运行管理台展示 64 个分区的所有权与故障接管时间线，Prometheus 采集指标，Grafana 自动加载五个看板。 |

```mermaid
flowchart LR
    C[运行控制器] -->|种子| F[(按分区和深度组织的 Frontier)]
    C -->|期望分配| L[(Redis 租约)]
    L -->|授权领取和发布| W
    F --> W[Fetcher]
    W <-->|HTTP| S[SimWeb]
    W --> B[(Redis pages)]
    B --> P[Parser]
    P -->|同一事务| D[(PostgreSQL 页面、边和发件箱)]
    D -->|Parser 发布已提交的发现| F
    D -->|导出| V[离线对账]
    T[同一配置的真值] --> V
    F --> O[只读 Observer]
    D --> O
    O --> UI[运行管理台]
    O --> M[Prometheus]
    M --> G[Grafana]
```

## 快速启动

在安装了 Docker Compose、Python 3.12 和 Make 的检出目录中执行：

```sh
make setup
make up
make smoke
make crawl
make reconcile
curl --noproxy "*" -H "Host: site-001.sim" http://127.0.0.1:8080/p/0
```

爬虫从一个种子启动，对账器检查页面、正文摘要和完整边集合。curl 命令可查看种子的实际 HTML。默认开发配置有 4 个站点、48 页。如果 8080 已占用，在生成的 `.env` 中设置 `SIMWEB_PORT`，同时调整上例 URL 端口。Windows 可运行 `py -3.12 scripts/dev.py setup`，其他目标以同样方式调用。

| 命令 | 用途 |
| --- | --- |
| `make lint` / `make format` | 检查或应用 Python 代码风格 |
| `make test` / `make test-p2` | 在真实 Redis 与 PostgreSQL 环境运行全部测试或仅运行分布式测试 |
| `make bench-parser` | 对同一批 HTML 比较同步、线程池、进程池解析 |
| `make truth` | 导出小规模开发真值 |
| `make logs` | 查看服务日志 |
| `make down` | 停止服务，保留数据库卷 |

### 运行分布式爬虫

在项目虚拟环境中执行以下命令，启动两个 Fetcher 和两个 Parser。

```sh
python scripts/p3.py --profile configs/small.toml --fetchers 2 --parsers 2
```

未激活虚拟环境时，Linux 或 WSL 使用 `.venv/bin/python`，PowerShell 使用 `.\.venv\Scripts\python.exe`。脚本迁移数据库，准入种子，等待全部任务结束，从 PostgreSQL 导出记录并对账。`artifacts/runs/<run_id>/reconciliation.json` 给出页面、摘要和链接边的匹配结果。 可用 `scripts/p2.py` 复现单分区对照。 [分布式运行指南](docs/distributed.md) · [动态成员与分区租约](docs/partition-leases.md)

### 观察运行

在项目虚拟环境中启动一次带监控的小规模爬取。两个 Fetcher 和两个 Parser 使用 64 个逻辑分区，启用 P4 自动接管。

```sh
python scripts/p5.py --profile configs/small.toml --rate 4
```

打开[运行管理台](http://127.0.0.1:18081)、[Grafana](http://127.0.0.1:13000/dashboards) 或 [Prometheus 采集目标](http://127.0.0.1:19090/targets)。总览分别展示已发现任务的完成情况、靶场目标进度和独立对账结果。点击分区可查看租约和积压，按角色或事件筛选时间线可追踪真实接管。[演示与故障实验](docs/demo.md) · [查询 API](docs/observability.md) · [指标字典](docs/metrics.md)

| 运行总览 | 分区所有权 |
| --- | --- |
| ![运行中的任务与队列](docs/images/overview.png) | ![分区和有效租约](docs/images/partitions.png) |
| **Grafana 队列及背压** | **故障恢复时间线** |
| ![队列历史采样](docs/images/queues.png) | ![Worker 故障恢复事件](docs/images/recovery.png) |

## 实验复现

正式配置含 200 个站点、160,000 个页面，每页有 10–30 条出链。生成器为所有页面保留连通骨架，验证器从初始 URL 独立遍历导出的边。真值用于实验结束后对账；当前爬虫通过真实 HTTP 和 HTML 发现链接。日常测试与正式实验使用同一生成器，原始数据保存在被 Git 忽略的 `artifacts/`。 [爬虫操作与指标](docs/crawler.md) · [靶场使用说明](docs/simweb.md) · [开发环境](docs/development.md)

## 路线图

P1–P5 支持单节点基线、分布式爬取、分区交接、Worker 自动恢复与运行监控。P6 支持部署到本地 Kubernetes 集群。KEDA 根据 Pages 消费组的未投递消息与待确认交付分别计算 Parser 容量。[Kubernetes 部署](docs/kubernetes.md) · [弹性伸缩实验](docs/autoscaling.md)P7 开展 E1–E7 七组量化实验，P8 完成报告与演示。[故障恢复协议和指标](docs/fault-recovery.md) · [路线图](docs/roadmap.md)

欢迎通过贡献指南报告问题或提出建议。项目原创代码与文档采用 MIT 许可证。 [贡献指南](CONTRIBUTING.md) · [安全说明](SECURITY.md) · [许可证](LICENSE)

## Kubernetes 自动伸缩

图中是一次 2,400 页真实爬取。HPA 把 Parser 从 1 个副本扩至 4 个，三个新会话都处理了消息；积压消退后自动回到 1 个副本。SQL 导出的 48,002 条边全部匹配独立真值。

![Grafana 中的 Parser 副本、会话、未投递消息与待确认消息](docs/images/keda-autoscaling.png)

[Pods · ScaledObject · HPA](docs/images/kubernetes-run.png)

## 量化实验

三轮独立 HTTP 爬取均完整匹配 160,000 页和 3,200,474 条有向边，每页的正文长度和 SHA-256 全部一致。在独立的 20,000 页扩展实验中，同一台物理主机上的 Fetcher–Parser 从 1 对增加至 8 对时，平均吞吐从 172.51 提升至 505.31 页/秒。[逐轮数据与图表](experiments/results/README.md)

七组实验覆盖全图正确性、抓取与解析性能、水平扩展、故障接管、分区迁移、KEDA 伸缩和 Bloom 去重。运行器支持按条件复跑和断点续跑，统计与出图可以直接读取原始记录。[冻结协议](experiments/protocol.md) · [复现命令](experiments/README.md) · [中文实验报告](docs/evaluation.zh-CN.md)

P7.1 分别测量 PostgreSQL 提交成本、真实故障中原始交付的恢复时间，以及租约 fencing 的保护边界。补充研究有独立的协议、逐轮数据和图表。[中文补充报告](docs/supplementary-evaluation.zh-CN.md) · [复现说明](experiments/supplementary/README.md) · [协议正确性论证](docs/correctness.zh-CN.md)
