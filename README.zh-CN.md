# ElasticCrawler

[English](README.md) · [文档导航](docs/index.md) · [独立复现指南](docs/reproduction.md)

[![CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml) [![Kubernetes CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/kubernetes.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/kubernetes.yml) [![MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE) [![GitHub Release](https://img.shields.io/github/v/release/SynapseOperator/elasticcrawler)](https://github.com/SynapseOperator/elasticcrawler/releases/latest)

ElasticCrawler 用于分布式系统教学与实验研究。从一个种子出发，Fetcher 通过真实 HTTP 发现自建 SimWeb 的页面，独立 Parser 通过 Redis Streams 领取任务，PostgreSQL 保存页面、出边及派生任务发布意图。**三轮正式运行的每次 SQL 导出均匹配全部 160,000 页和 3,200,474 条有向边，每页正文长度与 SHA-256 全部一致。** 评分器在抓取结束后读取独立真值。[实验方法与逐轮数据](docs/evaluation.zh-CN.md)

```mermaid
flowchart LR
    C[Coordinator] -->|membership and fenced leases| F[Fetchers]
    Q[(Redis Frontier)] -->|partition and BFS depth| F
    F <-->|HTTP| W[SimWeb]
    F -->|publish then ACK Frontier| S[(Redis Pages)]
    S --> P[Parsers]
    P -->|page, edges and outbox transaction| DB[(PostgreSQL)]
    DB -->|committed discoveries via Parser| Q
    DB -->|SQL export| V[Offline verifier]
    T[Independent truth] --> V
    Q --> O[Read-only Observer]
    DB --> O
    O --> UI[Console]
    O --> M[Prometheus]
    M --> G[Grafana]
```

![实际管理台显示 64 个 Host 分区的租约所有者](docs/images/partitions.png)

## 从 48 页靶场开始

准备 Python 3.12 和支持 Linux 容器的 Docker Compose。在仓库根目录执行以下命令，会生成项目虚拟环境和本地凭据，检查服务，从种子抓取，再对账。小规模配置有 48 页、255 条有向边。最后一条命令停止开发服务并保留数据卷。

```sh
python scripts/dev.py setup
python scripts/dev.py up
python scripts/dev.py smoke
python scripts/dev.py crawl
python scripts/dev.py reconcile
python scripts/dev.py down
```

要观察分布式抓取和自动接管，请先激活项目虚拟环境（POSIX 使用 `. .venv/bin/activate`，PowerShell 使用 `.\.venv\Scripts\Activate.ps1`），再启动带监控的双 Fetcher、双 Parser 运行。

```sh
python scripts/p5.py --profile configs/small.toml --fetchers 2 --parsers 2 --rate 4
```

默认本地入口为[运行管理台](http://127.0.0.1:18081)、[Prometheus 采集状态](http://127.0.0.1:19090/targets)和 [Grafana 看板](http://127.0.0.1:13000/dashboards)。真实故障演示、环境隔离和停止命令见[演示指南](docs/demo.md)。

## 实验回答了什么

| 问题 | 观测结果 |
| --- | --- |
| 单物理机增加计算节点有多少收益？ | 一对 Fetcher–Parser 平均 172.511 页/秒，八对为 505.307 页/秒，加速比 2.929。 |
| 原交付能由其他节点完成吗？ | 补充研究跟踪了强杀、假死、活进程 Redis 网络隔离时的 61 条原始交付，继任者完成 61 条。 |
| 加入第五个 Fetcher 需要迁移多少处理权？ | 在 64 个分区、三组预定成员名下，128 虚拟节点的一致性哈希平均迁移 25.521%，普通取模迁移 75%。 |
| 弹性伸缩节约了什么？ | 在 120 ms 受控解析负载下，**计入共同的 90 秒尾期**，KEDA 较固定四副本减少 20.674% 实际 Pod 秒。业务期两者接近。 |
| 概率去重有什么代价？ | 数据结构实验中 1% Bloom 键占 191,856 字节，精确 SET 键占 14,665,838 字节。独立的 20,000 页爬取实验中，1% Bloom 每轮漏爬 41 页。 |

完整报告给出了独立观测数、样本标准差和测量边界。[七组正式实验](docs/evaluation.zh-CN.md) · [补充研究与校准失败记录](docs/supplementary-evaluation.zh-CN.md) · [TLC 模型、反例与恢复见证](formal/lease-fencing/README.md)

## 复现与源码

```sh
python -m pip install -r experiments/requirements-analysis.txt
python -m experiments list
python -m experiments plan --experiment scaling
python -m experiments verify
python -m experiments redraw
```

离线命令用公开观测表复算统计并重建 19 对图表。[机制、代码、测试与证据](docs/mechanisms.md) · [总体架构](docs/architecture.md) · [正确性论证](docs/correctness.zh-CN.md) · [Kubernetes 与 KEDA](docs/kubernetes.md) · [技术选型](docs/decisions.md)

## 可靠性边界

Worker 接管依赖 Redis 和 PostgreSQL 权威历史完整，最终有健康 Worker 和运行中的 Coordinator。故障重试可能让服务器收到重复 HTTP 请求，SQL 约束和 Outbox 使重放收敛到唯一持久化结果。多实例及 kind 实验均在同一物理机上完成。默认网络客户端超时和大规模 Parser PEL 排空仍有适用限制。[故障模型](docs/fault-recovery.md) · [跨物理机部署状态](docs/cross-host-experiment.md)

[贡献指南](CONTRIBUTING.md) · [安全问题报告](SECURITY.md) · [MIT 许可证](LICENSE) · [版本记录](CHANGELOG.md)
