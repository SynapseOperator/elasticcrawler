# ElasticCrawler

[English](README.md) · [简体中文](README.zh-CN.md)

[![CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml) [![MIT 许可证](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

ElasticCrawler 研究一个可以用数据检验的问题：当工作节点宕机、主机分区迁移或解析能力变化时，爬虫能否仍然完整发现目标网页？**P0 提供 SimWeb**，即具有已知链接图的本地 HTTP 靶场，以及独立真值工具和开发环境。

## 当前可用

| 组件 | 当前能力 |
| --- | --- |
| SimWeb | 单个 Python 进程按 Host 和路径返回 HTML，提供真实链接、robots 规则和可复现的故障场景。 |
| 真值与校验 | 导出规范 URL、响应正文大小、摘要和出链；从种子遍历导出的图，检查覆盖情况。 |
| 本地环境 | Compose 启动 SimWeb、Redis 8 和 PostgreSQL 并检查健康状态；两种存储供 P2 接入。 |
| 后续爬虫 | P1 引入 asyncio 抓取与并行解析，P2–P6 逐步实现分布式队列、租约、监控和伸缩。 |

```mermaid
flowchart LR
    C[HTTP 客户端] -->|Host 和路径| S[SimWeb]
    P[TOML 配置和种子] --> S
    P --> E[离线真值导出]
    E --> J[JSONL 真值]
    J --> V[可达性和一致性校验]
```

## 快速启动

在安装了 Docker Compose、Python 3.12 和 Make 的检出目录中执行：

```sh
make setup
make up
make smoke
curl --noproxy "*" -H "Host: site-001.sim" http://127.0.0.1:8080/p/0
```

返回的 HTML 包含可解析的链接。默认开发配置有 4 个站点、48 页。如果 8080 已占用，在生成的 `.env` 中设置 `SIMWEB_PORT`，同时调整上例 URL 端口。Windows 可运行 `py -3.12 scripts/dev.py setup`，其他目标以同样方式调用。

| 命令 | 用途 |
| --- | --- |
| `make lint` / `make format` | 检查或应用 Python 代码风格 |
| `make test` | 运行单元测试与真实 HTTP 集成测试 |
| `make truth` | 导出小规模开发真值 |
| `make logs` | 查看服务日志 |
| `make down` | 停止服务，保留数据库卷 |

## 实验复现

正式配置含 200 个站点、160,000 个页面，每页有 10–30 条出链。生成器为所有页面保留连通骨架，验证器从初始 URL 独立遍历导出的边。真值用于实验结束后对账；后续爬虫必须通过真实 HTTP 和 HTML 发现链接。日常测试与正式实验使用同一生成器，原始数据保存在被 Git 忽略的 `artifacts/`。 [靶场使用说明](docs/simweb.md) · [开发环境](docs/development.md)

## 路线图

P1 实现单节点抓取和并行解析；P2 接入 Streams 与持久化；P3–P4 验证分区、故障接管、背压和终止检测；P5–P6 引入监控、Kubernetes 与 KEDA；P7 开展 E1–E7 七组实验；P8 完成报告和演示。 [架构与拟定接口](docs/architecture.md) · [路线图与实验设计](docs/roadmap.md)

欢迎通过贡献指南报告问题或提出建议。项目原创代码与文档采用 MIT 许可证。 [贡献指南](CONTRIBUTING.md) · [安全说明](SECURITY.md) · [许可证](LICENSE)
