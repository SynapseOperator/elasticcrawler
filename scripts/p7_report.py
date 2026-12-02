"""Render the bilingual evaluation from P7 tables; optional local acceptance dossier."""

import argparse
import csv
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
B = 1024**2
PLOTS = {
    "E1": ["fig01-correctness"],
    "E2": ["fig02-io", "fig04-parser", "fig04b-parser-resources"],
    "E3": ["fig05-scale", "fig06-resources"],
    "E4": ["fig07-fault", "fig08-fault-timeline"],
    "E5": ["fig09-hashing", "fig10-handoffs"],
    "E6": ["fig11-autoscaling", "fig12-elastic-tradeoff"],
    "E7": ["fig13-membership", "fig15-bloom-coverage"],
}
FIGURE_TITLES = {
    "fig01-correctness": ("Full-corpus reconciliation", "正式规模逐轮对账"),
    "fig02-io": ("HTTP throughput, memory and latency", "HTTP 吞吐、内存与延迟"),
    "fig04-parser": ("Cold and warm parser throughput", "冷启动与稳态解析吞吐"),
    "fig04b-parser-resources": ("Parser speedup and memory", "解析加速比与内存"),
    "fig05-scale": ("Single-host scaling", "同机多实例水平扩展"),
    "fig06-resources": ("Shared services and queue load", "共享服务与队列负载"),
    "fig07-fault": ("Worker loss and recovery time", "Worker 故障与接管时间"),
    "fig08-fault-timeline": ("Throughput and queues during handoff", "接管期间的吞吐与队列"),
    "fig09-hashing": ("Migration and allocation imbalance", "迁移比例与分配倾斜"),
    "fig10-handoffs": ("Observed partition handoffs", "真实分区交接"),
    "fig11-autoscaling": ("Parser capacity, throughput and backlog", "Parser 容量、吞吐与积压"),
    "fig12-elastic-tradeoff": ("Elapsed time versus replica-seconds", "业务耗时与副本秒"),
    "fig13-membership": ("Redis key memory and false positives", "Redis 键内存与误判率"),
    "fig15-bloom-coverage": ("Coverage under probabilistic admission", "概率准入下的覆盖损失"),
}


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def table(header, data):
    return "\n".join(
        "| " + " | ".join(str(cell).replace("|", "\\|") for cell in row) + " |"
        for row in [header, ["---"] * len(header), *data]
    )


def relative(path, directory):
    return os.path.relpath(path, directory).replace("\\", "/")


def fmt(x):
    if x is None or x == "":
        return "—"
    x = float(x)
    if x.is_integer():
        return f"{x:,.0f}"
    if abs(x) < 0.1:
        return f"{x:.5g}"
    return f"{x:,.3f}".rstrip("0").rstrip(".")


def load(summary):
    ttl_path = summary.parent / "supplement/e4-ttl-summary.csv"
    natural = []
    for path in sorted((summary.parent / "supplement").glob("*/metrics.json")):
        settings = read(path.with_name("inputs.json"))
        options = settings["create_args"]
        if options[options.index("--demo-parser-delay-ms") + 1] != "0":
            continue
        trial = read(path)
        score = read(path.parent / "export/reconciliation.json")
        if not trial["valid"] or not score["ok"] or trial["run_id"] != score["run_id"]:
            raise ValueError(f"Unverified no-delay observation: {path}")
        natural.append((trial["run_id"], trial["metrics"]))
    return {
        "ttl": rows(ttl_path) if ttl_path.is_file() else [],
        "natural": natural,
        "trials": rows(summary / "trials.csv"),
        "stats": {
            (r["experiment_id"], r["condition_id"], r["metric"]): r
            for r in rows(summary / "summary.csv")
        },
        "index": read(summary / "experiment-index.json"),
    }


def evaluation(data, env, zh, figs):
    def t(en, cn):
        return cn if zh else en

    def field(study, condition, metric, key="mean", scale=1):
        rec = data["stats"].get((study, condition, metric), {})
        val = rec.get(key)
        return float(val) * scale if val not in ("", None) else None

    def value(study, condition, metric, scale=1):
        return fmt(field(study, condition, metric, scale=scale))

    def comparison(study, specs):
        headings = [t("Condition", "条件"), t("Valid / attempts", "有效 / 尝试")]
        headings += [t(en, cn) for en, cn, _, _ in specs]
        result = []
        for item in data["index"]["conditions"]:
            if item["experiment_id"] != study:
                continue
            c = item["condition_id"]
            complete = item["valid"] + item["interrupted"] + item["failed"]
            line = [c, f"{item['valid']}/{complete}"]
            for _, _, metric, scale in specs:
                avg = field(study, c, metric, scale=scale)
                sd = field(study, c, metric, "sd", scale)
                line.append("—" if avg is None else f"{fmt(avg)} ± {fmt(sd)}")
            result.append(line)
        return table(headings, result)

    def mdplots(study):
        paths = [
            f
            for f in PLOTS[study]
            if (figs / (f + ".png")).exists() and (figs / (f + ".svg")).exists()
        ]
        if not paths:
            return ""
        base = "../experiments/results/figures/"
        return "\n\n".join(
            f"![{t(*FIGURE_TITLES[f])}]({base}{f}.png)\n\n"
            f"[{t(*FIGURE_TITLES[f])} · SVG]({base}{f}.svg)"
            for f in paths
        )

    def block(question, hyp, method):
        return "\n\n".join(
            f"**{label}**　{txt}"
            for label, txt in zip(
                t(("Question", "Hypothesis", "Comparison"), ("研究问题", "实验假设", "对照方法")),
                (question, hyp, method),
                strict=True,
            )
        )

    parts = []
    a = parts.append
    groups = data["index"]["conditions"]
    valid = sum(g["valid"] for g in groups)
    planned = sum(g["planned"] for g in groups)
    failed = sum(g["failed"] for g in groups)
    interrupted = sum(g["interrupted"] for g in groups)
    a(t("# ElasticCrawler experimental evaluation", "# ElasticCrawler 正式实验研究报告"))
    a(
        t(
            "[中文报告](evaluation.zh-CN.md) · [Protocol](../experiments/protocol.md) · [Condition statistics](../experiments/results/summary.csv)",
            "[English report](evaluation.md) · [冻结协议](../experiments/protocol.md) · [条件统计表](../experiments/results/summary.csv)",
        )
    )
    a(t("## Objectives", "## 实验目标"))
    a(
        t(
            f"The seven studies link individual design decisions to their observed correctness, time and resource costs. The dataset contains {valid} valid observations out of {planned} planned, {failed} failed attempts and {interrupted} interruptions. Deterministic hash comparisons contribute one observation per predeclared member set.",
            f"七组实验分别衡量真实 HTTP 发现、并发执行、水平扩展、交付接管、分区迁移、弹性伸缩和概率去重的收益与代价。共计划 {planned} 项观测，本次纳入 {valid} 项，另有 {failed} 次失败、{interrupted} 次中断。一致性哈希每个预定成员集合计一项观测。",
        )
    )
    a(t("## Experimental environment", "## 实验环境"))
    capacities = f"{env['physical_cores']} / {env['logical_cpus']}"
    a(
        table(
            [t("Component", "组件"), t("Measurement", "实测")],
            [
                [t("Host", "宿主机"), env["platform"]],
                ["CPU", env["cpu"]],
                [t("Physical cores / logical CPUs", "物理核 / 逻辑 CPU"), capacities],
                [
                    t("Host memory / Docker memory", "宿主机 / Docker 内存"),
                    f"{env['memory_bytes'] / 2**30:.2f} / {env['docker']['memory_bytes'] / 2**30:.2f} GiB",
                ],
                ["Docker / Compose", f"{env['docker']['server']} / {env['compose']}"],
                [
                    "Kubernetes / KEDA",
                    f"{env['kubernetes']['serverVersion']['gitVersion']} / {env['keda_image'].split(':')[-1]}",
                ],
                [
                    "Python / aiohttp / lxml",
                    f"{env['python'].split()[0]} / {env['packages']['aiohttp']} / {env['packages']['lxml']}",
                ],
                ["Redis / PostgreSQL", "8.4.8 / 17.12"],
            ],
        )
    )
    a(t("## Synthetic graph and independent scoring", "## 靶场与独立真值"))
    a(
        t(
            "SimWeb renders deterministic HTML for a fixed random seed. Each crawl starts with a real seed URL. After the run, the scorer compares observed URLs, response lengths and SHA-256 digests, directed edges and duplicate records. Distributed trials score PostgreSQL exports, and count physical requests separately at SimWeb. E2 uses an independently captured HTTP workload and E7-B scores its experimental traversal after discovery.",
            "SimWeb 用固定随机种子生成 HTML。每次爬取从真实种子 URL 开始。业务完成后，独立工具比较 URL、正文长度、SHA-256、有向边和重复记录。分布式实验对账输入来自 PostgreSQL 导出，另在 SimWeb 接收端计数物理请求。E2 使用通过 HTTP 采集的固定输入，E7-B 在独立遍历结束后对账。",
        )
    )
    a(t("## Controls and statistics", "## 实验方法与控制变量"))
    a(
        t(
            "Each performance condition uses three independently initialized trials. Condition order is shuffled within each replicate block with seed 20261202. Each distributed trial has a fresh run ID and isolated state. The business clock starts at the first assignment after initial workers register and ends at the coordinator's terminal Redis-time sample. Deployment, readiness, export, truth generation and reconciliation have separate clocks. Tables give arithmetic means ± sample SD using n−1. A dash marks an unavailable measure. Sampled maxima refer to observed points. See the raw trial table for individual values and attempts.",
            "每个性能条件使用三轮独立初始化的试验，在重复区组内用种子 20261202 打乱条件顺序。每轮分布式试验使用新 run_id 和独立初始状态。业务计时从初始 Worker 注册完毕后首次分配开始，到协调器记录关闭的 Redis 时间结束。部署、就绪、导出、真值生成与对账分别计时。表中为算术均值 ± 样本标准差，分母为 n−1。横线表示无可用观测。峰值按采样点计算。逐轮原始值与失败状态见明细表。",
        )
        + " [trials.csv](../experiments/results/trials.csv)"
    )
    a(t("## E1. End-to-end correctness", "## E1　系统正确性与可复现性"))
    a(
        block(
            t(
                "Will repeated runs discover and persist the full graph?",
                "重复运行能否发现并持久化全图？",
            ),
            t(
                "A fixed seed and exact admission should yield the same graph in every run.",
                "固定种子与精确准入应使各轮页面和边集合一致。",
            ),
            t(
                "Four Fetchers and four Parsers crawl 200 hosts on 64 partitions with automatic recovery enabled, without fault injection.",
                "4 Fetcher、4 Parser、64 分区、200 个 Host，启用自动恢复，关闭故障注入。",
            ),
        )
    )
    e1 = sorted(
        (r for r in data["trials"] if r["experiment_id"] == "E1" and r["status"] == "valid"),
        key=lambda r: r["replicate"],
    )
    a(
        table(
            [
                t("Replicate", "轮次"),
                t("Pages", "页面"),
                t("Edges", "有向边"),
                t("Wrong length / SHA", "错误长度 / SHA"),
                t("Miss / extra pages", "缺失 / 额外页"),
                t("Duplicate physical GETs", "重复物理 GET"),
                t("Business (s)", "业务耗时 (s)"),
                t("Pages/s", "页/s"),
            ],
            [
                [
                    r["replicate"],
                    fmt(r["successful_pages"]),
                    fmt(r["observed_edges"]),
                    f"{fmt(r['wrong_body_bytes'])} / {fmt(r['wrong_sha256'])}",
                    f"{fmt(r['missing_pages'])} / {fmt(r['extra_pages'])}",
                    fmt(r["duplicate_page_requests"]),
                    fmt(r["business_seconds"]),
                    fmt(r["pages_per_second"]),
                ]
                for r in e1
            ],
        )
    )
    a(
        comparison(
            "E1",
            [
                ("Business (s)", "业务耗时 (s)", "business_seconds", 1),
                ("Pages/s", "页/s", "pages_per_second", 1),
                ("Edge precision (%)", "边精确率 (%)", "edge_precision", 100),
                ("Edge recall (%)", "边召回率 (%)", "edge_recall", 100),
            ],
        )
    )
    if e1:
        a(
            t(
                f"All {len(e1)} scored runs matched the independent graph, including every digest and edge. Final PEL, delivery bindings and unpublished outbox were zero. This directly tests exact admission and persistence on this graph. Other web workloads can have different failure and HTTP characteristics.",
                f"{len(e1)} 轮的页面、正文与边均逐项匹配。每轮终态 PEL、交付绑定和未发布 Outbox 均为零。这验证了该图上的精确准入与持久化结果。其他站点的故障和 HTTP 行为仍需独立测量。",
            )
        )
    a(mdplots("E1"))
    a(t("## E2. Network concurrency and parallel parsing", "## E2　网络并发与并行解析"))
    a(
        block(
            t(
                "How do the IO model and executor choice affect cost at equal work?",
                "相同工作量下，IO 模型和执行器如何改变成本？",
            ),
            t(
                "The crossover can depend on network concurrency, document size and startup costs.",
                "性能交叉点可能随网络并发、文档大小和启动开销而变化。",
            ),
            t(
                "Both HTTP clients make the same 2,048 requests across 512 distinct URLs from a loopback SimWeb with 25 ms response delay. Four concurrency limits use identical timeout, per-host rate/concurrency and body checks. Parsing uses 256 jobs of identical input per load, including the same byte/hash/link verification. Larger documents replicate real link subtrees. Cold timing includes executor startup, dispatch, transfer and teardown. Warm timing reuses the executor.",
                "两个 HTTP 客户端均向固定 25 ms 延迟的本机 SimWeb 发送同一序列的 2,048 个请求，覆盖 512 个不同 URL，使用相同的超时、Host 速率与并发限制，并核对成功正文。两种解析负载分别使用 256 个相同输入任务并核对字节、摘要和完整链接结果。大文档复制真实链接子树。冷启动窗口包含创建、提交、传输与关闭执行器，稳态窗口复用预热后的执行器。",
            ),
        )
    )
    a(
        comparison(
            "E2A",
            [
                ("GET/s", "成功请求/s", "throughput_per_second", 1),
                ("Success (%)", "成功率 (%)", "success_fraction", 100),
                ("P95 (ms)", "P95 (ms)", "p95_seconds", 1000),
                ("Client RSS (MiB)", "客户端 RSS (MiB)", "client_peak_rss_bytes", 1 / B),
                ("Peak requests", "实际峰值并发", "peak_http", 1),
                ("Errors", "错误请求", "failures", 1),
            ],
        )
    )
    io = []
    faster = {"async": [], "thread": []}
    for c in (10, 50, 200, 500):
        av = field("E2A", f"io-async-{c}", "throughput_per_second")
        tv = field("E2A", f"io-thread-{c}", "throughput_per_second")
        if av is not None and tv:
            io.append(f"{c}: {av / tv:.3f}×")
            if av != tv:
                faster["async" if av > tv else "thread"].append(str(c))
    if io:
        a(
            t(
                "Async/thread mean successful throughput ratios at the requested concurrency levels were ",
                "按设定并发数计算，异步与线程的平均成功吞吐之比为 ",
            )
            + ", ".join(io)
            + t(
                ". Read these alongside achieved concurrency, success rates and server load. The HTTP/1.0 thread-per-request origin is a potential shared limit.",
                "。判断收益时应同时看实际并发、成功率与靶场负载。HTTP/1.0 与靶场逐请求线程模型是两种客户端共同面临的潜在限制。",
            )
        )
    if faster["async"] and faster["thread"]:
        a(
            t(
                f"The observed throughput ranking changed with the budget. Async had the higher mean at {', '.join(faster['async'])}, while the thread pool led at {', '.join(faster['thread'])}. At the largest budget of 500 the mean achieved peak was {value('E2A', 'io-async-500', 'peak_http')} concurrent requests for async and {value('E2A', 'io-thread-500', 'peak_http')} for threads. The corresponding mean successful-response P95s were {value('E2A', 'io-async-500', 'p95_seconds', 1000)} and {value('E2A', 'io-thread-500', 'p95_seconds', 1000)} ms. These runs jointly measure client scheduling, HTTP libraries, local TCP, host budgets and the shared origin. They do not identify a single cause of the crossover.",
                f"平均吞吐的领先方向随并发预算发生变化。预算为 {', '.join(faster['async'])} 时异步领先，为 {', '.join(faster['thread'])} 时线程池领先。在预算 500 下，两者实际峰值并发的轮间均值分别为 {value('E2A', 'io-async-500', 'peak_http')} 和 {value('E2A', 'io-thread-500', 'peak_http')}。成功响应的 P95 延迟均值分别为 {value('E2A', 'io-async-500', 'p95_seconds', 1000)} 和 {value('E2A', 'io-thread-500', 'p95_seconds', 1000)} ms。客户端调度、HTTP 库、本机 TCP、Host 约束和靶场共同参与，本组对照没有分离出性能转折的单一原因。",
            )
        )
    a(
        comparison(
            "E2B",
            [
                ("Cold docs/s", "冷启动 文档/s", "cold_documents_per_second", 1),
                ("Warm docs/s", "稳态 文档/s", "steady_documents_per_second", 1),
                ("Warm speedup", "稳态加速比", "steady_speedup", 1),
                (
                    "Cold peak RSS (MiB)",
                    "冷启动峰值 RSS (MiB)",
                    "cold_client_peak_rss_bytes",
                    1 / B,
                ),
            ],
        )
    )
    for load in ("small", "large"):
        results = {
            c: field("E2B", c, "steady_documents_per_second")
            for _, c, k in data["stats"]
            if c.startswith("parse-" + load + "-") and k == "steady_documents_per_second"
        }
        if results:
            best = max(results, key=results.get)
            cold = field("E2B", best, "cold_documents_per_second")
            sync = field("E2B", f"parse-{load}-sync-1", "steady_documents_per_second")
            cold_rates = {c: field("E2B", c, "cold_documents_per_second") for c in results}
            best_cold = max(cold_rates, key=cold_rates.get)
            a(
                t(
                    f"For {load} documents the largest measured mean warm throughput was {fmt(results[best])} documents/s with {best}.",
                    f"{'原始小页' if load == 'small' else '扩展大页'}的最高平均稳态吞吐为 {fmt(results[best])} 文档/s，配置为 {best}。",
                )
            )
            if cold and sync:
                a(
                    t(
                        f"The same executor delivered {fmt(cold)} documents/s with startup included. Its warm rate relative to direct synchronous parsing was {fmt(results[best] / sync)}×. Across the entire cold matrix the highest mean was {fmt(cold_rates[best_cold])} documents/s with {best_cold}. The cold batch contains 256 documents.",
                        f"该配置计入启动与关闭后为 {fmt(cold)} 文档/s，其稳态吞吐相对直接同步解析为 {fmt(results[best] / sync)} 倍。在每轮 256 个文档的完整冷启动对照中，最高均值为 {fmt(cold_rates[best_cold])} 文档/s，对应 {best_cold}。",
                    )
                )
    a(
        t(
            "lxml uses native code, while Python extraction, executor scheduling and process serialization still cost time. These trials measure their joint effect. RSS sums the sampled parent and descendants and can count shared pages twice. Server CPU, request errors and small sample sizes limit inference.",
            "lxml 原生执行、Python 链接提取、调度和进程间传输共同影响观测值。逐项开销尚未分离。采样 RSS 累加父子进程，可能重复计入共享页。靶场资源、失败请求和小样本都会影响解释。",
        )
    )
    a(mdplots("E2"))
    a(t("## E3. Horizontal scaling", "## E3　水平扩展"))
    a(
        block(
            t(
                "Where does throughput depart from ideal scaling?",
                "吞吐从多少组节点开始偏离理想线性扩展？",
            ),
            t(
                "Shared resources, load skew and BFS barriers may limit gains.",
                "共享资源、分区倾斜与 BFS 层间等待可能制约收益。",
            ),
            t(
                "Pair one Fetcher with one Parser. Grow from 1 to 8 pairs on the same 20,000-page, 200-host graph with fixed per-node budgets. All allocated workers must contribute SQL results.",
                "每组为一个 Fetcher 与一个 Parser。在同一 20,000 页、200 Host 图上从 1 组扩至 8 组。每节点并发、线程、预取和限速保持固定。每个配置的 Worker 都须有实际 SQL 结果。",
            ),
        )
    )
    a(
        comparison(
            "E3",
            [
                ("Pages/s", "页/s", "pages_per_second", 1),
                ("Speedup (×)", "加速比", "scaling_speedup", 1),
                ("Efficiency (%)", "并行效率 (%)", "parallel_efficiency", 100),
                ("Peak backlog", "积压峰值", "pages_backlog_peak", 1),
                (
                    "Maximum Fetcher share (%)",
                    "最忙 Fetcher 页数占比 (%)",
                    "max_fetcher_page_fraction",
                    100,
                ),
                ("Redis CPU cores", "Redis CPU 核", "redis_cpu_cores_sample_mean", 1),
                ("PostgreSQL CPU cores", "PostgreSQL CPU 核", "postgres_cpu_cores_sample_mean", 1),
            ],
        )
    )
    a(
        t(
            "Speedup divides by mean one-pair throughput, efficiency divides again by pair count. The total HTTP budget grows from 8 to 64 and total parser threads from 4 to 32. The same host also runs Redis, PostgreSQL and SimWeb. CPU occupancy, protocol synchronization and imbalance offer competing explanations. This design estimates the whole-system scaling curve.",
            "加速比以单组平均吞吐为分母，再除以组数得到并行效率。总 HTTP 并发预算从 8 增至 64，Parser 总线程数从 4 增至 32。Redis、PostgreSQL 和 SimWeb 共享这台物理机。CPU 占用、协议同步和工作量倾斜是相互竞争的解释，实验测得的是整体扩展曲线。",
        )
    )
    if field("E3", "n8", "scaling_speedup") is not None:
        a(
            t(
                f"Eight pairs achieved {value('E3', 'n8', 'scaling_speedup')}× against the ideal 8× reference.",
                "8 组时实测加速比为 " + value("E3", "n8", "scaling_speedup") + "，理想参考值为 8。",
            )
        )
        one = field("E3", "n1", "pages_per_second")
        eight = field("E3", "n8", "pages_per_second")
        a(
            t(
                f"Across the two endpoints mean rates changed from {fmt(one)} to {fmt(eight)} pages/s. Redis occupied {value('E3', 'n1', 'redis_cpu_cores_sample_mean')} and {value('E3', 'n8', 'redis_cpu_cores_sample_mean')} sampled CPU cores respectively. Corresponding PostgreSQL loads were {value('E3', 'n1', 'postgres_cpu_cores_sample_mean')} and {value('E3', 'n8', 'postgres_cpu_cores_sample_mean')} cores. The shared services handle delivery and persistence throughout the run. The experiment did not isolate the contribution of any single service to elapsed time.",
                f"从 1 组扩到 8 组，平均吞吐从 {fmt(one)} 变为 {fmt(eight)} 页/s。Redis 采样 CPU 负载分别为 {value('E3', 'n1', 'redis_cpu_cores_sample_mean')} 和 {value('E3', 'n8', 'redis_cpu_cores_sample_mean')} 核，同期 PostgreSQL 分别占用 {value('E3', 'n1', 'postgres_cpu_cores_sample_mean')} 和 {value('E3', 'n8', 'postgres_cpu_cores_sample_mean')} 核。共享服务同时承接任务交付和持久化工作，单个组件对业务耗时的因果贡献尚未分离。",
            )
        )
    a(mdplots("E3"))
    a(
        t(
            "Fresh Compose projects also produce fresh Fetcher hostnames. These identities enter the hash ring, so page ownership can differ between repetitions at equal replica counts despite identical host-to-partition mappings. Per-node SQL page counts quantify this source of dispersion.",
            "独立 Compose 项目产生新的 Fetcher 主机名，这些标识参与一致性哈希。同样的副本数与 Host→分区映射依然可以形成不同的分区→节点分配。每轮 SQL 页数按实际处理节点统计，可衡量这部分变动。",
        )
    )
    a(t("## E4. Recovery after a worker kill", "## E4　Worker 宕机接管"))
    a(
        block(
            t(
                "Can a healthy session complete each interrupted delivery, and how long does transfer take?",
                "健康会话能否完成原交付，耗时主要落在哪些阶段？",
            ),
            t(
                "Membership and ownership expiration contribute to recovery time.",
                "成员与租约失效等待预计占用部分恢复时间。",
            ),
            t(
                "On the same 20,000-page workload, arm at 20% progress, pause to inventory the real PEL, then kill one Fetcher or Parser without restart. Compare with four paired workers and no fault. Match each original stream, entry, task and stale session to successor claim and completion, including token for Fetchers.",
                "相同 20,000 页靶场、4 组 Worker。在成功页达到 20% 后设置同步点，暂停目标以冻结 PEL 快照，强杀一个 Fetcher 或 Parser 并保持停机。与同配置无故障条件对照。按原 Stream、entry、task、会话关联接管及完成，Fetcher 另核对 token。",
            ),
        )
    )
    a(
        comparison(
            "E4",
            [
                ("Crawl (s)", "业务耗时 (s)", "business_seconds", 1),
                ("Detection (s)", "检测 (s)", "detection_ms", 0.001),
                ("Authority (s)", "新授权 (s)", "takeover_ms", 0.001),
                ("First completed (s)", "首次恢复完成 (s)", "first_recovery_ms", 0.001),
                ("Drain (s)", "全部恢复完成 (s)", "drain_ms", 0.001),
                ("Recovered entries", "恢复条数", "recoveries", 1),
                ("Duplicate GETs", "重复物理 GET", "duplicate_page_requests", 1),
            ],
        )
    )
    a(
        t(
            "The Fetcher checkpoint holds a delivered Frontier entry before its HTTP call. The Parser checkpoint holds a delivered Pages entry before persistence. Other in-flight work can finish or be interrupted. Latencies start at the pre-injection Redis sample. The subsequent freeze-confirmed and kill-confirmed timestamps record the injection interval. Recovery records name the original and successor and contain paired claim and completion events. SimWeb measures duplicate physical requests independently of SQL.",
            "Fetcher 同步点位于 Frontier 已交付、目标 HTTP 调用尚未开始时。Parser 同步点位于 Pages 已交付、事务写入尚未开始时。同节点其他在途任务仍可能被中断。各时间列均从故障前 Redis 采样起算，另存冻结确认和终止确认时间。每轮记录含原会话、接管者及配对的认领和完成事件，SimWeb 独立计数重复物理请求。",
        )
    )
    for role in ("fetcher", "parser"):
        detection = field("E4", role, "detection_ms")
        grant = field("E4", role, "takeover_ms")
        first = field("E4", role, "first_recovery_ms")
        if detection is not None and grant is not None and first is not None:
            a(
                t(
                    f"For the {role}, expiry detection accounted for {fmt(detection / 1000)} s on average. Mean time from detection to successor authority was {fmt((grant - detection) / 1000)} s and from grant to the first completed original delivery {fmt((first - grant) / 1000)} s. Membership detection and lease grants are separate events on the same Redis clock and can be recorded in a different order.",
                    f"{role} 的故障检测平均耗时 {fmt(detection / 1000)} 秒。新授权与检测事件之间的平均时间差为 {fmt((grant - detection) / 1000)} 秒，授权至首次恢复完成为 {fmt((first - grant) / 1000)} 秒。检测和授权由不同协议动作在同一 Redis 时间轴上记录，先后顺序可能互换。",
                )
            )
    a(mdplots("E4"))
    recovered = [
        r
        for r in data["trials"]
        if r["experiment_id"] == "E4" and r["status"] == "valid" and r["condition_id"] != "control"
    ]
    if recovered:
        held = sum(int(r["recoveries"]) for r in recovered)
        repeat_gets = sum(int(r["duplicate_page_requests"]) for r in recovered)
        repeat_pages = sum(int(r["duplicate_successes"]) for r in recovered)
        repeat_edges = sum(int(r["duplicate_edge_records"]) for r in recovered)
        a(
            t(
                f"Across {len(recovered)} kill runs, successors completed all {held} identified original deliveries. SimWeb counted {repeat_gets} repeated physical page requests. Independent scoring found {repeat_pages} duplicate SQL pages and {repeat_edges} duplicate edges.",
                f"{len(recovered)} 轮强杀试验共追踪 {held} 条原交付，全部由接管者完成。SimWeb 实测 {repeat_gets} 次重复物理页面请求，独立对账发现 {repeat_pages} 条重复持久化页面、{repeat_edges} 条重复边。",
            )
        )
    if data["ttl"]:
        ttl = {(r["condition"], r["metric"]): r for r in data["ttl"]}
        a(t("### Sensitivity to expiry periods", "### 有效期敏感性补充"))
        a(
            t(
                "This separately preregistered comparison reuses the three default Fetcher-kill trials. Short and long regimes add three independent trials each. The membership and lease TTLs change together while heartbeat and renewal cadence remain constant. Supplemental runs followed the main blocks.",
                "单独预注册的补充对照复用三轮默认 Fetcher 故障记录，短、长两种设置分别新增三轮独立运行。联合改变成员和租约有效期，保持心跳与续约周期不变。补充运行在主区组之后执行。",
            )
            + " [Protocol](../experiments/e4-ttl.md)"
        )
        columns = [
            ("detection_ms", 0.001, t("Detection (s)", "检测 (s)")),
            ("takeover_ms", 0.001, t("Authority (s)", "新授权 (s)")),
            ("drain_ms", 0.001, t("Drain (s)", "恢复全部 (s)")),
            ("heartbeats_per_second", 1, t("Heartbeats/s", "心跳/s")),
            ("renewals_per_second", 1, t("Lease renewals/s", "续约/s")),
            ("other_expired_sessions", 1, t("Other expired sessions", "其他过期会话")),
        ]
        tests = []
        for regime, durations in [
            ("short", "6 / 9"),
            ("default", "10 / 15"),
            ("long", "15 / 22.5"),
        ]:
            line = [regime, durations, ttl[regime, "drain_ms"]["n"]]
            for metric, multiplier, _ in columns:
                record = ttl[regime, metric]
                line.append(
                    "—"
                    if not record["mean"]
                    else f"{fmt(float(record['mean']) * multiplier)} ± {fmt(float(record['sample_sd']) * multiplier) if record['sample_sd'] else '—'}"
                )
            tests.append(line)
        a(
            table(
                [
                    t("Regime", "条件"),
                    t("Member / lease (s)", "成员 / 租约 (s)"),
                    "n",
                    *[c[2] for c in columns],
                ],
                tests,
            )
        )
        short = ttl["short", "drain_ms"]["mean"]
        long = ttl["long", "drain_ms"]["mean"]
        if short and long:
            a(
                t(
                    f"Mean time to complete all original deliveries was {fmt(float(short) / 1000)} s with short expiry periods and {fmt(float(long) / 1000)} s with long periods. Heartbeat and renewal intervals remained 2 s and 3 s. Different counts of in-flight deliveries and the separate supplementary block also contribute to variation.",
                    f"短有效期组恢复全部原交付平均为 {fmt(float(short) / 1000)} 秒，长有效期组为 {fmt(float(long) / 1000)} 秒，心跳和续约周期始终保持 2 秒和 3 秒。各轮冻结的实际交付数及补充区组的执行时段也会影响结果。",
                )
            )
        a(
            t(
                "Other expirations count distinct sessions outside the intentionally killed one. These observations cannot estimate a production false-expiry probability or separate the member timeout from the partition timeout. Redis command rate includes both control and data work. Detailed trial values retain the injection and recovery evidence.",
                "其他过期数按遭遇非计划失效的不同会话计数。该对照无法给出生产环境中误判概率，也无法分离两个有效期的独立影响。Redis 命令率同时包含控制面与数据面。逐轮记录保留故障注入与接管证据。",
            )
            + " [TTL trials](../experiments/results/e4-ttl-trials.csv) · [TTL summary](../experiments/results/e4-ttl-summary.csv)"
        )
    a(t("## E5. Ownership migration and balance", "## E5　一致性哈希迁移与均衡"))
    a(
        block(
            t(
                "How much ownership moves, and is balanced partition count enough?",
                "需要搬迁多少分区处理权？分区数量均匀时实际工作量是否也均匀？",
            ),
            t(
                "A ring restricts transfers to owners joining or leaving. More virtual nodes may improve balance.",
                "环映射应把迁移约束到加入或离开的所有者，增加虚拟节点可能改善均衡。",
            ),
            t(
                "Use 64 partitions and three prespecified naming cohorts. Compare modulo with 1, 8, 32, 128 and 256 virtual nodes for three membership transitions. Use actual scored formal host/page weights. Three separate live 4→5→4 trials measure assignment-to-settlement time.",
                "64 个逻辑分区、三组预定节点名称，比较取模与 1/8/32/128/256 个虚拟节点的环映射，覆盖三种成员变化。Host 与页面按正式图已核对结果赋权。另以三轮运行中的 4→5→4 变化测量分配至实际交接的耗时。",
            ),
        )
    )
    a(
        comparison(
            "E5",
            [
                ("Moved (%)", "迁移比例 (%)", "migration_fraction", 100),
                ("Partition CV", "分区数 CV", "partition_cv", 1),
                ("Host CV", "Host 数 CV", "host_cv", 1),
                ("Page CV", "页面数 CV", "page_cv", 1),
                ("Unrelated swaps", "原节点间额外交换", "unnecessary_moves", 1),
            ],
        )
    )
    a(
        comparison(
            "E5R",
            [
                ("4→5 moved", "4→5 迁移数", "growth_moved_partitions", 1),
                ("4→5 (s)", "4→5 耗时 (s)", "growth_settlement_ms", 0.001),
                ("5→4 moved", "5→4 迁移数", "shrink_moved_partitions", 1),
                ("5→4 (s)", "5→4 耗时 (s)", "shrink_settlement_ms", 0.001),
                ("New worker pages", "新增节点完成页", "new_fetcher_pages", 1),
            ],
        )
    )
    if field("E5", "4-5-ring-128", "migration_fraction") is not None:
        ring = value("E5", "4-5-ring-128", "migration_fraction", 100)
        mod = value("E5", "4-5-modulo", "migration_fraction", 100)
        a(
            t(
                f"At 4→5 nodes the 128-vnode ring moved {ring}% of partitions versus {mod}% with modulo. Ideal uniform references are 20% and 80%. Each cohort is deterministic and 64 discrete partitions give finite-input variation. During these authority transfers Redis stream data stays in place.",
                f"4→5 时，128 虚拟节点的一致性哈希平均迁移 {ring}% 分区，取模迁移 {mod}%。均匀分布理论参考值分别为 20% 和 80%。64 个离散分区会产生有限输入偏差，每个成员集合的结果是确定的。迁移发生在分区权限层，Redis 消息数据保留原位。",
            )
        )
        one = field("E5", "4-5-ring-1", "partition_cv")
        many = field("E5", "4-5-ring-128", "partition_cv")
        tasks = field("E5", "4-5-ring-128", "page_cv")
        if None not in (one, many, tasks):
            a(
                t(
                    f"After adding the fifth node, mean partition-count CV was {fmt(one)} with one virtual node and {fmt(many)} with 128. Weighting the same 128-vnode allocations by the formal graph's page counts yielded CV {fmt(tasks)}. Only 200 distinct hosts occupy the 64 partitions.",
                    f"增加第五个节点后，一致性哈希在 1 和 128 个虚拟节点下，分区数量的平均变异系数分别为 {fmt(one)} 和 {fmt(many)}。对相同的 128 虚拟节点分配按正式图页面数加权，工作量变异系数为 {fmt(tasks)}。正式图中 200 个 Host 映射到 64 个分区。",
                )
            )
    a(mdplots("E5"))
    a(t("## E6. Elastic capacity and time", "## E6　弹性伸缩与资源效率"))
    a(
        block(
            t(
                "How does KEDA trade completion time against replica occupancy?",
                "KEDA 如何权衡业务完成时间与副本占用？",
            ),
            t(
                "Elastic capacity may trade some fixed-four speed for lower occupancy.",
                "弹性策略可能付出部分固定四副本的速度收益以降低副本占用。",
            ),
            t(
                "Compare fixed 1, fixed 4 and KEDA 1–4 Parsers. All use three Fetchers, one parser worker and one prefetch per Pod, 120 ms additional batch delay, the same 2,400-page graph, source, CPU budgets and sealed seeds. KEDA controls only the elastic group, with its lag, PEL and lag freshness guards active.",
                "固定 1、固定 4、KEDA 1–4 个 Parser 均使用相同 2,400 页、3 Fetcher、每 Pod 单 Worker 和单预取，并在每批加入相同 120 ms 实验延迟。种子封闭、资源配置相同。仅弹性组使用 HPA，保留 lag、PEL 与采样新鲜度保护。",
            ),
        )
    )
    a(
        comparison(
            "E6",
            [
                ("Business (s)", "业务耗时 (s)", "business_seconds", 1),
                ("Pages/s", "页/s", "pages_per_second", 1),
                ("Peak Ready Pods", "Ready 峰值", "max_ready", 1),
                ("Peak backlog", "积压峰值", "peak_backlog", 1),
                ("Desired, business (replica·s)", "业务期望副本秒", "desired_business_seconds", 1),
                (
                    "Desired, +90 s (replica·s)",
                    "含90秒尾期期望副本秒",
                    "desired_observation_seconds",
                    1,
                ),
                ("Actual Pod·s, +90 s", "含尾期实际 Pod 秒", "pod_observation_seconds", 1),
            ],
        )
    )
    elastic = field("E6", "elastic", "desired_observation_seconds")
    auto_time = field("E6", "elastic", "business_seconds")
    fixed = field("E6", "fixed-4", "desired_observation_seconds")
    if elastic is not None and fixed:
        a(
            t(
                f"Mean desired replica occupancy for KEDA over business time plus a common 90 s tail was {fmt(elastic)} replica·s. Its relative change from the Fixed-4 mean was {fmt((elastic / fixed - 1) * 100)}%. These integrals use left-step observations. Actual Pod and active-session integrals are retained separately. The synthetic batch wait is part of the workload.",
                f"业务期加统一 90 秒观测尾期，KEDA 平均期望副本占用为 {fmt(elastic)} 副本秒，相对固定 4 副本的变化为 {fmt((elastic / fixed - 1) * 100)}%。积分采用相邻观测的左端值，实际 Pod 与有效会话另行积分。该结论受实验批次延迟约束。",
            )
        )
        business_share = field("E6", "elastic", "desired_business_savings_fraction")
        if business_share is not None:
            a(
                t(
                    f"During crawling alone, mean desired occupancy was only {fmt(100 * business_share)}% below Fixed-4. Most of the measured saving accrued during the common observation tail. Mean time from the first observed over-target sample to increased desired replicas was {value('E6', 'elastic', 'decision_seconds')} s. Newly added Parsers first completed work {value('E6', 'elastic', 'capacity_seconds')} s after the desired count rose. Sampling and readiness probes determine the resolution of those milestones.",
                    f"单看业务处理窗口，KEDA 的期望副本秒较 Fixed-4 仅少 {fmt(100 * business_share)}%，节省的容量主要出现在共同观测尾期。积压首次被采到超过阈值至期望副本增加平均需 {value('E6', 'elastic', 'decision_seconds')} 秒。期望副本增加后，平均 {value('E6', 'elastic', 'capacity_seconds')} 秒观测到新 Parser 完成任务。采样周期和就绪探针限制了里程碑的测量精度。",
                )
            )
        one_time = field("E6", "fixed-1", "business_seconds")
        four_time = field("E6", "fixed-4", "business_seconds")
        if one_time and four_time and auto_time is not None:
            a(
                t(
                    f"Elastic completion time differed by {fmt(100 * (auto_time / one_time - 1))}% from Fixed-1 and {fmt(100 * (auto_time / four_time - 1))}% from Fixed-4. A positive difference denotes a longer elapsed time.",
                    f"KEDA 业务耗时相对 Fixed-1 变化 {fmt(100 * (auto_time / one_time - 1))}%，相对 Fixed-4 变化 {fmt(100 * (auto_time / four_time - 1))}%。正值表示业务完成耗时更长。",
                )
            )
    a(mdplots("E6"))
    for n, (_, measured) in enumerate(data["natural"], 1):
        a(t("### Supplementary run without injected delay", "### 无人工延迟的单轮观察"))
        a(
            t(
                f"Zero-delay observation `E6-natural-o{n}` completed {fmt(measured['successful_pages'])} pages and {fmt(measured['observed_edges'])} edges in {fmt(measured['business_seconds'])} s. Peak desired and Ready Parsers were {fmt(measured['max_desired'])} and {fmt(measured['max_ready'])}. Peak measured lag + PEL was {fmt(measured['peak_delivery_work'])}. This single observation has no zero-delay fixed-capacity control to quantify a speedup.",
                f"零附加延迟观测 `E6-natural-o{n}` 在 {fmt(measured['business_seconds'])} 秒内处理 {fmt(measured['successful_pages'])} 页及 {fmt(measured['observed_edges'])} 条边，全部通过独立校验。期望和就绪 Parser 峰值分别为 {fmt(measured['max_desired'])} 和 {fmt(measured['max_ready'])}，可测 lag + PEL 峰值为 {fmt(measured['peak_delivery_work'])}。本项仅一次观察，缺少同条件固定容量对照，无法估计无延迟负载的加速比。",
            )
            + t(
                " [Protocol](../experiments/natural-load.md) · [Measurements](../experiments/results/e6-natural.csv) · [Observed time series](../experiments/results/e6-natural-timeline.csv)",
                " [协议](../experiments/natural-load.md) · [观测数据](../experiments/results/e6-natural.csv) · [实测时间序列](../experiments/results/e6-natural-timeline.csv)",
            )
        )
    a(t("## E7. Exact and probabilistic admission", "## E7　精确与概率去重"))
    a(
        block(
            t(
                "How much memory is saved, and how do false positives affect coverage?",
                "空间节省多少，误判如何改变真实遍历覆盖率？",
            ),
            t(
                "A fixed Bloom key should use fewer bytes and may reject new URLs.",
                "固定容量 Bloom 预计节省键内存，同时可能拒绝合法新 URL。",
            ),
            t(
                "Each of three independent cohorts inserts 160,000 unique URLs and probes one million disjoint negatives in Redis. Compare SET and NONSCALING filters at 1%, 0.1%, 0.01%. In separate 20,000-page HTTP crawls, the selected Redis structure controls admission. An independent audit logs first-discovery mistakes without repairing them.",
                "三组独立 URL 样本分别插入 160,000 个唯一 URL，查询 100 万个与插入集合不相交的负例，比较 SET 与目标误判率 1%、0.1%、0.01% 的 NONSCALING Bloom。在另行执行的 20,000 页 HTTP 爬取中，由所选 Redis 数据结构实际决定准入，独立审计记录首次发现误拒。",
            ),
        )
    )
    a(
        comparison(
            "E7A",
            [
                ("Key (MiB)", "键内存 (MiB)", "key_memory_bytes", 1 / B),
                ("B/input URL", "每输入 URL 字节", "bytes_per_attempted_url", 1),
                ("Observed FPR (%)", "实测 FPR (%)", "measured_fpr", 100),
                ("False negatives", "假阴性", "false_negative_queries", 1),
                ("Negative probes/s", "负例查询/s", "negative_queries_per_second", 1),
            ],
        )
    )
    a(
        comparison(
            "E7B",
            [
                ("Coverage (%)", "页面覆盖 (%)", "coverage", 100),
                ("Direct rejections", "直接误拒 URL", "direct_false_positive_urls", 1),
                ("Never discovered", "从未发现页", "indirect_missing_urls", 1),
                ("Missing pages", "最终漏页", "missing_pages", 1),
                ("Missing edges", "缺失边", "missing_edges", 1),
                ("Duplicate HTTP", "重复 HTTP", "duplicate_physical_requests", 1),
            ],
        )
    )
    bloom_space = []
    for c in ("p01", "p001", "p0001"):
        m = field("E7A", c, "theoretical_bits")
        if m is None:
            continue
        bloom_space.append(
            [
                value("E7A", c, "target_fpr", 100),
                fmt(m / 8),
                value("E7A", c, "theoretical_hash_functions"),
                value("E7A", c, "bloom_allocated_bytes"),
                value("E7A", c, "key_memory_bytes"),
            ]
        )
    if bloom_space:
        a(
            table(
                [
                    t("Target FPR (%)", "目标 FPR (%)"),
                    t("Ideal bit-array (B)", "理论位数组 (B)"),
                    t("Ideal hash count", "理论哈希次数"),
                    "BF.INFO SIZE (B)",
                    "MEMORY USAGE (B)",
                ],
                bloom_space,
            )
        )
        a(
            t(
                "The continuous optimum sets the number of bits to −n ln(p)/(ln 2)² and the hash count to (m/n) ln 2. Redis reports filter allocation and whole-key memory separately. Query timing includes the batched local Redis client. Negative probes were performed after all attempted insertions. False positives seen while filling a filter have a different denominator.",
                "连续最优位数为 −n ln(p)/(ln 2)²，最优哈希次数为 (m/n) ln 2。表中分别列出 Redis 报告的过滤器分配和整个键内存。查询吞吐包含本机客户端批处理。负例查询在全部尝试插入后执行，与逐步填充过滤器时的首次发现误拒使用不同分母。",
            )
        )
    a(
        t(
            "FPR uses disjoint negative queries as its denominator. Direct coverage loss counts real first discoveries. The offline scorer also counts pages cut off from all observed paths. Bloom's key footprint excludes scheduler and audit storage. Experiments reuse deterministic admission order, so repeated coverage can have zero spread. Exact admission remains the production baseline for complete coverage.",
            "FPR 的分母是严格不相交的负例查询，直接覆盖损失计算真实首次发现时的误拒。离线对账另统计所有访问路径被阻断的页面。键内存仅计 Redis 结构，调度和审计也占用内存。重复遍历的准入顺序固定，因此覆盖率的轮间标准差可能为零。完整覆盖要求下，系统继续默认精确准入。",
        )
    )
    exact_bytes = field("E7A", "exact", "key_memory_bytes")
    for condition in ("p01", "p001", "p0001"):
        measured = field("E7A", condition, "key_memory_bytes")
        loss = field("E7B", condition, "missing_pages")
        if exact_bytes and measured is not None and loss is not None:
            savings = 100 * (1 - measured / exact_bytes)
            a(
                t(
                    f"{condition}: mean Redis key memory was {fmt(savings)}% below SET in the microbenchmark with 160,000 distinct URL inputs per Redis key. In the separate 20,000-page HTTP traversal that policy missed {fmt(loss)} pages on average.",
                    f"{condition} 的 Redis 键内存在每个 Redis 键接收 16 万个不同 URL 输入的微基准中比 SET 平均少 {fmt(savings)}%。在另行进行的 2 万页 HTTP 遍历中，该策略平均缺失 {fmt(loss)} 页。",
                )
            )
    a(mdplots("E7"))
    audited = [r for r in data["trials"] if r["experiment_id"] == "E7B" and r["status"] == "valid"]
    if audited and all(int(row["indirect_missing_urls"]) == 0 for row in audited):
        a(
            t(
                f"Across all {len(audited)} traversals every missing page had itself been discovered and falsely rejected. No page became unreachable solely because all paths to it were blocked. The same site graph and discovery order were used in every replicate. A graph with bottleneck links can propagate a false rejection differently.",
                f"{len(audited)} 轮遍历中，每个漏页都曾被真实发现并直接误拒，间接失访为零。三轮使用同一图和发现顺序，有单一必经链接的其他图可能进一步放大覆盖损失。",
            )
        )
    a(t("## Cross-study interpretation", "## 综合讨论"))
    if e1 and field("E7B", "p01", "missing_pages") is not None:
        a(
            t(
                f"**Coverage requirements determine admission policy.** E1 reproduced every page across {len(e1)} distributed exact runs. In the smaller E7 traversal, exact admission missed {value('E7B', 'exact', 'missing_pages')} pages on average and the 1% filter missed {value('E7B', 'p01', 'missing_pages')}. The filter saves memory on a membership key, at the cost measured by this graph's actual HTTP discovery paths.",
                f"**覆盖要求影响准入策略。** E1 的 {len(e1)} 轮分布式精确爬取均覆盖全图。E7 的较小靶场上，精确准入平均遗漏 {value('E7B', 'exact', 'missing_pages')} 页，目标 1% 的过滤器遗漏 {value('E7B', 'p01', 'missing_pages')} 页。节省的是成员判断所用 Redis 键的空间，覆盖损失由图上实际可用的 HTTP 发现路径决定。",
            )
        )
    if (
        field("E5R", "resize", "growth_settlement_ms") is not None
        and field("E4", "fetcher", "drain_ms") is not None
    ):
        a(
            t(
                f"**Graceful changes and failures require different budgets.** After a planned 4→5 assignment, actual leases settled in {value('E5R', 'resize', 'growth_settlement_ms', 0.001)} s on average. After a Fetcher kill, the original deliveries finished in {value('E4', 'fetcher', 'drain_ms', 0.001)} s after fault injection. These clocks start at different protocol events. A planned transfer avoids the membership and lease expiry waits involved in recovering an abrupt failure.",
                f"**计划扩容与异常接管需要不同的时间预算。** 4→5 计划分配发布后，实际租约平均 {value('E5R', 'resize', 'growth_settlement_ms', 0.001)} 秒完成交接。强杀 Fetcher 后，原交付平均在注入后 {value('E4', 'fetcher', 'drain_ms', 0.001)} 秒全部完成。两组计时起点不同，计划交接允许原节点主动释放，异常接管还涉及成员和租约有效期限。",
            )
        )
    if (
        field("E3", "n8", "parallel_efficiency") is not None
        and elastic is not None
        and auto_time is not None
    ):
        a(
            t(
                f"**Capacity has a measurable time cost.** E3's eight worker pairs used {value('E3', 'n8', 'parallel_efficiency', 100)}% of ideal linear efficiency on a shared machine. Under E6's distinct delayed-parser workload, KEDA used {fmt(elastic)} desired replica·s and finished in {fmt(auto_time)} s. Decisions about capacity need both elapsed time and occupied replicas. Comparing the two deployments' raw throughput would mix different workloads and budgets.",
                f"**容量选择同时涉及时间与资源。** E3 在共享主机上的 8 组节点达到理想线性效率的 {value('E3', 'n8', 'parallel_efficiency', 100)}%。另在 E6 的解析延迟负载下，KEDA 占用 {fmt(elastic)} 个期望副本秒，业务耗时 {fmt(auto_time)} 秒。部署选择须同时考虑完成时间与容量占用，两组数据使用不同工作负载与资源预算。",
            )
        )
    a(t("## Limitations and threats to validity", "## 局限与有效性威胁"))
    a(
        t(
            "**Internal validity.** Shuffling within repeat blocks reduces ordering bias. OS caches, background activity, thermal throttling and measurement overhead can still vary. Container CPU and RSS are sampled and can miss short peaks. Fresh state per trial isolates database growth. Timer boundaries and polling error matter for short events. Gate progress and the number of deliveries pinned at injection can vary. The host does not provide verified temperature or throttling telemetry.",
            "**内部有效性。** 区组内打乱顺序有助于控制顺序效应。操作系统缓存、后台任务、温度和采样开销仍可能变化。CPU、RSS 与积压的定时采样可能遗漏瞬时峰值。每轮独立状态控制数据库增长。短事件受计时边界及轮询间隔影响，故障前的实际工作量随调度变化。主机没有可靠的温度与降频测量。",
        )
    )
    a(
        t(
            "**External validity.** All nodes share one physical machine. The deterministic HTML corpus uses HTTP/1.0, closed seeds and global BFS. It does not cover JavaScript rendering, external websites or cross-host network partitions. Redis and PostgreSQL each remain a single failure domain. Replica-seconds measure capacity occupancy, not cloud billing or CPU time. Lease fencing allows repeated physical requests during failures. Monitoring freshness and Kubernetes probes introduce observation delays.",
            "**外部有效性。** 全部节点共享一台物理机。合成靶场使用 HTTP/1.0、封闭种子与全局 BFS，未覆盖 JavaScript 渲染、真实站点多样性或跨主机网络分区。单 Redis 和单 PostgreSQL 保留共享故障域。副本秒度量容量占用，不能直接换算云账单或 CPU 时间。租约隔离允许故障时重发物理 HTTP。监控新鲜度与 Kubernetes 探针均存在观察时延。",
        )
    )
    a(
        t(
            "**Statistical scope.** Three replicates support descriptive comparisons. Sample SD conveys observed spread within this environment. Theory-based hash/FPR predictions and observed coverage answer different questions.",
            "**统计边界。** 每条件三轮适合描述性比较。标准差表示本机实测离散程度。研究未进行显著性检验，理论迁移比例、目标 FPR 和真实覆盖率分属不同层次。",
        )
    )
    a(t("## Reproduce the study", "## 复现说明"))
    a(
        t(
            "To verify the public statistics and redraw all 14 figures from the small published dataset, run the following commands from the repository root.",
            "从仓库根目录执行以下命令，即可使用公开的小型数据集复算统计并重绘全部 14 张图。",
        )
    )
    a("""```sh
python -m pip install -r experiments/requirements-analysis.txt
python scripts/p7_publish.py redraw
```""")
    a(
        t(
            "Use the project Python 3.12 environment and follow the prerequisites in the protocol and study guides. Run one scheduler at a time. Each attempt writes to a new directory. Statistics and figures can be regenerated independently after raw trials are available.",
            "使用项目 Python 3.12 环境，按冻结协议和实验指南准备本机服务。同一时刻运行一个调度器，每个尝试写入新目录。已有原始记录可直接重新统计和出图。",
        )
    )
    a("""```sh
python scripts/p7.py status
python scripts/p7.py run --experiment E3 --condition n2 --rep 1
python scripts/p7.py verify
python scripts/p7.py analyze
python scripts/p7_report.py
```""")
    a(
        "[Matrix](../experiments/matrix.toml) · [HTTP & parser benchmark](../experiments/e2.md) · [Bloom measurements](../experiments/e7.md) · [Figure captions and source coordinates](../experiments/results/figures/README.md)"
    )
    return "\n\n".join(p for p in parts if p) + "\n"


CHECKLIST = {
    "A": [
        ("实验协议已冻结并记录", "protocol"),
        ("实验矩阵完整", "matrix"),
        ("实验条件及控制变量明确", "protocol"),
        ("正式性能条件至少三次独立运行", "all"),
        ("计时口径统一", "protocol"),
        ("实验运行顺序及环境有记录", "env"),
        ("失败试验和异常结果保留", "trials"),
        ("统计结果可从原始数据重新计算", "tables"),
    ],
    "B": [
        ("E1 三次正式 16 万页完整对账", "E1"),
        ("E2-A 线程池抓取基线实际可用", "E2A"),
        ("E2-A 完成 10/50/200/500 并发对照并如实报告资源限制", "E2A"),
        ("E2-B 同步、线程、进程解析对照", "E2B"),
        ("E2 结果一致、资源统计充分", "E2"),
        ("E3 完成 1/2/4/8 组水平扩展实验", "E3"),
        ("E3 加速比及并行效率正确", "E3"),
        ("E4 无故障、Fetcher、Parser 故障三组重复实验", "E4"),
        ("E4 关键遗留任务确实自动接管", "E4"),
        ("E4 各有效故障运行完整对账", "E4"),
        ("E5 哈希环与取模对照", "E5"),
        ("E5 虚拟节点与负载均衡分析", "E5"),
        ("E6 固定 1、固定 4、KEDA 对照", "E6"),
        ("E6 自动扩缩容证据充分", "E6"),
        ("E6 副本秒及性能资源权衡计算正确", "E6"),
        ("E7 精确集合与 Bloom 微基准", "E7A"),
        ("E7 实测内存及误判率正确", "E7A"),
        ("E7 真实爬取覆盖率影响", "E7B"),
        ("E7 保留默认精确去重模式", "exact"),
    ],
    "C": [
        ("每项实验包含研究问题及假设", "methods"),
        ("原始数据完整", "all"),
        ("均值及样本标准差计算正确", "tables"),
        ("图表由实测数据自动生成", "figures"),
        ("图表具有 PNG 和 SVG 版本", "figures"),
        ("指标定义清楚", "methods"),
        ("实验结论有充分证据", "review"),
        ("局限与有效性威胁完整", "methods"),
    ],
    "D": [
        ("全部 211 项既有回归测试通过", "baseline"),
        ("新增实验及统计测试通过", "tests"),
        ("Ruff 通过", "lint"),
        ("实验脚本支持独立复跑", "runner"),
        ("实验脚本支持从中断继续", "runner"),
        ("实验报告完整", "methods"),
        ("双语 README 更新", "readme"),
        ("GitHub Actions 回归 CI 通过", "CI"),
        ("Kubernetes CI 通过", "KCI"),
        ("原始证据及必要真实截图保留", "screens"),
        ("未提前进入 P8", "scope"),
    ],
}


def delivery(root, data, env, cn, figures):
    from xml.etree import ElementTree

    meta = read(root / "github.json") if (root / "github.json").is_file() else {}
    index = data["index"]["conditions"]
    study_groups = {
        k: [x for x in index if x["experiment_id"] == k]
        for k in {x["experiment_id"] for x in index}
    }
    complete = {
        k: bool(v) and all(x["valid"] == x["planned"] and not x["missing"] for x in v)
        for k, v in study_groups.items()
    }
    complete["E2"] = complete["E2A"] and complete["E2B"]
    formal = all(complete.values())
    public_report = ROOT / "docs/evaluation.zh-CN.md"

    def link(path, label=None):
        path = Path(path)
        return f"[{label or path.name}]({relative(path, root)})" if path.exists() else "待补证据"

    def github(key):
        val = meta.get(key)
        if not val:
            return "待验证"
        if val.startswith("https://"):
            return f"[{key}]({val})"
        return val

    tests = {}
    for name in ("baseline", "final"):
        jf = root / (name + "-junit.xml")
        cf = root / (name + "-coverage.xml")
        if jf.is_file() and cf.is_file():
            suite = ElementTree.parse(jf).find("testsuite")
            c = ElementTree.parse(cf).getroot().attrib
            stats = {k: int(suite.attrib[k]) for k in ("tests", "errors", "failures", "skipped")}
            cv = (
                100
                * (int(c["lines-covered"]) + int(c["branches-covered"]))
                / (int(c["lines-valid"]) + int(c["branches-valid"]))
            )
            tests[name] = {
                **stats,
                "combined": cv,
                "lines": 100 * float(c["line-rate"]),
                "branches": 100 * float(c["branch-rate"]),
            }
    ok_tests = {
        k: sum(s[i] for i in ("errors", "failures", "skipped")) == 0 for k, s in tests.items()
    }
    reviewers = root / "review/independent.zh-CN.md"
    validated = bool(reviewers.exists() and formal)
    charts = all(
        (figures / f"{stem}.{ext}").is_file()
        for names in PLOTS.values()
        for stem in names
        for ext in ("png", "svg")
    )
    repo_protocol = ROOT / "experiments/protocol.md"
    table_dir = root / "summary"
    test_counts = {k: v["tests"] for k, v in tests.items()}
    current_figures = link(figures / "README.md", "全部图表与图注")
    capture = root / "screenshots/sources.jsonl"
    info = {
        "protocol": (repo_protocol.exists(), link(repo_protocol)),
        "matrix": (True, link(ROOT / "experiments/matrix.toml")),
        "all": (formal, link(table_dir / "experiment-index.json")),
        "env": (
            (root / "execution-order.jsonl").exists(),
            link(root / "execution-order.jsonl") + " · " + link(root / "environment.json"),
        ),
        "trials": (bool(data["trials"]), link(table_dir / "trials.csv")),
        "tables": (validated, link(table_dir / "summary.csv") + " · " + link(reviewers)),
        "exact": (
            complete["E7B"] and ok_tests.get("final", False),
            link(ROOT / "scripts/p7_e7.py") + " · " + link(root / "final-junit.xml"),
        ),
        "methods": (formal and public_report.is_file(), link(public_report)),
        "figures": (formal and charts, current_figures),
        "review": (validated, link(reviewers)),
        "baseline": (
            ok_tests.get("baseline", False) and test_counts.get("baseline") == 211,
            link(root / "baseline-junit.xml"),
        ),
        "tests": (
            ok_tests.get("final", False) and test_counts.get("final", 0) > 211,
            link(root / "final-junit.xml"),
        ),
        "lint": (
            (root / "final-lint.log").is_file()
            and "All checks passed!"
            in (root / "final-lint.log").read_text(encoding="utf-8-sig", errors="replace"),
            link(root / "final-lint.log"),
        ),
        "runner": (
            ok_tests.get("final", False) and formal,
            link(ROOT / "scripts/p7.py") + " · " + link(root / "final-junit.xml"),
        ),
        "readme": (
            all(
                "evaluation" in (ROOT / file).read_text(encoding="utf-8")
                for file in ("README.md", "README.zh-CN.md")
            ),
            link(ROOT / "README.md") + " · " + link(ROOT / "README.zh-CN.md"),
        ),
        "CI": (
            bool(meta.get("pr_ci") and (meta.get("verified") or meta.get("pr_verified"))),
            github("pr_ci"),
        ),
        "KCI": (
            bool(meta.get("pr_kube") and (meta.get("verified") or meta.get("pr_verified"))),
            github("pr_kube"),
        ),
        "screens": (
            capture.is_file() and len(list(capture.parent.glob("*.png"))) >= 5 and formal,
            link(capture),
        ),
        "scope": (validated, link(reviewers)),
    }
    for study, ok in complete.items():
        info[study] = (
            ok,
            link(root / study, study)
            if (root / study).exists()
            else link(table_dir / "summary.csv"),
        )
    checkrows = []
    for group, checks in CHECKLIST.items():
        for j, (label, key) in enumerate(checks, 1):
            passed, evidence = info[key]
            checkrows.append([f"{group}{j:02}", label, "通过" if passed else "待验证", evidence])
    assert len(checkrows) == 46
    passed = sum(r[2] == "通过" for r in checkrows)
    out = []
    a = out.append
    a("# ElasticCrawler P7 阶段交付报告")
    a("## 1. 总体完成状态")
    a(
        f"验收清单共 46 项，当前 {passed} 项通过。已获得 {sum(r['valid'] for r in index)} / {sum(r['planned'] for r in index)} 项有效实验观测。"
        + (
            "全部验收与合并后 CI 完成。"
            if passed == 46 and meta.get("verified")
            else "远端交付、复核或未完成实验的状态见后文。"
        )
    )
    a("## 2. GitHub 交付")
    a(
        table(
            ["项目", "实际记录"],
            [
                [label, github(key)]
                for label, key in [
                    ("Pull Request", "pr"),
                    ("最终实现 SHA", "implementation"),
                    ("main 合并 SHA", "merge"),
                    ("PR 回归 CI", "pr_ci"),
                    ("PR Kubernetes CI", "pr_kube"),
                    ("main 回归 CI", "main_ci"),
                    ("main Kubernetes CI", "main_kube"),
                    ("本地分支与工作区", "workspace"),
                ]
            ],
        )
    )
    a("## 3. 环境与正式方法")
    a(
        f"{env['platform']}，{env['physical_cores']} 物理核心 / {env['logical_cpus']} 逻辑 CPU、{env['memory_bytes'] / 2**30:.2f} GiB 内存。Docker {env['docker']['server']} 可用 {env['docker']['memory_bytes'] / 2**30:.2f} GiB。Kubernetes {env['kubernetes']['serverVersion']['gitVersion']}，{env['keda_image']}。测试开始前 D 盘可用 {env['free_disk_bytes'] / 2**30:.1f} GiB。采集时未能可靠取得 CPU 温度和降频计数。"
        + " "
        + link(root / "environment.json", "环境与版本")
    )
    a(
        "正式条件和控制变量在测量前冻结。一个独占调度锁串行执行负载。区组内由固定种子生成条件顺序。每轮使用新 run_id 并保留该次尝试。分布式业务以首次有效分配至权威终态的 Redis 时间计，其他各段分别使用独立计时。 "
        + link(repo_protocol, "协议")
        + " · "
        + link(ROOT / "experiments/matrix.toml", "矩阵")
        + " · "
        + link(root / "execution-order.jsonl", "实际开始顺序")
    )
    a("## 4. 实验矩阵与逐轮数据")
    a(
        table(
            ["分组", "条件", "计划", "有效", "失败", "中断", "原始目录"],
            [
                [
                    r["experiment_id"],
                    r["condition_id"],
                    r["planned"],
                    r["valid"],
                    r["failed"],
                    r["interrupted"],
                    link(root / r["experiment_id"] / r["condition_id"], "尝试记录"),
                ]
                for r in index
            ],
        )
    )
    a(
        "逐轮原始数值、统计单位、有效性、样本标准差、中位数与极值均可独立读取。 "
        + link(table_dir / "trials.csv")
        + " · "
        + link(table_dir / "summary.csv")
        + " · "
        + link(table_dir / "experiment-index.json")
    )
    a("## 5. E1—E7 实测结果")
    # Reuse the research results and make their vector/image references local.
    content = cn.split("## E1", 1)[1].split("## 综合讨论", 1)[0].strip()
    content = ("## E1" + content).replace("\n## E", "\n### E").replace("## E1", "### E1", 1)
    content = content.replace("../experiments/results/figures/", relative(figures, root) + "/")
    content = content.replace("../experiments/", relative(ROOT / "experiments", root) + "/")
    a(content)
    a("## 6. 综合发现")
    a(cn.split("## 综合讨论", 1)[1].split("## 局限", 1)[0].strip())
    a(
        "公开双语报告提供指标解释及图注。 "
        + link(public_report)
        + " · "
        + link(ROOT / "docs/evaluation.md")
    )
    a("## 7. 自动化测试")
    a(
        table(
            [
                "命令及阶段",
                "通过",
                "失败",
                "错误",
                "跳过",
                "行覆盖 (%)",
                "分支覆盖 (%)",
                "合并 (%)",
                "证据",
            ],
            [
                [
                    f"python scripts/dev.py test · {k}",
                    s["tests"] - s["failures"] - s["errors"] - s["skipped"],
                    s["failures"],
                    s["errors"],
                    s["skipped"],
                    fmt(s["lines"]),
                    fmt(s["branches"]),
                    fmt(s["combined"]),
                    link(root / (k + "-junit.xml")),
                ]
                for k, s in tests.items()
            ],
        )
    )
    if "final" in tests and "baseline" in tests:
        a(
            f"新增 {test_counts['final'] - test_counts['baseline']} 项，退出状态见运行日志。 "
            + link(root / "final-test.log")
            + " · "
            + link(root / "final-lint.log")
        )
    a("## 8. 局限、异常与独立审查")
    a(cn.split("## 局限与有效性威胁", 1)[1].split("## 复现说明", 1)[0].strip())
    bad = [r for r in data["trials"] if r["status"] in ("failed", "interrupted")]
    if bad:
        a(
            table(
                ["run_id", "试验状态", "诊断"],
                [[r["run_id"], r["status"], r.get("reason") or "见试验 stdout.log"] for r in bad],
            )
        )
    else:
        a("当前正式数据集中未记录失败或中断的尝试。前置环境检查与预实验单独保存。")
    a(
        "独立复核覆盖原始记录、条件完整性、计时窗口、故障关联、弹性与 Bloom 分母，以及图表坐标。 "
        + link(reviewers)
        + " · "
        + link(root / "review", "复核记录")
        + " · "
        + link(root / "pilots", "Compose 预实验")
        + " · "
        + link(root / "pilot", "其他预实验")
    )
    a("## 9. 逐项验收与证据")
    a(table(["编号", "验收项", "状态", "证据"], checkrows))
    a("## 10. P8 素材索引")
    a(
        table(
            ["素材", "所在位置"],
            [
                [
                    "架构及消息链路",
                    link(ROOT / "docs/architecture.md")
                    + " · "
                    + link(ROOT / "docs/distributed.md"),
                ],
                [
                    "租约交接及消息恢复时序图",
                    link(ROOT / "docs/partition-leases.md")
                    + " · "
                    + link(ROOT / "docs/fault-recovery.md"),
                ],
                [
                    "核心代码",
                    link(ROOT / "src/elasticcrawler/engine.py")
                    + " · "
                    + link(ROOT / "src/elasticcrawler/distributed/state.lua")
                    + " · "
                    + link(ROOT / "src/elasticcrawler/distributed/ring.py"),
                ],
                ["真实运行截图", link(root / "screenshots") + " · " + link(ROOT / "docs/images")],
                [
                    "正式图表、图注和逐点绘图数据",
                    current_figures + " · " + link(figures / "figure-data.csv"),
                ],
                [
                    "关键数据和技术结论",
                    link(table_dir / "summary.csv") + " · " + link(public_report),
                ],
                [
                    "复现与演示入口",
                    link(ROOT / "scripts/p7.py")
                    + " · "
                    + link(ROOT / "docs/kubernetes-experiments.md")
                    + " · "
                    + link(ROOT / "docs/demo.md"),
                ],
                [
                    "适用范围与已知局限",
                    link(public_report, "实验威胁与讨论")
                    + " · "
                    + link(ROOT / "docs/autoscaling.md"),
                ],
            ],
        )
    )
    return "\n\n".join(out) + "\n"


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--root", type=Path, default=ROOT / "artifacts/p7")
    cli.add_argument(
        "--preview",
        action="store_true",
        help="keep incomplete draft reports in the ignored summary directory",
    )
    cli.add_argument(
        "--delivery-only", action="store_true", help="refresh the local dossier after remote CI"
    )
    args = cli.parse_args()
    root = args.root.resolve()
    data = load(root / "summary")
    env = read(root / "environment.json")
    if not args.preview and any(g["missing"] for g in data["index"]["conditions"]):
        cli.error("incomplete matrix; use --preview for local work in progress")
    figures = root / "figures"
    cn = evaluation(data, env, True, figures)
    if not args.delivery_only:
        out = root / "summary" if args.preview else ROOT / "docs"
        (out / "evaluation.zh-CN.md").write_text(cn, encoding="utf-8")
        (out / "evaluation.md").write_text(evaluation(data, env, False, figures), encoding="utf-8")
    target = root / ("summary/P7-preview.zh-CN.md" if args.preview else "P7-delivery.zh-CN.md")
    target.write_text(delivery(root, data, env, cn, figures), encoding="utf-8")
    print(f"Rendered {target.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
