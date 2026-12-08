# Report API + Grafana 本地演示

本演示用 C++ 或 Rust SDK 记录模拟请求。SDK 通过 HTTP 提交完整的 UTC 分钟批次，http-server 同步写入 ClickHouse，Grafana 从同一张表读取图表数据。演示与根栈共用看板、数据源和只读账号的配置，各自使用独立的端口和数据卷。[共享配置](../grafana/)

## 启动

在本目录用 Compose 启动 ClickHouse、HTTP 服务和 Grafana，然后在宿主机运行一个流量生成器。两个生成器的默认目标都是每秒调用 **1,000,000 次**。

```bash
docker compose up -d --build --wait
```

### 在本机指定 QPS

启动演示栈后，从仓库根目录运行下列任一生成器。示例均以每秒 20,000 次为目标。

**C++** 在仓库根目录构建 Release 版的压测目标并运行。需要 CMake、libcurl 和 hdrhistogram_c。[C++ 入口](../cpp/tests/traffic.cpp) · [构建依赖](../README.md#cpp)

```bash
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release -DREPORT_API_BUILD_TESTS=ON
cmake --build cpp/build --target report_api_traffic
APP_ENV=dev-cpp ./cpp/build/report_api_traffic --qps 20000
```

**Rust** 在仓库根目录运行 Release 版示例。Rust 进程在退出时输出同一份上报统计。[Rust 入口](../rust/examples/traffic.rs)

```bash
(cd rust && APP_ENV=dev-rust cargo run --locked --release --example traffic -- --qps 20000)
```

两个入口均接受 `--qps` 或 `-qps` 加正整数，控制本进程每秒调用 SDK 的次数。宿主机默认连接 `http://localhost:18180`，可通过 `INGEST_ENDPOINT` 和 `HTTP_AUTH_TOKEN` 设置上报地址和令牌。每个进程使用一个 reporter。在 100 万 QPS 下，20 个生产线程共用 10 ms 节拍，每拍各逐条调用 500 次，按已完成调用计数。每 10 秒，`traffic stats` 输出 `target_qps`、根据实际调用数计算的 `actual_qps` 和累计调用数 `total_reports`。目标超过单进程吞吐时，以实际值为准。

`total_reports` 和 `actual_qps` 包含预热期间的调用。首个 UTC 分钟窗口打开前，`reporter stats` 中的接收数和部分窗口丢弃数均为 0。此时看到的 CPU 是预热开销。等 `accepted_observations` 持续增长后测聚合 CPU，下一个整分钟关闭并成功投递后才会看到 `insert_successes` 增加。[SDK 窗口统计口径](../README.md#window-and-aggregation-semantics)

SDK 记录当前进程的 hostname 和 `APP_ENV`。约 90% 的 `user_req` 观测标为 `succ`，10% 标为 `fail`。启动后最多约 120 秒写出第一个完整 UTC 分钟。验证百万 QPS 时，按进程筛选完整 UTC 分钟，将三种标签组合的 `sum(count)` 相加再除以 60。精确达到目标应有 60,000,000 条；同时核对队满丢弃、序列拒绝和批次丢弃的增量。启动预热和关停时的尾段单独核算。进程 CPU 按同一分钟的用户态加内核态 CPU 时间除以墙钟时间计算，单核满载为 100%。看板上成功和失败两条曲线之和为已入库的总 QPS。同时运行多个入口时，可按示例用不同的 `APP_ENV`，再在看板按 `env` 选择对应进程。

用本地演示账号 `admin` / `admin` 登录 Grafana，打开 **Report API** 文件夹里的 **Report API Metrics**。默认显示最近 15 分钟，每 10 秒刷新。[直达演示看板](http://localhost:3001/d/report-api)

按 `namespace` → `service_name` → `metric_name` → `env` → `host` 逐级多选。选中 `service`、`test-report-server`、`user_req` 可查看演示流量的成功、失败及各错误类型 QPS。环境或主机为空的行计入 **All**，下拉列表只显示有名称的选项。

下拉列表显示原名，分享链接里的筛选值使用 UTF-8 的十六进制编码。在看板选好条件后用 **Share** 复制链接。已有演示卷升级后，新的默认数据源名为 **ClickHouse**，列表中可能还会看到旧的 **ClickHouse Demo** 连接。

从面板菜单进入 **Edit → SQL Editor** 代码视图，修改 SQL 后点击 **Run Query**。在 **More save options** 中选择 **Save as copy**，即可将副本保存在本演示的 Grafana 卷中。[两套环境共用的看板 JSON](../grafana/dashboards/report-api.json)

## 端口与本地凭据

| 组件 | 宿主机地址 | 用途 |
| --- | --- | --- |
| http-server | `http://localhost:18180` | SDK 上报、只读 SQL 和就绪检查 |
| Grafana | `http://localhost:3001` | 仪表盘 |
| ClickHouse Native | `localhost:19100` | 本地数据库检查 |

本地演示的 http-server 使用 `reporter` / `reporter_demo`，查询时强制 `readonly=1`。Grafana 使用独立账号 `grafana_reader` / `grafana_demo`。如需启用令牌认证，启动 Compose 前设置 `HTTP_AUTH_TOKEN`，并在生成器进程中使用相同的值。

## 停止与重置

在生成器终端按 Ctrl+C。两个入口收到 SIGINT 或 SIGTERM 后停止产生观测，以 10 秒为限排空已完成的批次并输出 `final stats`。

停止并保留演示数据：

```bash
docker compose down
```

移除本演示创建的容器和命名卷（包括已有的 ClickHouse 和 Grafana 数据）：

```bash
docker compose down -v
```
