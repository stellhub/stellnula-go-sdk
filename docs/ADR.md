# ADR-0001: Stellnula Go SDK 客户端架构

状态：Accepted

日期：2026-06-15

## 1. Problem analysis

`stellnula-go-sdk` 是 `stellhub/stellnula-service` 的 Go 客户端实现，目标不是重新实现配置中心，也不是提供框架级自动装配，而是为 Go 应用、平台组件以及后续 `stellhub/stellar` 框架集成提供稳定的配置读取、同步、监听和本地兜底能力。

根据 `stellnula-service` 的设计文档，客户端必须遵守以下服务端边界：

- 配置中心数据面同时承载应用配置、公共配置、Feature Flag 和治理规则下发，客户端不应绕开配置中心自建规则通道。
- 首次交互使用 HTTP bootstrap，运行态变更使用 gRPC watch；HTTP full/delta 是 gRPC watch 的补偿路径。
- `env` 是强隔离边界，客户端必须携带自身 `env`、`region`、`zone`、`cluster`、`namespace`、`group`、`labels` 等上下文，由服务端完成作用域、灰度和继承匹配。
- 服务端 revision/checksum 是客户端判断快照一致性的事实来源，本地文件只用于启动兜底和诊断，不是配置事实来源。
- 灰度、Feature Flag 和治理规则都依赖稳定客户端上下文，Go SDK 必须稳定上报 `clientId`、`clientIp`、labels 和订阅信息。

根据 `stellnula-java-sdk` 当前实现，Go SDK 需要与 Java SDK 保持以下一致性：

- 配置模型对齐：`configId`、`configKey`、`contentType`、`value`、`version`、`revision`、`encrypted`、`deleted`、灰度匹配字段、`valueEncoding`、`deliveryMode`、`valueRef` 和作用域字段。
- 配置方式对齐：`Options` 应覆盖 endpoint、grpcEndpoint、apiToken/tokenProvider、appId、clientId、env、region、zone、cluster、namespace、group、clientIp、hostName、labels、subscriptions、snapshotDirectory、timeout/retry、watchEnabled、failFastOnBootstrap、pageSize、maxPayloadBytes、acceptLargeFileReference、OpenTelemetry 等能力。
- 本地缓存对齐：默认目录为 `${HOME}/.stellnula/${appId}/${env}/${cluster}`，metadata 文件为 `.stellnula-snapshot.json`，配置内容写入 `configs/`。
- 运行模型对齐：启动先读本地快照，再 HTTP bootstrap，同步成功后替换内存快照、落盘、上报 heartbeat，并按需启动 gRPC watch。
- 资源治理对齐：SDK 核心允许调用方传入 HTTP client、gRPC 连接选项、token provider、logger 和 OpenTelemetry provider；当资源由外部传入时，SDK 不应越权关闭外部资源。

同时，`stellhub/stellar` 后续会集成本 SDK，因此 Go SDK 需要保持框架适配性：

- 不在 SDK 内部创建 OpenTelemetry SDK、Exporter、Prometheus registry 或 OTLP pipeline。
- 不绑定 Stellar 的配置加载、生命周期或依赖注入实现，只暴露清晰的 options 与 hook。
- 默认使用 noop observability，框架集成时由 Stellar 统一传入 tracer/meter/logger provider。
- API 必须支持 `context.Context` 传播，避免 SDK 内部吞掉取消、超时和请求链路信息。

## 2. Design

### 2.1 设计决策

Go SDK 采用“核心 SDK + 可注入资源 + 本地目录快照 + HTTP/gRPC 混合传输”的结构：

```text
Application / Stellar
        |
        v
stellnula.Client
        |
        +-- Options / TokenProvider / Observability
        +-- in-memory Snapshot
        +-- local SnapshotStore
        +-- HTTP Transport
        +-- gRPC Watch Client
        +-- listener dispatcher
```

SDK 核心只提供客户端能力，不引入 Stellar 作为依赖，也不引入配置框架自动装配逻辑。Stellar 集成层负责把框架生命周期、OpenTelemetry provider、HTTP/gRPC 资源和配置属性转换为 SDK options。

### 2.2 Public API

第一阶段 public API 建议保持小而稳定：

```text
NewClient(options Options, opts ...ClientOption) (*Client, error)
(*Client).Start(ctx context.Context) error
(*Client).SyncNow(ctx context.Context) (Snapshot, error)
(*Client).FetchFull(ctx context.Context) (Snapshot, error)
(*Client).Close() error
(*Client).Snapshot() Snapshot
(*Client).AsMap() map[string]string
(*Client).GetValue(key string) (string, bool)
(*Client).GetRequiredValue(key string) (string, error)
(*Client).Listen(listener Listener) Registration
(*Client).ListenKey(key string, listener EventListener) Registration
(*Client).ListenPrefix(prefix string, listener EventListener) Registration
```

Go API 使用 `context.Context` 贯穿所有远端请求、watch、同步和关闭流程。需要返回快照的 API 返回不可变视图或深拷贝，避免业务代码直接修改 SDK 内存状态。

### 2.3 Options

Go SDK 的 `Options` 与 Java SDK 语义保持一致，命名使用 Go 风格：

```text
Endpoint
GRPCEndpoint
GRPCPlaintext (*bool, default true)
APIToken
TokenProvider
APIVersion
SDKVersion
AppID
ClientID
Env
Region
Zone
Cluster
Namespace
Group
ClientIP
HostName
Labels
Subscriptions
SnapshotDirectory
RequestTimeout
WatchTimeout
RetryDelay
ServerRefreshInterval
ServerFailureCooldown
GRPCShutdownTimeout
WatchEnabled (*bool, default true)
FailFastOnBootstrap
PageSize
MaxPayloadBytes
AcceptLargeFileReference
ServerSelector
HTTPClient
Observability
```

默认值与 Java SDK 对齐：

| 配置 | 默认值 |
| --- | --- |
| `APIVersion` | `v1` |
| `SDKVersion` | `stellnula-go-sdk/<version>` |
| `AppID` | `default-app` |
| `ClientID` | `default-client` |
| `Env` | `dev` |
| `Region` / `Zone` / `Cluster` / `Namespace` / `Group` | `default` |
| `GRPCPlaintext` | `true` |
| `RequestTimeout` | `10s` |
| `WatchTimeout` | `30s` |
| `RetryDelay` | `3s` |
| `ServerRefreshInterval` | `1m` |
| `ServerFailureCooldown` | `30s` |
| `GRPCShutdownTimeout` | `3s` |
| `WatchEnabled` | `true` |
| `FailFastOnBootstrap` | `false` |
| `PageSize` | `500` |
| `MaxPayloadBytes` | `0`，表示不限制 |
| `AcceptLargeFileReference` | `false` |
| `SnapshotDirectory` | `${HOME}/.stellnula/${appId}/${env}/${cluster}` |

`GRPCPlaintext` 和 `WatchEnabled` 使用 `*bool` 表达，这样框架配置绑定可以区分“未设置，使用默认值 true”和“显式设置 false”。调用方可以使用 `stellnula.Bool(false)` 或 functional option 设置这类默认开启的布尔项。

### 2.4 Snapshot and local cache

内存快照使用 revision、checksum 和 entries 表达当前配置视图。对外读取以 `configKey -> value` 为主，内部增量合并以 `configId` 为主，避免同名文件或 key 冲突导致错误覆盖。

本地快照目录必须与 Java SDK 保持一致：

```text
${snapshotDirectory}/
├── .stellnula-snapshot.json
└── configs/
    ├── server.port
    └── application/
        └── dev.yaml
```

落盘规则：

- `.stellnula-snapshot.json` 保存 schemaVersion、savedAt、revision、checksum 和每个配置项的 metadata。
- `configs/` 保存每个配置项的真实内容。
- 文件路径优先来自 `configKey`，但必须清理控制字符、Windows 非法字符、绝对路径、盘符路径、`.` 和 `..`。
- 当 `configKey` 为空、不安全或路径冲突时，回退到 `configs/by-id/<base64url(configId)>`。
- 写文件使用 temp file + rename；支持原子 rename 的文件系统优先使用原子替换。
- 读取 metadata 或内容失败、checksum 不匹配时，把损坏文件改名为 `*.corrupt` 并回退远端同步。
- 兼容读取旧版 `config-snapshot.json`，下一次保存迁移为目录快照。

为避免 Feature Flag 或多 namespace/group 文件冲突，后续如果服务端在单个客户端连接中支持多 namespace/group 订阅，metadata 中必须保留 namespace/group/scope，文件路径也可以扩展为 `configs/<namespace>/<group>/<configKey>`。第一阶段为保持 Java SDK 一致，默认仍使用当前目录布局。

### 2.5 Transport

传输层分为 HTTP 和 gRPC：

- HTTP bootstrap：`POST /api/v1/client/bootstrap`，携带当前 revision、客户端上下文、订阅、协议版本、压缩能力、分页参数和大文件引用开关。
- HTTP full：`GET /api/v1/client/configs/full`。
- HTTP delta：`GET /api/v1/client/configs/delta`。
- HTTP content：按需读取 `deliveryMode=REFERENCE` 的大文件内容。
- HTTP heartbeat：`POST /api/v1/client/heartbeat`。
- gRPC watch：`Watch(currentRevision, checksum, timeout)`。
- gRPC full/delta：作为 watch 同协议补偿路径。
- gRPC report state：上报本地 revision、checksum、localFileLoaded 和 host 信息。

首次启动只依赖 HTTP endpoint。bootstrap 返回 gRPC 节点后，SDK 默认使用 Weighted Rendezvous Hash 选择节点，hash key 为：

```text
appId:clientId:env:namespace
```

当 gRPC 节点失败时，SDK 将该节点隔离 `ServerFailureCooldown`，从健康候选集中重新选择；watch 失败后优先尝试 delta 补偿，checksum 不一致、`CLIENT_TOO_OLD` 或服务端要求 full sync 时执行全量同步。

### 2.6 Observability

SDK 不创建 OpenTelemetry SDK，也不负责 exporter。Go SDK 应定义轻量 `Observability` 配置，允许外部传入：

```text
TracerProvider
MeterProvider
LoggerProvider 或结构化 Logger
```

默认值为 noop。Stellar 集成时由框架把统一 provider 传入 SDK，使 Stellnula 指标、HTTP/gRPC client trace、日志与框架内其他组件共享同一套 OpenTelemetry pipeline。SDK 可以基于外部 `MeterProvider` 创建自身指标，也可以基于外部 `TracerProvider` 包装 HTTP 数据面请求；但 SDK 不创建 exporter 或 OpenTelemetry SDK 实例。

指标命名与 Java SDK 保持一致：

| 指标 | 类型 |
| --- | --- |
| `stellnula.client.operations` | Counter |
| `stellnula.client.operation.duration` | Histogram |
| `stellnula.client.errors` | Counter |
| `stellnula.client.config.changes` | Counter |
| `stellnula.client.snapshot.operations` | Counter |
| `stellnula.client.snapshot.operation.duration` | Histogram |
| `stellnula.client.listener.notifications` | Counter |
| `stellnula.client.revision` | Gauge |
| `stellnula.client.config.entries` | Gauge |

基础属性应优先使用外部 OTel resource，再补充 SDK options：`service.name`、`service.namespace`、`service.version`、`service.instance.id`、`deployment.environment.name`、`k8s.cluster.name`、`cloud.region`、`cloud.availability_zone`、`host.name`、`stellnula.config.namespace`、`stellnula.config.group`。

### 2.7 Framework integration

为方便 Stellar 集成，SDK 需要保留以下扩展点：

- `WithHTTPClient(*http.Client)`：复用框架统一 HTTP client。
- `WithGRPCDialOptions(...grpc.DialOption)` 或等价 hook：复用框架 gRPC client 观测、TLS、负载均衡和 keepalive 设置。
- `WithObservability(Observability)`：接收 Stellar 统一 OTel provider。
- `WithTokenProvider(TokenProvider)`：支持框架统一鉴权和 token 刷新。
- `WithLogger(Logger)`：接入框架日志。
- `WithSnapshotStore(SnapshotStore)`：允许测试或特殊运行环境替换本地存储。

SDK 自身不读取 Stellar 配置文件，不注册 Stellar 组件，不启动框架生命周期；Stellar adapter 只依赖 SDK public API。

## 3. Implementation

### 3.1 推荐包结构

```text
.
├── api.go
├── docs/
│   └── ADR.md
├── internal/
│   └── core/
│       ├── client.go
│       ├── options.go
│       ├── snapshot.go
│       ├── listener.go
│       ├── errors.go
│       ├── retry.go
│       ├── selector.go
│       ├── store.go
│       ├── telemetry.go
│       ├── transport_http.go
│       └── watch.go
└── proto/                 # 后续引入真实 gRPC 生成代码时再新增
```

保持包边界清晰：根包只作为 public API facade，真实实现先收敛在 `internal/core`，避免外部调用方依赖实现细节。后续当 gRPC proto、管理面 API 或多传输实现继续扩展时，再从 `internal/core` 中拆出更细的 `internal/transport`、`internal/store`、`internal/telemetry` 包。

### 3.2 落地顺序

1. 补齐 `Options`、默认值、校验和 functional options。
2. 补齐 `ConfigEntry`、`Snapshot`、checksum、`AsMap`、`GetValue` 和按 `configId` 合并能力。
3. 实现目录快照 store，并覆盖路径清洗、原子写、坏文件隔离、legacy 读取迁移测试。
4. 实现 HTTP bootstrap/full/delta/content/heartbeat。
5. 实现 Weighted Rendezvous Hash selector 和失败节点冷却。
6. 引入 gRPC proto 生成与 watch/full/delta/report state。
7. 实现 `Client.Start`、`SyncNow`、watch loop、delta/full 补偿和 listener。
8. 接入 OpenTelemetry noop 默认与外部 provider 注入。
9. 增加本地 `localhost:8060` integration-style 测试，服务不可用时跳过，服务可用时打印或校验返回快照。
10. 更新 README，明确 SDK 核心不依赖 Stellar，Stellar 通过 adapter 注入资源。

### 3.3 测试要求

必须覆盖：

- options 默认值与必填校验。
- HTTP 请求上下文、header、分页、gzip/base64 解码和错误响应。
- gRPC watch 的 `CHANGED`、`NO_CHANGE`、`CLIENT_TOO_OLD`、retry/backoff 和 full sync fallback。
- snapshot checksum、增量 apply、delete、gray changed。
- 本地目录快照读写、legacy 迁移、路径逃逸防护、`.corrupt` 隔离。
- listener 过滤、异常隔离和关闭。
- OTel 指标在 noop 与外部 provider 下均不阻塞业务流程。

### 3.4 兼容性约束

- public API 进入第一个 tag 后不得随意重命名；新增能力优先通过 option 或新方法扩展。
- `snapshotDirectory` 是主配置方式；如为了兼容早期 Go SDK 暴露 `SnapshotFile`，也必须映射为目录语义。
- 本地快照 schemaVersion 变更必须支持向后读取。
- SDK 不能把本地快照当作最终事实；远端同步成功后以服务端 revision/checksum 覆盖本地状态。
- SDK 不能在核心包里引入 Stellar 依赖，避免形成反向依赖。

## 4. Complete code

本文档是 Go SDK 后续编码的架构决策，不直接包含业务实现代码。后续提交代码时必须满足：

- 提供完整可运行的 Go 代码，不提交伪代码。
- 所有新增 Go 文件通过 `gofmt`。
- 所有远端请求方法接收并传递 `context.Context`。
- 只在必要位置抽象接口，避免为了测试或未来扩展过度接口化。
- 与 Java SDK 保持协议、配置项、本地快照和观测指标语义一致。
- 与 Stellar 的集成通过外部注入完成，OpenTelemetry provider 由 Stellar 或应用传入。
