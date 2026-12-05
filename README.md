# MaaS GPU & Heterogeneous Device Stack Manager (`maas-controller` / `maas-manager` / `maas-agent`)

用于跨集群管理 Kubernetes 异构算力硬件栈自动安装（支持 `x86-nvidia`、`arm-ascend`、`arm-iluvatar`、`c86-hygon`、`c86-kunlunxin`、`c86-iluvatar`、`c86-metax`）以及 NVIDIA GPU 节点从 **GPU 直通模式**（`nvidia-device-plugin-daemonset`）安全切换到 **Volcano vGPU 模式**（`volcano-device-plugin`）的 Go 组件集。

> 📐 **架构设计方案**：完整的声明式 Device Plugin 安装/卸载/升级/模式切换架构设计及 SVG 架构图与流程图，请参见 [异构算力 Device Plugin 声明式调和与模式切换架构设计方案](docs/architecture/device-plugin-reconciliation-architecture.md)。

## 架构概览

- **`maas-controller`**（管理集群）：管理算力集群注册表、接收切换/升级请求并下发给目标集群的 `maas-manager`，接收异步回调并聚合节点与集群状态。
- **`maas-agent`**（算力集群各节点 DaemonSet）：只读采集宿主机 CPU 架构（区分 `x86` / `arm` / 海光 `c86`）与 PCIe 加速卡信息（支持 PCI Class 过滤防误判网卡/北桥），定期上报至 `maas-manager`。
- **`maas-manager`**（GPU 算力集群）：
  - **多架构设备栈自动调和与 `DeviceStackState` CRD**：自动维护 `maas-system/maas-device-stack-config` ConfigMap（内置 7 套默认硬件 Profile 映射表并支持 Informer 热加载），收到 `maas-agent` 上报后自动为节点打标（`maas.sangfor.com/arch`、`maas.sangfor.com/profile-*`）、幂等安装/更新对应厂商组件 DaemonSet，并将节点硬件与组件状态写入 `maas.sangfor.com/v1alpha1` `DeviceStackState`（简称 `dss`）CRD；
  - **初始化自动安装默认直通 Device Plugin**：首次部署到全新 K8s 集群时，自动安装 `nvidia-device-plugin-daemonset`（带最小权限 `ServiceAccount`、`FAIL_ON_INIT_ERROR=false` 兼容 CPU 节点，且出厂内置 `maas.sangfor.com/gpu-mode NotIn [switching, vgpu]` 亲和性排除）；若集群已存在同名插件、检测到外部 GPU Operator 插件或已为纯 vGPU 集群，则自动跳过/保留原配置绝不覆写，且不与 `delete-daemonset` 冲突；状态异步上报至 `maas-controller`（可通过 `--install-default-passthrough-plugin`、`--passthrough-image`、`--passthrough-runtime-class`、`--passthrough-node-selector` 定制）；
  - 接收切换配置后入队到 `client-go` 限速工作队列（`workqueue`），执行幂等调和：
  1. 检测目标节点是否为 NVIDIA GPU 节点（非 NVIDIA 立即终止，返回 `NonNvidiaGPU`）；
  2. 检测目标节点 GPU 是否被非终态业务 Pod 占用（被占用立即终止，返回 `GPUInUse` 及占用 Pod 列表）；
  3. 临时 Cordon 节点并标记 `maas.sangfor.com/gpu-mode=switching`；
  4. 按策略卸载原 `nvidia-device-plugin-daemonset`（默认 `node-scoped` 节点级 `nodeAffinity` 排除，可选 `delete-daemonset` 直接删除），并等待目标节点旧插件 Pod 退出；
  5. 安装/调和 `volcano-vgpu-device-plugin` 全套资源（ConfigMaps、RBAC、DaemonSet），合并更新 `volcano-vgpu-node-config`，将节点打标为 `maas.sangfor.com/gpu-mode=vgpu`；
  6. 验证目标节点 `volcano-device-plugin` Pod Ready 且 Node 上报 `volcano.sh/vgpu-number > 0` 后，自动解除临时 Cordon 并回调上报 `Succeeded`。
- **零中断插件自动升级（vLLM 等推理服务不中断）**：
  - `maas-manager` 内置基于 `client-go` `SharedInformerFactory` 的插件升级控制器：当仅升级 `maas-controller` / `maas-manager`（变更 `--volcano-image` 或内置配置），或通过控制面下发新版本时，自动检测集群中已存在的 `volcano-device-plugin` 并执行零中断升级（纯直通集群保持 `NotInstalled`，绝不误装）；
  - `postStart` 使用同文件系统临时拷贝 + 原子 `mv -f` 替换 `/usr/local/vgpu/*`（避免原地 `cp -f` 截断覆写导致运行中 vLLM `SIGBUS`）；
  - 支持 `rolling`（默认，`RollingUpdate` + `maxUnavailable=1` 逐节点平滑滚更，不触碰运行中业务 Pod）与 `on-delete-idle`（`OnDelete` 模式，优先升级空闲节点，繁忙 vLLM 节点延迟至业务结束后自动升级）。

## 可插拔模块化架构（接入现有框架指南）

除独立运行外，本项目已将控制面、算力面与节点采集能力全部抽象为**零 ORM/Web 框架强依赖**的可插拔 Go SDK（`pkg/deviceplugin/...`），原生适配**“管理集群 `controller` 写 PG，算力集群 `manager` 跨集群周期拉取 PG 配置、本地生效并上报观测态”**的框架通信机制：

| 模块包 | 适用组件 | 核心端口接口（Ports） | 说明 |
|---|---|---|---|
| `pkg/deviceplugin/controller` | 管理集群 `maas-controller` | `DesiredStateStore` / `ObservedStateStore` / 可选 `PushNotifier` | 统一校验并写入 `ClusterDesiredState`（直通引导、异构设备栈 Profile、插件升级、节点 vGPU 切换），查询与防乱序记录观测态 |
| `pkg/deviceplugin/manager` | 算力集群 `maas-manager` | `DesiredStateSource` / `ObservedStateSink` / `PluginStatusSink` / `StateHydrator` / `Plugin` / `ComponentInstaller` / `ModeSwitchDriver` | 统一管理 4 个内置子特性 + 自定义 `Plugin` 注册表 + 可插拔 `ModeSwitchDriver`（内置 NVIDIA 直通→Volcano vGPU，可一键扩展昇腾 NPU→vNPU、海光 vDCU 等切换，复用全套 Cordon/占用检测/回滚/TaskID 去重与 `DeviceStack` 模式协同） |
| `pkg/deviceplugin/agent` | 算力节点 `maas-agent` | `HardwareCollector` / `DeviceProbe` / 可选 `HardwareReportSink` | 支持按需 `Collect(ctx)`、注册自定义 `ExtraProbes` 扩展新芯片探测/型号富化，或独立周期上报 |
| `pkg/deviceplugin/state` | 公共领域守卫 | `ShouldAcceptSwitchStatus` / `ShouldAcceptBootstrapStatus` / `ShouldAcceptUpgradeStatus` | 供内存/PG/宿主自定义 DAO 复用的防乱序与防状态回退纯函数 |
| `pkg/deviceplugin/adapter/docstore` | 极简文档型 PG 适配器 | 仅需宿主实现 4 个 JSONB 读写方法（`DocumentBackend`） | 适合宿主已有通用 `(cluster_id, module, payload_json)` PG 表的极简接入，新增自定义插件零改表 |
| `pkg/deviceplugin/adapter/sqlstore` | 结构化 PG 参考适配器 | 纯标准库 `database/sql`（无第三方驱动绑定） | 配套参考建表 DDL 见 [`deploy/sql/device_plugin_schema.sql`](deploy/sql/device_plugin_schema.sql) |
| `pkg/deviceplugin/adapter/memstore` | 内存参考适配器 | 同时实现 Controller 与 Manager 两端端口 | 用于单测、Pull-Sync 端到端集成测试与本地开发 |
| `pkg/deviceplugin/adapter/httpbridge` | HTTP 桥接适配器 | `ControllerHandler` / `ManagerHandler` / `HTTPPullClient` / `AgentHTTPSink` | 支持将路由直接挂载到宿主 `http.ServeMux`，并兼容旧 HTTP Push/Callback 及 HTTPS Pull 模式 |

### 宿主框架快速嵌入示例

```go
// 1. 宿主 maas-controller（将期望态写入 PG，读取观测态）
dpCtrl, _ := dpcontroller.NewModule(dpcontroller.Options{
    DesiredStore:  hostPGStore, // 或使用 sqlstore.New(db)
    ObservedStore: hostPGStore,
})
_, _ = dpCtrl.SubmitNodeGPUModeSwitch(ctx, clusterID, req)

// 2. 宿主 maas-manager（跨集群周期拉取 PG 配置并上报状态，可按需开启子特性）
dpMgr, _ := dpmanager.NewModule(dpmanager.Options{
    ClusterID:     clusterID,
    KubeClient:    hostKubeClient,
    DynamicClient: hostDynamicClient, // 可选；nil 时自动降级为仅上报 PG，不写 CRD
    DesiredSource: hostPGPullAdapter,
    ObservedSink:  hostPGReportAdapter,
    SyncInterval:  10 * time.Second,
    Features:      dpmanager.AllFeatures(),
})
go dpMgr.Start(ctx)
// 宿主现有 agent 通道收到节点硬件信息后进程内直接注入：
_ = dpMgr.IngestHardwareReport(ctx, hwReport)

// 3. 宿主 maas-agent（按需采集宿主机架构与加速卡信息）
dpAgent, _ := dpagent.NewModule(dpagent.Options{ClusterID: clusterID, NodeName: nodeName})
hwReport, _ := dpAgent.Collect(ctx)
```

## 快速运行与验证

```bash
make test-race
make cover
make vet
make build
```

## 示例 API 调用

```bash
# 1. 在管理集群 maas-controller 注册算力集群
curl -X POST http://localhost:8080/api/v1/clusters \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"clusterId":"gpu-cluster-1","managerUrl":"http://<manager-addr>:8081","authToken":"<token>"}'

# 2. 下发节点切换至 vGPU 模式
curl -X POST http://localhost:8080/api/v1/clusters/gpu-cluster-1/nodes/gpu-node-1/gpu-mode \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"targetMode":"vgpu","uninstallStrategy":"node-scoped","vgpuConfig":{"deviceSplitCount":10,"deviceMemoryScaling":1.0}}'

# 3. 查询集群默认直通插件初始化状态
curl -H "Authorization: Bearer <token>" \
  http://localhost:8080/api/v1/clusters/gpu-cluster-1/passthrough-plugin

# 4. 查询切换状态
curl -H "Authorization: Bearer <token>" \
  http://localhost:8080/api/v1/clusters/gpu-cluster-1/nodes/gpu-node-1/gpu-mode
```
