# MaaS GPU Mode Switcher (`maas-controller` & `maas-manager`)

用于跨集群管理 Kubernetes GPU 节点从 **GPU 直通模式**（`nvidia-device-plugin-daemonset`）安全切换到 **Volcano vGPU 模式**（`volcano-device-plugin`）的两个 Go 组件。

## 架构概览

- **`maas-controller`**（管理集群）：管理算力集群注册表、接收切换请求并下发给目标集群的 `maas-manager`，接收异步回调并聚合节点切换状态。
- **`maas-manager`**（GPU 算力集群）：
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
