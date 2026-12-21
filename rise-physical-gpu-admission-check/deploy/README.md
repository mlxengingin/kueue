# RISE 物理空闲 GPU Kueue AdmissionCheck 控制器

香港集群同时存在 K8s 训练任务和线下 Docker / 非 K8s 进程共用 H800。Kueue 的 ClusterQueue 配额固定为 32 卡，只统计 K8s 自己的 Workload，看不到线下进程占用的显存，因此会把任务放行到已被占满的节点上导致 CUDA OOM。

本控制器实现一个 Kueue `AdmissionCheck`（`rise-physical-gpu-check`）：Workload 在 Kueue 预留配额（`QuotaReserved=True`）之后、真正准入之前，先查询 Prometheus 中 `DCGM_FI_DEV_FB_USED`，只有存在物理空闲卡足够的节点时才把检查置为 `Ready`，否则保持 `Pending` 继续在 Kueue 中按优先级排队。

代码位于 `rise-physical-gpu-admission-check/`，是独立 Go module，不依赖 Kueue 源码树（只用 `k8s.io/client-go` dynamic client 访问 `kueue.x-k8s.io/v1beta2`），便于后续 rebase 官方 main。

## 香港集群现状（只读确认）

- Kueue `v0.21.0`，API 只提供 `kueue.x-k8s.io/v1beta2`（`kubectl get --raw /apis/kueue.x-k8s.io`）。
- `ClusterQueue/rise-training` 为 `v1beta2`，当前没有配置 admission check；v1beta2 使用 `spec.admissionChecksStrategy.admissionChecks`，旧的 `spec.admissionChecks` 字段已不存在。
- Workload 为 `kueue.x-k8s.io/v1beta2`；`status.admissionChecks[]` 字段：`name`、`state`（Pending/Ready/Retry/Rejected）、`message`、`lastTransitionTime`、`podSetUpdates[]`（`name`、`nodeSelector`、`labels`、`annotations`、`tolerations`）。
- `podSetUpdates` 只能新增键：修改 PodSet 模板里已存在的键会导致准入失败。因此用户已指定 `gpu-node` 时控制器不再注入。
- GPU 节点 `kb3-a2-nv-dgx36` ~ `kb3-a2-nv-dgx39` 带标签 `gpu-node=<节点名>`、`gpu=h800`；DCGM 指标带 `node=<节点名>` 标签。
- `WorkloadPriorityClass`：P0=5000、P1=4000、P2=3000、P3=2000、P4=1000、P5=100，写入 Workload `spec.priority`。

## 工作逻辑

1. 每 10 秒轮询一次：列出 Workload、Pod、Node，并查询 Prometheus。
2. 只处理 `status.admissionChecks` 中包含 `rise-physical-gpu-check`、状态为 `Pending`、`QuotaReserved=True`、未 Admitted、未 Finished、`spec.active=true` 的 Workload。
3. 同一轮内按 `spec.priority` 从高到低、同优先级按创建时间从早到晚依次评估；放行一个 Workload 后立即在内存中预留对应节点的卡，避免同一轮里低优先级或后到的任务抢走同一台机器。
4. 物理空闲卡：某张卡 `DCGM_FI_DEV_FB_USED < 1 MiB`（`--free-fb-mib`）视为空闲；样本超过 `--metric-max-age`（默认 5 分钟）视为过期并忽略。
5. 防并发超卖的预留：
   - 已调度但尚未 Running 的 GPU Pod，以及进入 Running 不足 `--reservation-grace`（默认 10 分钟）的 GPU Pod，按申请卡数从所在节点扣减；
   - 已被本检查置为 `Ready` 但其 Pod 尚未全部调度的 Workload，按其 `podSetUpdates` 绑定的节点（或用户指定的 `gpu-node`）扣减；无法确定节点时，从每个候选节点都扣减（保守）。
6. 候选节点需 Ready、未 cordon、节点的 NoSchedule/NoExecute 污点均被 Pod 的 tolerations 容忍，并满足 PodSet 的 `nodeSelector` 与 required nodeAffinity（例如 `gpu In [h800]`）。
7. 判定：
   - GPU 申请为 0：直接 `Ready`。
   - 单节点 PodSet（`count == 1`）：选择有效空闲卡 `>= 每 Pod GPU 数` 的节点，优先整机空闲（物理空闲卡数 == 总卡数且无预留）的节点；置 `Ready`，并在 `podSetUpdates` 注入 `nodeSelector: {gpu-node: <节点>}`，保证调度到该节点。
   - 多节点 PodSet（`count > 1`）：至少有 `count` 台节点各自满足条件才 `Ready`，不注入节点。
   - 不满足：保持 `Pending`，写入例如
     `等待物理空闲 GPU：需 1×8 卡，当前各节点物理空闲 kb3-a2-nv-dgx36=0, kb3-a2-nv-dgx37=0, kb3-a2-nv-dgx38=0, kb3-a2-nv-dgx39=0`。
   - Prometheus 查询失败或没有返回任何 GPU 指标：fail-closed，GPU 任务保持 `Pending` 并写明原因。
8. 状态通过 JSON Patch 更新 `workloads/status` 中对应的 admission check 条目（带 `name` test 前置条件），状态不变时只更新 message，不刷新 `lastTransitionTime`。

## 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--check-name` | `rise-physical-gpu-check` | 处理的 AdmissionCheck 名称 |
| `--namespace` | 空（全部） | 只处理该命名空间的 Workload，部署清单中设为 `rise-training` |
| `--prometheus-url` | `http://rancher-monitoring-prometheus.cattle-monitoring-system.svc.cluster.local:9090` | Prometheus 地址 |
| `--prometheus-query` | `DCGM_FI_DEV_FB_USED` | 每卡显存占用（MiB）查询 |
| `--free-fb-mib` | `1.0` | 低于该值视为物理空闲 |
| `--interval` | `10s` | 轮询周期 |
| `--node-label-key` | `gpu-node` | 注入的节点标签键 |
| `--reservation-grace` | `10m` | 刚启动的 GPU Pod 视为尚未体现在 Prometheus 的时长 |
| `--metric-max-age` | `5m` | 指标过期时间 |
| `--cluster-queues` | 空（全部） | 只处理指定 ClusterQueue |
| `--listen` | `:8080` | `/healthz`、`/readyz` |

## 构建

```bash
cd rise-physical-gpu-admission-check
go test -v ./...
mkdir -p /tmp/kueue-gpu-admission-check
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /tmp/kueue-gpu-admission-check/kueue-gpu-admission-check .

# 不用 Docker，用 crane 组装 scratch 镜像并推送
cd /tmp/kueue-gpu-admission-check
tar --format=ustar -cf layer.tar kueue-gpu-admission-check
crane append -f layer.tar -t tcr-main-hongkong.tencentcloudcr.com/rise-training/kueue-gpu-admission-check:v0.1.0
crane mutate tcr-main-hongkong.tencentcloudcr.com/rise-training/kueue-gpu-admission-check:v0.1.0 \
  --entrypoint /kueue-gpu-admission-check \
  -t tcr-main-hongkong.tencentcloudcr.com/rise-training/kueue-gpu-admission-check:v0.1.0
```

## 一键安装（集群管理员）

```bash
cd rise-physical-gpu-admission-check/deploy
KUBECONFIG=/path/to/admin.kubeconfig ./install.sh
```

等价的手动步骤：

```bash
# 0. 若 kueue-system 没有 tcr-registry，则从 rise-training 复制（见 01-controller.yaml 顶部注释）
kubectl apply -f workload-priority-classes.yaml
kubectl apply -f 01-controller.yaml
kubectl apply -f 02-admissioncheck.yaml
kubectl -n kueue-system rollout status deploy/kueue-gpu-admission-check
# 最后再挂到 ClusterQueue，避免检查无人处理导致任务一直 Pending
kubectl patch clusterqueue rise-training --type=merge --patch-file 03-clusterqueue-attach-patch.yaml
```

## 验证

```bash
kubectl -n kueue-system logs deploy/kueue-gpu-admission-check -f
kubectl get workloads -n rise-training -o custom-columns='NAME:.metadata.name,PRIO:.spec.priority,CHECKS:.status.admissionChecks[*].state,MSG:.status.admissionChecks[*].message'
kubectl get admissioncheck rise-physical-gpu-check -o yaml
```

KueueViz 的 Workload 详情中可以看到 `admissionChecks` 的状态和 message，排队原因即上面的“等待物理空闲 GPU …”。

## 回滚

```bash
cd rise-physical-gpu-admission-check/deploy
KUBECONFIG=/path/to/admin.kubeconfig ./rollback.sh                          # 只从 ClusterQueue 摘除检查
KUBECONFIG=/path/to/admin.kubeconfig ./rollback.sh --delete-controller       # 同时删除控制器和 AdmissionCheck
```

等价命令：

```bash
kubectl patch clusterqueue rise-training --type=merge -p '{"spec":{"admissionChecksStrategy":null}}'
```

## 已知边界

- 控制器只决定“是否放行”和“落到哪台节点”，不会抢占或驱逐已运行的任务。
- 线下进程可能在任务放行之后、训练进程分配显存之前抢占同一节点；控制器用预留窗口缩小但不能完全消除这一竞态。
- 已被本检查置为 `Ready` 的 Workload 之后即使物理卡被抢占，也不会被控制器改回 `Pending`。
- 当前没有在真实集群上部署验证（部署需要集群管理员权限），仅通过单元测试和清单 dry-run 校验。

## v0.1.1 变更

- 控制器在启动和每轮轮询开始时，把 AdmissionCheck rise-physical-gpu-check 的 status.conditions 中 Active 置为 True（reason: Active，observedGeneration 等于 metadata.generation）。Prometheus 瞬时失败不会改变该状态，避免 ClusterQueue 因 AdmissionCheckInactive 而无法准入。
- ClusterRole kueue-gpu-admission-check 增加 admissionchecks/status 的 get/patch/update。
- 控制器固定调度到 kb3-a2-nv-dgx36：v0.1.0 被调度到 kb3-a2-nv-dgx38 后，每轮查询 Prometheus 都超时（含向 10.96.0.10:53 的 DNS 解析超时）；同一时间 kueue-system 中位于 dgx36 的 kueue-kueueviz-gateway 以及 rise-training 中位于 dgx36 的 redis 都能正常查询 Prometheus，因此不是 kueue-system 命名空间级别的网络隔离，不迁移命名空间。
- 每轮 Prometheus 查询成功时输出各节点物理空闲卡数（free/total）。
