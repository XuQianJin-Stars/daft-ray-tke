# DAG智能调参功能文档

## 概述

基于算子框架压测数据（`OperatorVersionBaselineEntity`），智能推荐Ray `map_batches` 参数配置（`concurrency`、`num_cpus`/`num_gpus`），使整体管线达到最大QPS。

## API接口

```
POST /operators/dag/recommend
```

### 请求参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| dag | OperatorDagNodeRequest[] | 是 | - | 算子DAG定义 |
| availableGpuCardsByType | Map<String, Integer> | DAG含GPU算子时必填 | - | 按GPU卡型指定可用卡数，如 {"H20": 8, "A100": 4}。DAG中包含GPU算子时必填，且必须包含DAG中所有GPU算子对应卡型的可用卡数。卡型名称大小写不敏感（如 "h20" 和 "H20" 等效） |
| availableCpuCores | Integer | DAG含CPU算子时必填 | - | 可用CPU总核数。DAG中包含CPU算子时必填 |
| availableMemoryMb | Double | 否 | 自动推算 | 内存总量（MB），即分配机器用的物理内存总量（包含系统开销）。如不传，系统根据 availableCpuCores × memoryPerCore × 1024 推算。无论手动传入还是自动推算，系统都会自动乘以 memoryUsageRatio 得到实际可用内存（扣除系统/Ray开销后的上限），用户无需自行扣除 |
| memoryPerCore | Double | 否 | 4 | 每核内存（GB），必须为正数（支持小数，如2.5表示每核2.5GB）。不传时默认4（8核=32GB）。单独传入表示用户偏好该配比，与 cpuCoresPerNode 同时传入时视为已有集群（系统基于该规格给出方案，不自动更换机型） |
| memoryUsageRatio | Double | 否 | 0.8 | 内存使用比例（总内存×此值=可用内存上限，预留20%给系统/Ray开销）。系统自动将 availableMemoryMb（无论手动传入还是推算）乘以此值，得到实际可用于算子的内存上限 |
| gpuPackingThreshold | Double | 否 | 0.6 | GPU装箱阈值（0~1.0，如0.6表示60%）。当算子GPU利用率≤此阈值时，允许多个算子共享同一张卡（例如两个利用率55%的算子可以装到同一张卡上，各占numGpus=0.5）；当利用率超过此阈值时，强制独占整张卡（numGpus=1.0） |
| cpuCoresPerNode | Integer | 否 | 8 | CPU节点核数。不传时默认8核。单独传入表示用户偏好该核数，与 memoryPerCore 同时传入时视为已有集群（系统方案基于该规格不变）。内存根据memoryPerCore自动计算。注：GPU资源不需要此参数，显存规格由卡型决定，直接返回卡数 |

> **内存参数说明**：用户只需关注两个参数——`availableMemoryMb`（可选，总物理内存）和 `memoryUsageRatio`（可选，默认0.8）。系统会自动将 `availableMemoryMb × memoryUsageRatio` 作为实际可用于算子的内存上限（扣除系统/Ray开销）。例如总内存 40GB、比例 0.8，则实际可用 32GB。用户无需手动计算，只需传入总物理内存和比例即可。

#### OperatorDagNodeRequest

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| id | String | 是 | - | DAG拓扑节点标识，由调用方自定义（如 "download"、"analyze"），仅在本次请求内使用，与系统中的算子实体ID无关 |
| pipPackageName | String | 是 | - | pip包名称 |
| pipPackageVersion | String | 是 | - | pip包版本 |
| operatorName | String | 是 | - | 算子名称（区分大小写，必须与注册时完全一致） |
| operatorVersion | String | 是 | - | 算子版本号 |
| gpuType | String | 否 | CPU | GPU卡型，用于筛选基线数据。传具体卡型（如 "A100"、"H20"）表示GPU算子，传 "CPU" 表示CPU算子。不传时默认为 "CPU"。卡型名称大小写不敏感（如 "h20" 和 "H20" 等效）。同一个DAG中不同节点可以指定不同的卡型（即异构混合，如节点A用H20、节点B用A100、节点C用CPU） |
| dataSpec | String | 否 | 不过滤 | 数据规格，用于筛选基线数据（大小写不敏感）。不传时不做 dataSpec 过滤，取资源效率最高（costPerQps最低）的基线记录 |
| dependsOn | String[] | 否 | [] | 依赖的上游节点标识列表（引用本次请求中其他节点的 id 字段，用于描述DAG拓扑关系） |

> **`dataSpec` 空字符串说明**：传入空字符串 `""` 等同于不传（不做 dataSpec 过滤，取资源效率最高（costPerQps最低）的基线记录）。

## 响应字段说明

### 节点级别字段

| 字段 | 类型 | 说明 |
|------|------|------|
| nodeId | String | 节点标识（对应请求中的 id 字段） |
| pipPackageName | String | pip包名称 |
| pipPackageVersion | String | pip包版本 |
| operatorName | String | 算子名称 |
| operatorVersion | String | 算子版本号 |
| gpuType | String | 设备类型（如A100/H20为GPU算子，CPU为CPU算子） |
| dataSpec | String | 数据规格 |
| rayConfig | Object | Ray配置参数，直接映射到 `map_batches` |
| baseline | Object | 基线数据（压测原始指标），用于参考和调试。CPU算子的GPU相关字段（`gpuAvgUsage`、`peakGramMb`）为0；GPU算子的CPU相关字段（`cpuAvgUsage`）通常为0 |
| estimatedQps | Double | 预估QPS（考虑并发后的整体吞吐量） |
| remarks | String | 备注说明（含装箱约束说明） |

> **`gpuType` 字段说明**：
> - 当 `gpuType` 为 "CPU" 时，表示这是一个CPU算子
> - 当 `gpuType` 为具体卡型（如 "A100"、"H20"）时，表示这是一个GPU算子

### 汇总级别字段

| 字段 | 类型 | 说明 |
|------|------|------|
| recommendedGpuCardsByType | Map<String, Double> | 按GPU卡型分组的推荐卡数，如 {"H20": 6.0, "A100": 4.0}。仅当DAG包含GPU算子时有值。key统一为大写（与请求参数中大小写不敏感的输入不同）。注意：value类型为Double（与请求参数`availableGpuCardsByType`的Integer类型不同，因为推荐卡数可能包含小数） |
| recommendedCpuCores | Double | 推荐使用的CPU核数（指定资源上限时不会超过availableCpuCores） |
| recommendedMemoryMb | Double | 推荐使用的CPU侧内存量（MB，仅统计CPU算子，GPU算子的显存由numGpus约束） |
| bottleneckOperatorId | String | 瓶颈算子标识（baselineQps最低的算子，即单worker吞吐量最低、需要最多并发度来补齐的算子）。当多个算子的baselineQps相同时，按nodeId字典序取第一个。注意：由于round取整，`estimatedPipelineQps`（= min(各节点estimatedQps)）对应的节点不一定是`bottleneckOperatorId`指向的节点 |
| estimatedPipelineQps | Double | 管线整体预估QPS（= min(各节点estimatedQps)，木桶效应） |
| resourceFormula | String | 资源公式（展示各算子的真实并发度和节点类型，如 `[download×160(CPU) + analyze×4000(H20)]`） |
| recommendedCpuNodes | Integer | 建议的CPU节点数量。计算方式：`max(⌈推荐CPU核数/单台核数⌉, ⌈推荐内存/单台可用内存⌉)`，其中单台可用内存 = `cpuNodeSpec.memoryGb × memoryUsageRatio`。纯GPU DAG（无CPU算子）时为null |
| cpuNodeSpec | Object | 使用的CPU节点规格。`cores`来自请求参数或默认值8（可能经Step 3.5自动升级为更大值），`memoryGb`根据memoryPerCore计算 |
| remarks | String | 备注说明（含GPU卡数、CPU节点推荐、高CPU算子升级提示、资源不均衡补齐建议） |

> **GPU资源说明**：GPU资源直接看`recommendedGpuCardsByType`字段，按卡型分组显示推荐卡数。显存规格由卡型决定（如H20=96GB、A100=40GB），无需转换为节点数。

### CpuNodeSpec结构

| 字段 | 类型 | 说明 |
|------|------|------|
| cores | Integer | CPU核数 |
| memoryGb | Double | 内存（GB），根据memoryPerCore计算得出（cores × memoryPerCore） |

## 请求/响应样例

> 本节先展示**请求样例**（4种典型场景），再展示**响应样例**（对应第一个请求场景的完整响应）。

---

### 请求样例

#### GPU+CPU混合场景（视频分析管线）

此示例同时指定了 `availableGpuCardsByType` 和 `availableCpuCores`，未指定 `memoryPerCore` 和 `memoryUsageRatio`（使用默认值4和0.8）。

```json
{
  "dag": [
    {
      "id": "download",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "CosDownloader",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": []
    },
    {
      "id": "extract",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "FrameExtractor",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": ["download"]
    },
    {
      "id": "analyze",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "FrameAnalyzer",
      "operatorVersion": "v1.0.0",
      "gpuType": "H20",
      "dependsOn": ["extract"]
    },
    {
      "id": "write",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "IcebergWriter",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": ["analyze"]
    }
  ],
  "availableGpuCardsByType": {"H20": 2000},
  "availableCpuCores": 10000
}
```

#### 纯CPU场景（代码扫描管线）

此示例只指定了 `availableCpuCores`，未指定 `availableGpuCardsByType`（因为都是CPU算子）。未指定 `memoryPerCore` 和 `memoryUsageRatio`，将使用默认值（4 和 0.8）。

```json
{
  "dag": [
    {
      "id": "node_1",
      "pipPackageName": "tencent-uc-scancode",
      "pipPackageVersion": "2.0.0",
      "operatorName": "Scancode",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": []
    },
    {
      "id": "node_2",
      "pipPackageName": "tencent-uc-scancode",
      "pipPackageVersion": "2.0.0",
      "operatorName": "CommentExtract",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": ["node_1"]
    },
    {
      "id": "node_3",
      "pipPackageName": "tencent-uc-scancode",
      "pipPackageVersion": "2.0.0",
      "operatorName": "Treesitter",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": ["node_1"]
    },
    {
      "id": "node_4",
      "pipPackageName": "tencent-uc-scancode",
      "pipPackageVersion": "2.0.0",
      "operatorName": "Opencoder",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dependsOn": ["node_3"]
    }
  ],
  "availableCpuCores": 1416
}
```

> **默认值说明**：此示例未指定 `memoryPerCore` 和 `memoryUsageRatio`，将使用默认值：`memoryPerCore=4`（每核4GB内存）、`memoryUsageRatio=0.8`（预留20%给系统/Ray开销）。

#### 异构混合场景

此示例展示了异构GPU场景：同一个DAG中不同节点使用不同类型的GPU卡（H20 和 H20_141G），同时显式指定 `memoryPerCore` 为 4（与默认值相同，此处仅为演示）。

```json
{
  "dag": [
    {
      "id": "preprocess",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "data_preprocessor",
      "operatorVersion": "v1.2.0",
      "gpuType": "CPU",
      "dependsOn": []
    },
    {
      "id": "feature_gpu",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "feature_extractor",
      "operatorVersion": "v2.1.0",
      "gpuType": "H20",
      "dependsOn": ["preprocess"]
    },
    {
      "id": "inference",
      "pipPackageName": "tencent-uc-ml",
      "pipPackageVersion": "2.0.1",
      "operatorName": "model_inference",
      "operatorVersion": "v1.0.0",
      "gpuType": "H20_141G",
      "dependsOn": ["feature_gpu"]
    }
  ],
  "availableGpuCardsByType": {"H20": 250, "H20_141G": 250},
  "availableCpuCores": 2000,
  "memoryPerCore": 4
}
```

此示例指定 `memoryPerCore` 为 4，表示每个CPU核对应4GB内存（8核机器=32GB）。如果用户已有集群是1:3配比的8核机器，可同时传 `memoryPerCore=3` 和 `cpuCoresPerNode=8`（两者都传才视为已有集群）。也支持小数配比，如 `memoryPerCore=2.5` 表示每核2.5GB（8核机器=20GB）。仅传 `memoryPerCore=3` 表示用户偏好1:3配比，但不代表已有机器。

#### 纯GPU场景

当DAG中所有算子都是GPU算子时，不需要传 `availableCpuCores`。响应中 `recommendedCpuCores` 为0、`recommendedMemoryMb` 为0、`recommendedCpuNodes` 为null、`cpuNodeSpec` 为null。

```json
{
  "dag": [
    {
      "id": "inference",
      "pipPackageName": "tencent-uc-ml",
      "pipPackageVersion": "2.0.0",
      "operatorName": "ModelInference",
      "operatorVersion": "v1.0.0",
      "gpuType": "H20",
      "dependsOn": []
    }
  ],
  "availableGpuCardsByType": {"H20": 100}
}
```

> **纯GPU DAG说明**：纯GPU场景下 `availableCpuCores` 可以不传，`recommendedCpuNodes` 为null，`cpuNodeSpec` 为null，`recommendedCpuCores` 和 `recommendedMemoryMb` 均为0。GPU资源直接看 `recommendedGpuCardsByType` 字段。

---

### 响应样例

#### GPU+CPU混合场景响应样例

对应上文"GPU+CPU混合场景（视频分析管线）"的请求。以下为完整响应体，其中 `rayConfig`、`baseline`、`estimatedQps` 等字段均为**响应**中返回的推荐结果和基线数据，不在请求中传入：

```json
{
  "nodes": [
    {
      "nodeId": "download",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "CosDownloader",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dataSpec": null,
      "rayConfig": {
        "batchSize": 1,
        "concurrency": 160,
        "numCpus": 0.3,
        "numGpus": 0
      },
      "baseline": {
        "batchSize": 1,
        "qps": 50.0,
        "cpuAvgUsage": 30.0,
        "peakMemoryMb": 512.0,
        "gpuAvgUsage": 0,
        "peakGramMb": 0
      },
      "estimatedQps": 8000.0,
      "remarks": "按CPU利用率30%分配→numCpus=0.30，峰值内存512MB，内存不是瓶颈"
    },
    {
      "nodeId": "extract",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "FrameExtractor",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dataSpec": null,
      "rayConfig": {
        "batchSize": 1,
        "concurrency": 800,
        "numCpus": 0.8,
        "numGpus": 0
      },
      "baseline": {
        "batchSize": 1,
        "qps": 10.0,
        "cpuAvgUsage": 80.0,
        "peakMemoryMb": 2048.0,
        "gpuAvgUsage": 0,
        "peakGramMb": 0
      },
      "estimatedQps": 8000.0,
      "remarks": "按CPU利用率80%分配→numCpus=0.80，峰值内存2GB，内存不是瓶颈"
    },
    {
      "nodeId": "analyze",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "FrameAnalyzer",
      "operatorVersion": "v1.0.0",
      "gpuType": "H20",
      "dataSpec": null,
      "rayConfig": {
        "batchSize": 8,
        "concurrency": 4000,
        "numCpus": 0,
        "numGpus": 0.5
      },
      "baseline": {
        "batchSize": 8,
        "qps": 2.0,
        "cpuAvgUsage": 0,
        "peakMemoryMb": 2048.0,
        "gpuAvgUsage": 45.0,
        "peakGramMb": 12288.0
      },
      "estimatedQps": 8000.0,
      "remarks": "利用率45%允许共享（≤阈值60%），每卡可装2个→numGpus=0.50（显存允许装8个）"
    },
    {
      "nodeId": "write",
      "pipPackageName": "tencent-uc-operators",
      "pipPackageVersion": "1.0.0",
      "operatorName": "IcebergWriter",
      "operatorVersion": "v1.0.0",
      "gpuType": "CPU",
      "dataSpec": null,
      "rayConfig": {
        "batchSize": 100,
        "concurrency": 80,
        "numCpus": 0.2,
        "numGpus": 0
      },
      "baseline": {
        "batchSize": 100,
        "qps": 100.0,
        "cpuAvgUsage": 20.0,
        "peakMemoryMb": 512.0,
        "gpuAvgUsage": 0,
        "peakGramMb": 0
      },
      "estimatedQps": 8000.0,
      "remarks": "按CPU利用率20%分配→numCpus=0.20，峰值内存512MB，内存不是瓶颈"
    }
  ],
  "recommendedGpuCardsByType": {"H20": 2000.0},
  "recommendedCpuCores": 704.0,
  "recommendedMemoryMb": 1761280.0,
  "bottleneckOperatorId": "analyze",
  "estimatedPipelineQps": 8000.0,
  "resourceFormula": "[download×160(CPU) + extract×800(CPU) + analyze×4000(H20) + write×80(CPU)]",
  "recommendedCpuNodes": 88,
  "cpuNodeSpec": {
    "cores": 8,
    "memoryGb": 32.0
  },
  "remarks": "共需GPU卡：2000张。 建议CPU节点：88台（8核32G/台）。 GPU是当前瓶颈(利用率100%，已接近打满)，CPU资源富余(利用率7%)。若需进一步提升管线QPS，需要增加GPU资源。"
}
```

> **remarks前缀说明**：汇总`remarks`的各段之间以空格分隔，首段无前导空格。

## 算法流程图

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                          DAG智能调参推荐流程                                  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 0: DAG拓扑校验                                                          │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 在开始计算之前，先验证DAG输入的合法性：                                 │  │
│  │  1. 空DAG校验：DAG不能为空，至少需要一个算子节点                        │  │
│  │  2. 节点数量上限校验：DAG节点数量不能超过100个                           │  │
│  │  3. 节点null校验：DAG中不能包含null元素                                 │  │
│  │  4. 节点必填字段校验：id、pipPackageName、pipPackageVersion、            │  │
│  │     operatorName、operatorVersion不能为空                               │  │
│  │  5. nodeId唯一性：各节点的id不能重复                                    │  │
│  │  6. dependsOn引用合法性：dependsOn中引用的节点必须存在于DAG中            │  │
│  │  7. 自依赖检测：节点不能依赖自身                                        │  │
│  │  8. 重复依赖检测：节点的dependsOn中不能有重复元素                        │  │
│  │  9. 循环依赖检测：使用Kahn算法拓扑排序检测环（如A→B→C→A）              │  │
│  │  10. 如有校验失败 → 直接报错返回（INVALID_ARGUMENT）                     │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 1: 收集基线数据                                                            │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 遍历DAG节点，每个节点最多3次DB查询（算子→版本→基线）：                  │  │
│  │  0. 按(pipPackageName,pipPackageVersion,name)三元组精确查询算子         │  │
│  │  1. 按(operatorId,version)精确查询算子版本                              │  │
│  │  2. 校验请求gpuType与算子注册类型的一致性（GPU算子不能传CPU，反之亦然）  │  │
│  │  3. 校验GPU卡型合法性：GPU算子的gpuType必须在已知的GPU规格列表中         │  │
│  │  4. 按 gpuType + dataSpec 筛选，先排除异常基线（所有关键指标<=0均异常），│  │
│  │     再选取资源效率最高的基线记录。异常过滤数量记录在日志和remarks中      │  │
│  │     （最小化 costPerQps = numGpus/qps 或 numCpus/qps，而非仅max(qps)）│  │
│  │  5. 统一异常校验（CPU/GPU共用逻辑）：                                    │  │
│  │     CPU算子：QPS<=0 或 cpuAvgUsage<=0 或 peakMemoryMb<=0 → 异常        │  │
│  │     GPU算子：QPS<=0 或 gpuAvgUsage<=0 或 peakGramMb<=0 → 异常          │  │
│  │  6. 获取: qps, batchSize, cpuAvgUsage, peakMemoryMb,                    │  │
│  │          gpuAvgUsage, peakGramMb                                       │  │
│  │  7. 如有节点无有效基线数据 → 报错返回（列出所有缺失/无效节点及原因）     │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 1.5: 资源参数必填校验                                                    │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 基线解析完成后，根据DAG中包含的算子类型校验资源参数：                    │  │
│  │  1. DAG含GPU算子 → availableGpuCardsByType 必须传入，                   │  │
│  │     且必须覆盖DAG中所有GPU算子使用的卡型，每个卡型可用卡数≥1            │  │
│  │  2. DAG含CPU算子 → availableCpuCores 必须传入                           │  │
│  │  3. 纯GPU DAG不要求传availableCpuCores，纯CPU DAG不要求传GPU资源        │  │
│  │  4. 校验失败 → 直接报错返回（INVALID_ARGUMENT）                         │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼

┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 2: GPU 装箱计算 → 产出 numGpus                                          │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 职责：根据显存+利用率双重约束，计算每个GPU算子的 numGpus。              │  │
│  │ 显存约束折入 numGpus 后，Step 4 用卡数约束等价于约束了显存。            │  │
│  │                                                                        │  │
│  │ 算法：                                                                  │  │
│  │  0. 前置校验：峰值显存 > 单卡显存 → 报错（暂不支持单算子占多卡）      │  │
│  │  1. maxOpsByGram  = floor(单卡显存 / 峰值显存)     ← 硬约束，超了OOM   │  │
│  │  2. maxOpsByUsage = 利用率≤阈值 ? max(2,floor(100/利用率)) : 1 ← 软限制│  │
│  │  3. maxOpsPerCard = min(maxOpsByGram, maxOpsByUsage)                    │  │
│  │  4. numGpus = 1.0 / maxOpsPerCard                                      │  │
│  │                                                                        │  │
│  │ 示例（阈值=0.6）：                                                       │  │
│  │  利用率45%, 显存12GB/96GB → maxOps=min(8,2)=2 → numGpus=0.5           │  │
│  │  利用率65%               → 超阈值         → numGpus=1.0（独占）        │  │
│  │  利用率30%, 显存60GB/96GB → maxOps=min(1,3)=1 → numGpus=1.0（显存限制）│  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 3: CPU 资源计算 → 产出 numCpus                                          │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 职责：根据利用率计算每个CPU算子的 numCpus。                             │  │
│  │ 内存约束由 Step 4 的 Q_memory 独立处理，不折入 numCpus。                │  │
│  │                                                                        │  │
│  │ 算法：numCpus = cpuAvgUsage / 100（最小0.01，防御性下限）                │  │
│  │                                                                        │  │
│  │ 示例：                                                                  │  │
│  │  利用率80% → numCpus=0.8                                               │  │
│  │  利用率30% → numCpus=0.3                                               │  │
│  │  利用率5%  → numCpus=0.05（保留真实值，remarks标注极低利用率）            │  │
│  │                                                                        │  │
│  │ 与 Step 2 的差异：GPU 将显存折入 numGpus（显存是物理硬约束，且须对齐装箱粒度）│  │
│  │ CPU 内存则由 Step 4 的 Q_memory 独立约束（更清晰，numCpus只表示CPU）   │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 3.5: 机型规格校验与自动升级                                                │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 职责：验证当前机型能否容纳所有CPU算子，必要时自动升级。                  │  │
│  │                                                                        │  │
│  │ 检测维度（取两者中较大值决定是否升级）：                                 │  │
│  │  1. 内存容量：CPU算子峰值内存 > 整机可用内存？                          │  │
│  │  2. CPU核数：CPU算子 numCpus > 当前机型核数？                           │  │
│  │                                                                        │  │
│  │ 行为（因用户是否指定机型而不同）：                                       │  │
│  │  · 已有集群：内存超限→报错(INVALID_ARGUMENT)，CPU超限→remarks提示      │  │
│  │  · 无集群：自动升级cpuCoresPerNode（保持配比不变）                       │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 4: 等QPS分配（基于资源上限精确计算并发度）                                    │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 职责：基于 Step 2/3 产出的 numGpus/numCpus 和资源上限，精确计算          │  │
│  │ 每个算子的并发度，使管线QPS最大化。                                      │  │
│  │                                                                        │  │
│  │ 公式（设目标管线QPS = Q）：                                               │  │
│  │                                                                        │  │
│  │ GPU约束（numGpus已折入显存+利用率，见Step 2）：                          │  │
│  │   Q_gpu(t) = availableCards(t) / Σ(numGpus_i / qps_i) [按卡型t分别]    │  │
│  │                                                                        │  │
│  │ CPU约束（numCpus仅按利用率，内存独立约束）：                             │  │
│  │   Q_cpu    = availableCpuCores  / Σ(numCpus_i / qps_i)                 │  │
│  │   Q_memory = usableMemoryMb / Σ(peakMemoryMb_i / qps_i)                     │  │
│  │     （其中 usableMemoryMb = availableMemoryMb × memoryUsageRatio）          │  │
│  │                                                                        │  │
│  │     Q = min(各Q_gpu(t), Q_cpu, Q_memory)                                      │  │
│  │                                                                        │  │
│  │ 并发度：concurrency_i = round(Q / qps_i)，至少为1                       │  │
│  │ 校验：round可能导致超限 → 精确计算各维度允许的最大并发度，一步到位调整    │  │
│  │ 节约：round取整可能产生冗余并发度 → 自动削减不影响管线QPS的冗余          │  │
│  │ 再利用：削减冗余释放的资源 → 分配给瓶颈节点增加并发度，提升管线QPS        │  │
│  │ 管线QPS = min(所有算子的 qps_i × concurrency_i)                         │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Step 5: 构建响应                                                             │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 每个节点: batchSize, concurrency, numCpus/numGpus, estimatedQps        │  │
│  │ 汇总: recommendedGpuCardsByType/CpuCores/MemoryMb,                     │  │
│  │       bottleneckOperatorId,                                            │  │
│  │       estimatedPipelineQps, resourceFormula                             │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
```

## 核心计算逻辑详解

> 以下各节编号与流程图的 Step 一一对应。

### Step 1: 收集基线数据

逐节点查询基线数据，每个节点经过以下步骤：
1. **查询算子**：按 `(pipPackageName, pipPackageVersion, name)` 精确查询算子实体
2. **查询版本**：按 `(operatorId, version)` 精确查询算子版本
3. **查询基线**：按 `operatorVersionId` 查出所有基线记录，按 `gpuType/dataSpec` 过滤。先排除异常基线（CPU算子：QPS<=0 或 cpuAvgUsage<=0 或 peakMemoryMb<=0；GPU算子：QPS<=0 或 gpuAvgUsage<=0 或 peakGramMb<=0），再从有效基线中选取**资源效率最高**的记录（即 `costPerQps = numGpus/qps` 或 `numCpus/qps` 最小的，costPerQps 相同时取 batchSize 最小的）。异常过滤数量会记录在日志中，并在对应节点的 remarks 中提示。排除异常基线是因为：异常数据（如CPU利用率=0）的costPerQps可能因防御性下限（0.01）而偏低，导致被错误选中。若排除后无有效基线，直接报错并给出精确的异常原因（列出每个<=0指标的名称和值）。costPerQps 同时考虑了 QPS 和装箱/资源利用效率——一条 QPS 略低但利用率低（可多装/少占资源）的基线，在同等资源下可能跑出远高于 QPS 最高基线的管线吞吐

所有DAG节点必须有基线数据，否则接口返回错误，列出所有缺失节点。

无基线数据的原因：
- **未找到算子定义**：`pipPackageName/pipPackageVersion/operatorName` 组合不存在
- **未找到算子版本**：算子存在但指定的 `operatorVersion` 不存在
- **类型不匹配**：请求中的 `gpuType` 与算子在系统中注册的类型不一致（如GPU算子传了 `gpuType=CPU`，或CPU算子传了 `gpuType=H20`）
- **GPU卡型不支持**：请求中的 `gpuType` 不在系统支持的GPU规格列表中（如拼写错误的卡型名称）
- **未找到匹配的基线数据**：算子版本存在，但没有符合 `gpuType` 和 `dataSpec` 的基线记录
- **基线数据全部无效**：所有基线记录的关键指标存在<=0的异常值，无可用基线。具体校验规则：
  - CPU算子：`QPS`、`cpuAvgUsage`、`peakMemoryMb` 任一<=0即为异常基线
  - GPU算子：`QPS`、`gpuAvgUsage`、`peakGramMb` 任一<=0即为异常基线
  - 正常基线数据所有关键指标均>0（压测框架最低上报0.01）
  - 存在有效基线时，异常基线会被自动过滤（日志记录过滤数量，remarks中提示）

**错误响应示例**：
```json
{
  "errorCode": "INVALID_ARGUMENT",
  "message": "以下 2 个节点缺少基线数据，无法进行参数推荐：\n  - 节点[node_a]: 未找到算子定义: my-package/1.0.0/MyOperator\n  - 节点[node_b]: 未找到匹配的基线数据: OtherOperator@v1 (gpuType=H20_141G, dataSpec=video_720p)\n请先为这些算子添加基线数据后再进行推荐。"
}
```

**解决方法**：
1. 通过 `POST /operators/{operatorId}/versions` 接口创建算子版本时，在 `baselines` 字段中提供基线数据
2. 或通过 `POST /operators/{operatorId}/versions/{versionId}/baselines` 接口单独添加基线数据

### Step 2: GPU 装箱计算

**职责**：根据显存+利用率双重约束，计算每个GPU算子的 `numGpus`。

每张 GPU 卡是一个独立的物理单元（声明容量 1.0），`numGpus` 不对齐 `1/N` 粒度时会在每张卡上产生无法利用的残余容量（碎片）。这是按卡分配的固有数学特性，任何 bin packing 调度器（包括 Ray 的 first-fit 算法）都无法避免。

**核心算法**：
```
// 前置校验：峰值显存超过单卡时直接报错（暂不支持单算子占多卡）
if (算子峰值显存 > 单卡显存) {
    报错 → INVALID_ARGUMENT: 峰值显存超过单卡显存，暂不支持单算子占多卡
}

// 显存约束（硬约束，超了会OOM）
maxOpsPerCardByGram = floor(单卡显存 / 算子峰值显存)

// 利用率约束（软限制，受gpuPackingThreshold阈值控制）
if (GPU利用率 <= gpuPackingThreshold) {
    maxOpsPerCardByUsage = max(2, floor(100 / GPU利用率))  // 在阈值内至少装2个
} else {
    maxOpsPerCardByUsage = 1                               // 超阈值，强制独占
}

maxOpsPerCard = min(maxOpsPerCardByGram, maxOpsPerCardByUsage)
numGpus = 1.0 / maxOpsPerCard
```

**gpuPackingThreshold 参数**（默认0.6，即60%）：

利用率是**软限制**（与显存的硬约束不同）。阈值的核心语义是"允许更拥挤地共享"——只要利用率在阈值以内，就认为算子之间可以共享GPU卡，**至少装2个**（`max(2, floor(100/利用率))`）。比如两个60%利用率的算子，在阈值70%下就当成各占0.5张卡来装。显存约束（硬约束）仍然通过 `min(maxOpsByGram, maxOpsByUsage)` 保护，不会因共享导致OOM。

| GPU利用率 | 阈值=0.6 | 阈值=0.7 |
|-----------|----------|----------|
| 45% | numGpus=0.5（装2个） | numGpus=0.5（装2个） |
| 55% | numGpus=0.5（装2个，软限制保底） | numGpus=0.5（装2个，软限制保底） |
| 60% | numGpus=0.5（装2个，软限制保底） | numGpus=0.5（装2个，软限制保底） |
| 65% | numGpus=1.0（超阈值，强制独占） | numGpus=0.5（装2个，软限制保底） |
| 75% | numGpus=1.0（超阈值，强制独占） | numGpus=1.0（超阈值，强制独占） |

> **设计要点**：阈值作为软限制的保底机制——在阈值内的算子至少装2个共享一张卡。
> 这让阈值的效果更加明显：提高阈值就能让更多算子参与共享，真正实现"用户希望更拥挤一些"的语义。
> 显存约束仍然是硬约束，通过 `min()` 保护不会OOM。

**为什么需要对齐装箱粒度？**

`numGpus` 是给调度器（Ray）看的**资源声明值**，调度器根据 `numGpus` 决定把 worker 放到哪张卡上。对齐到 `1/maxOpsPerCard` 是为了**从数学上消除碎片**——让 N 个 worker 恰好占满一张卡的声明容量，而非改变算子的实际利用率。

例如GPU利用率45%：如果直接设 `numGpus=0.45`，每张卡放2个worker后声明占用0.9，剩余0.1放不下第3个worker（需要0.45），造成**碎片**。再看一个更极端的例子：2张卡、`numGpus=0.6`，每张卡只能放1个worker（`floor(1.0/0.6)=1`），2张卡只能跑2个worker，每张卡浪费0.4的声明容量——这不是 Ray 的限制，而是按卡装箱的整数除法必然结果（`1.0 mod 0.6 = 0.4`），换任何调度器都一样。对齐到 `numGpus=0.5`（`1/2`）后，每张卡恰好放2个worker，声明容量完全利用，**无碎片**。

注意：算子实际运行时的GPU利用率仍然是45%，`numGpus` 只影响调度器的放置决策，不改变算子的真实资源消耗。

**装箱粒度速查（阈值=0.6）**：

| GPU利用率 | maxOpsPerCard | numGpus | 单卡装箱 |
|-----------|---------------|---------|----------|
| 25% | 4 | 0.25 | 可装4个（floor(100/25)=4） |
| 30% | 3 | ≈0.33 | 可装3个（floor(100/30)=3） |
| 45% | 2 | 0.5 | 可装2个（floor(100/45)=2） |
| 50% | 2 | 0.5 | 可装2个（floor(100/50)=2） |
| 55% | 2 | 0.5 | 可装2个（floor(100/55)=1，但软限制保底2） |
| 60% | 2 | 0.5 | 可装2个（floor(100/60)=1，但软限制保底2） |
| 61% | 超阈值 | 1.0 | 独占1卡 |

**显存约束优先场景**：
```
H20显存96GB, 算子峰值显存60GB, GPU利用率30%
→ maxOpsByGram=1, maxOpsByUsage=3 → maxOps=min(1,3)=1
→ numGpus=1.0（虽然利用率只有30%，但显存装不下2个）
```

**设计要点**：显存约束折入 `numGpus` 后，Step 4 用卡数约束等价于约束了显存，无需单独的显存约束。

### Step 3: CPU 资源计算

**职责**：根据利用率计算每个CPU算子的 `numCpus`。

**核心算法**：
```
numCpus = cpuAvgUsage / 100          // 最小0.01（防御性下限）
```

`numCpus` 保留算子的真实 CPU 需求，不强制兜底。对于极低利用率的算子（如1%→0.01），保留真实值让 Step 4 的 `Q_memory` 内存约束发挥作用——这类算子几乎不占 CPU，内存才是真正的瓶颈。内存约束由 Step 4 的 `Q_memory` 独立处理。

**示例**：

| CPU利用率 | numCpus | 说明 |
|-----------|---------|------|
| 80% | 0.8 | 按利用率分配 |
| 30% | 0.3 | 按利用率分配 |
| 5% | 0.05 | 利用率极低，保留真实值（CPU几乎不占资源，remarks标注极低利用率并根据内存压力定量判断是否为主要约束） |
| 1% | 0.01 | 极低利用率，恰好等于防御性下限（1/100=0.01=MIN_NUM_CPUS） |
| 800% | 8.0 | 多核并行算子 |

**为什么 CPU 不像 GPU 那样将内存折入 `numCpus`？**

GPU 和 CPU 的资源维度存在根本差异，导致两者采用不同的约束策略：

| 特性 | GPU（numGpus 折入显存） | CPU（numCpus 不折入内存） |
|------|------------------------|-------------------------|
| 资源模型 | **multi-instance 离散资源**：一张 GPU 卡是一个固定容量的独立物理单元（声明容量 1.0），多个 worker 共享同一张卡（如 `numGpus=0.5` 表示两个 worker 共享一张卡）。`numGpus` 声明值必须对齐到 `1/N` 粒度（如 0.5、0.33、0.25），否则会因按卡装箱的整数除法产生碎片（详见 Step 2「为什么需要对齐装箱粒度」） | **连续可分资源**：CPU 核数和内存可按任意浮点值分配，不存在按卡装箱的对齐问题。`numCpus=0.3` 就是声明 0.3 核，不产生碎片 |
| 显存/内存与声明值的关系 | **隐式绑定**：`numGpus` 决定了一张卡上放几个 worker，而每张卡的显存容量固定——装箱算法在规划阶段已通过 `maxOpsByGram` 保证同卡上所有 worker 的峰值显存之和不超过单卡容量（Ray 运行时不做显存隔离）。因此 `numGpus` 一个声明值就隐式约束了显存 | **无关联**：`numCpus` 不控制内存分配。`numCpus=0.3` 的 worker 可能消耗 512MB 或 2GB 内存，两者声明相同的 CPU 核数但内存需求天差地别 |
| 约束维度 | **一维**：`numGpus` 同时约束了卡的调度配额和显存安全，`Q_gpu` 一个公式即够 | **二维**：`numCpus` 只约束 CPU 核数，内存需要独立的 `Q_memory` 约束，两者在 `min()` 中分别参与瓶颈判定 |

分离设计的好处：
1. **语义纯粹**：`numCpus=0.3` 忠实反映 30% 的 CPU 利用率，不会因内存大而虚高（如果内存折入导致 `numCpus=0.8`，用户会误以为算子是 CPU 密集型）
2. **瓶颈可见**：当 `Q_memory < Q_cpu` 时，系统能精确告知「内存是瓶颈」并给出配比建议。折入后这个信息被藏进 `numCpus`，无法区分
3. **配比优化可行**：CPU 和内存独立后，系统可以自动模拟不同 `memoryPerCore` 配比下的管线 QPS，在 remarks 中给出配比建议（如「改用1:4配比后管线QPS可提升」）

**注意**：`rayConfig` 中不返回 `memoryBytes`。系统通过 `Q_memory` 在整体层面控制内存总量不超限（`Σ(concurrency × peakMemoryMb) ≤ 可用内存`），无需用户手动配置单 worker 的 memory 参数。`baseline.peakMemoryMb` 仅供参考和调试，不建议直接用于 Ray 的 `memory` 配置（因为内存采集精度不够可靠）。

### Step 3.5: 机型规格校验与自动升级

**职责**：在 Step 2/3 计算出各算子的 `numCpus`/`numGpus` 后、Step 4 等QPS分配之前，验证当前机型规格是否能容纳所有算子，必要时自动升级。

**检测维度**（取两者中较大值决定是否升级）：
1. **内存维度**：CPU 算子的峰值内存是否超过整机可用内存（`cpuCoresPerNode × memoryPerCore × memoryUsageRatio`）
2. **CPU核数维度**：CPU 算子的 `numCpus` 是否超过当前机型核数（如多核并行算子需要 9 核但机型只有 8 核）

**行为**（因用户是否指定机型而不同）：

| 条件 | 内存超限（场景A） | CPU核数超限 |
|------|------------------|-------------|
| 已有集群（同时指定 `memoryPerCore` 和 `cpuCoresPerNode`） | **直接返回错误**（INVALID_ARGUMENT），列出超限算子和需要的最小机型 | **不报错**，在 remarks 中提示（仍能运行，性能受限） |
| 无集群（未同时指定） | **自动升级** `cpuCoresPerNode`（保持配比不变） | **自动升级** `cpuCoresPerNode`（保持配比不变） |

**自动升级逻辑**：
```
// 内存维度需要的核数
coresByMemory = ceil(maxPeakMemoryGb / (memoryPerCore × memoryUsageRatio))，向上取整到8的整数倍（始终按标准机型步长8对齐，而非按用户传入的cpuCoresPerNode对齐）

// CPU维度需要的核数（留10%余量给系统/Ray开销）
coresByCpu = ceil(maxNumCpus × 1.1)，向上取整到8的整数倍（同上）

// 取更大的
suggestedCores = max(coresByMemory, coresByCpu)
```

**示例**：
- 默认机型 8核32G，某算子峰值内存 28GB（机器可用 32×0.8=25.6GB，超限）→ 自动升级到 16核64G
- 默认机型 8核32G，某算子 numCpus=9.0 → 自动升级到 16核64G（ceil(9×1.1)=10，向上取整到16）

**场景B**（能跑但有浪费）：算子峰值内存不超过整机可用内存，但因内存限制每台机器能运行的并发数少于 CPU 理论值 → 正常返回方案，在 remarks 中标记为【注意】。

### Step 4: 等QPS分配

**职责**：基于 Step 2/3 产出的 `numGpus`/`numCpus` 和资源上限，精确计算每个算子的并发度。

**核心公式**（设目标管线QPS = Q）：
```
GPU约束（numGpus已折入显存+利用率，见Step 2）：
  Q_gpu(t) = availableCards(t) / Σ(numGpus_i / qps_i)  [按卡型t分别计算]

CPU约束（numCpus仅按利用率，内存独立约束）：
  Q_cpu    = availableCpuCores  / Σ(numCpus_i / qps_i)
  Q_memory = usableMemoryMb / Σ(peakMemoryMb_i / qps_i)  [统计所有CPU算子]
    （其中 usableMemoryMb = availableMemoryMb × memoryUsageRatio）

Q = min(各Q_gpu(t), Q_cpu, Q_memory)

concurrency_i = round(Q / qps_i)，至少为1
estimatedQps_i = qps_i × concurrency_i
管线QPS = min(所有算子的 estimatedQps)
```

> `availableMemoryMb` 如用户未指定，自动推算：`availableCpuCores × memoryPerCore × 1024`。无论手动传入还是自动推算，系统都会自动乘以 `memoryUsageRatio` 得到实际可用内存（扣除系统/Ray开销后的上限，即公式中的 `usableMemoryMb`）后再进行计算。用户无需手动计算，只需传入总物理内存和比例即可。
> `Q_memory` 统计所有 CPU 算子的 `peakMemoryMb`（异常基线已在 Step 1 中过滤，有效基线的 peakMemoryMb 必定>0）。`recommendedMemoryMb` 同理。

**三维资源约束模型**：

| 维度 | 适用算子 | 约束含义 | 资源来源 |
|------|----------|----------|----------|
| Q_gpu(t) | GPU算子 | 按卡型分别GPU卡数+显存约束（numGpus已折入显存+利用率，见Step 2） | availableGpuCardsByType |
| Q_cpu | CPU算子 | CPU核数约束（numCpus仅反映利用率） | availableCpuCores |
| Q_memory | CPU算子 | 内存约束（直接用peakMemoryMb，独立于numCpus） | availableMemoryMb × memoryUsageRatio |

> **GPU 一维 vs CPU 二维的根因**：每张 GPU 卡是一个独立的物理单元（声明容量 1.0），`numGpus` 声明值决定了每张卡上装几个 worker（如 `numGpus=0.5` → 每卡装 2 个），且 Step 2 的装箱算法（`maxOpsByGram`）在规划阶段已保证同卡上所有 worker 的峰值显存之和不超过单卡容量（运行时不做显存隔离），因此 `numGpus` 一个声明值就隐式约束了显存，`Q_gpu` 一个维度即够。而 CPU 是连续可分资源，不存在按卡装箱的问题——`numCpus` 按任意浮点值声明 CPU 核数，但它不控制内存分配（`numCpus=0.3` 的 worker 内存消耗可以从 100MB 到 4GB 不等），所以内存必须通过独立的 `Q_memory` 约束，两者在 `min()` 中分别参与瓶颈判定。

**示例（视频分析管线，2000张GPU + 10000核CPU，默认memoryPerCore=4GB, ratio=0.8）**：
```
算子数据（来自 Step 2/3）：
  CosDownloader:   qps=50,  numCpus=0.3, numGpus=0, peakMemoryMb=512
  FrameExtractor:  qps=10,  numCpus=0.8, numGpus=0, peakMemoryMb=2048
  FrameAnalyzer:   qps=2,   numCpus=0,   numGpus=0.5 (GPU算子，不参与CPU/内存约束)
  IcebergWriter:   qps=100, numCpus=0.2, numGpus=0, peakMemoryMb=512

(1) 计算每QPS资源成本
  gpuCostPerQps    = 0.5/2 = 0.25
  cpuCostPerQps    = 0.3/50 + 0.8/10 + 0.2/100 = 0.088
  memoryCostPerQps = 512/50 + 2048/10 + 512/100 = 10.24 + 204.8 + 5.12 = 220.16

(2) 计算目标Q
  totalMemoryMb = 10000 × 4 × 1024 = 40960000  (总内存 = cpuCores × memoryPerCore × 1024)
  usableMemoryMb = 40960000 × 0.8 = 32768000    (可用内存 = 总内存 × memoryUsageRatio)
  Q_gpu    = 2000 / 0.25 = 8000
  Q_cpu    = 10000 / 0.088 ≈ 113636
  Q_memory = 32768000 / 220.16 ≈ 148836
  Q = min(8000, 113636, 148836) = 8000

(3) 分配并发度
  CosDownloader:   round(8000/50) = 160,  estimatedQps = 8000
  FrameExtractor:  round(8000/10) = 800,  estimatedQps = 8000
  FrameAnalyzer:   round(8000/2) = 4000,  estimatedQps = 8000
  IcebergWriter:   round(8000/100) = 80,  estimatedQps = 8000

实际资源消耗：
  GPU:    4000 × 0.5 = 2000卡 ≤ 2000 ✓
  CPU:    160×0.3 + 800×0.8 + 80×0.2 = 704核 ≤ 10000 ✓
  内存:   160×512 + 800×2048 + 80×512 = 1,761,280MB ≤ 32,768,000MB ✓（仅CPU算子）
  管线QPS = 8000
```

**资源约束校验**：round 四舍五入可能导致资源略微超出上限（GPU卡数、CPU核数或内存），系统会找到 estimatedQps 最高且消耗超限资源的算子，精确计算其在各超限维度下允许的最大并发度并一步到位地调整（取各维度最小值），避免逐一减1的低效循环。

**资源节约优化**：资源约束校验通过后，系统会进一步检查是否有冗余并发度可以削减。round 取整可能导致部分算子的 estimatedQps 高于管线瓶颈 QPS（`min(各节点estimatedQps)`），这些"多余"的并发度浪费资源但不提升管线QPS。对于每个有冗余的节点，系统直接计算满足 `baselineQps × targetConcurrency >= pipelineQps` 的最小 `targetConcurrency`（= `ceil(pipelineQps / baselineQps)`），一步到位地削减到目标值，避免逐一减1的低效循环。此优化不影响管线QPS，但可以节约 GPU 卡数、CPU 核数和内存。

**资源再利用优化**：资源节约优化削减非瓶颈节点的冗余并发度后，可能释放了部分资源（GPU卡、CPU核、内存）。系统会尝试将这些节约出来的资源分配给当前瓶颈节点（`estimatedQps` 最低的节点），增加其并发度以提升管线整体QPS。具体逻辑：(1) 找到当前瓶颈节点；(2) 计算各资源维度的剩余量（减去浮点容差，防止因浮点精度导致微量超限），取最小值作为可增加的并发度上限；(3) 进一步限制增加量不超过第二慢节点的 estimatedQps（避免瓶颈转移后产生新浪费）；(4) 增加后再次 trim 其他节点的冗余，迭代直到收敛。此优化在资源约束校验调整了部分节点并发度后特别有效——调整释放的资源能被重新利用给瓶颈节点，避免资源闲置。

**瓶颈算子的确定**：`bottleneckOperatorId` 取 baselineQps 最低的算子（即单worker吞吐最慢、需要最多并发来补齐的算子）。`estimatedPipelineQps` = min(各算子的 estimatedQps)。由于 round 取整，各算子的 estimatedQps 可能存在微小差异，因此 `estimatedPipelineQps` 对应的最慢节点不一定是 `bottleneckOperatorId` 指向的节点——前者反映取整后的实际瓶颈，后者反映算法意义上的天然瓶颈。

## 支持的硬件规格

### GPU规格

| 类型 | 显存(MB) | 说明 |
|------|----------|------|
| V100 | 32,768 | V100 GPU，32GB显存 |
| P40 | 25,600 | P40 GPU，25GB显存 |
| A100 | 40,960 | A100 GPU，40GB显存 |
| A100PRO | 40,960 | A100PRO GPU，40GB显存 |
| H800 | 81,920 | H800 GPU，80GB显存 |
| L40S | 47,104 | L40S GPU，46GB显存 |
| H20 | 98,304 | H20 GPU，96GB显存 |
| H20_141G | 144,384 | H20 141G版GPU，141GB显存 |
| L40 | 47,104 | L40 GPU，46GB显存 |
| L20 | 24,576 | L20 GPU，24GB显存 |

> 如需新增GPU卡型，在代码 `HardwareSpec.GpuSpec` 枚举中添加即可。
> 注：以上显存数据来源于公司内部运维GPU规格列表，部分卡型的显存值可能与英伟达官方标称值不同（如P40内部登记25GB、L40S/L40内部登记46GB等），以代码中 `HardwareSpec.GpuSpec` 的定义为准。

### CPU规格

CPU内存配比通过 `memoryPerCore` 参数指定，默认值为4（每核对应4GB内存）。

## 输出结果用法（Ray map_batches配置）

响应中每个节点的 `rayConfig` 对象可以直接映射到 Ray `map_batches` 参数：

```python
import requests

# 调用推荐接口
response = requests.post("http://api/operators/dag/recommend", json={...})
result = response.json()

# 直接使用 rayConfig 配置 Ray 算子
for node in result["nodes"]:
    ray_config = node["rayConfig"]
    
    ds = ds.map_batches(
        get_operator(node["operatorName"]),
        batch_size=ray_config["batchSize"],
        concurrency=ray_config["concurrency"],
        num_cpus=ray_config["numCpus"],
        num_gpus=ray_config["numGpus"]
    )

# 如需查看基线数据（调试/验证用）
for node in result["nodes"]:
    baseline = node["baseline"]
    print(f"{node['operatorName']}:")
    print(f"  压测batchSize: {baseline['batchSize']}")
    print(f"  单worker QPS: {baseline['qps']}")
    print(f"  CPU利用率: {baseline['cpuAvgUsage']}%")
    print(f"  峰值内存: {baseline['peakMemoryMb']}MB")
```

**字段说明**：
- `rayConfig`：Ray 配置参数，直接映射到 `map_batches`
  - `batchSize`：batch_size 参数
  - `concurrency`：并发度
  - `numCpus`：CPU资源配额（基于利用率）
  - `numGpus`：GPU资源配额（已对齐装箱粒度）
- `baseline`：基线数据（压测原始指标，用于参考和调试）
  - `batchSize`：压测时使用的 batch_size（rayConfig 中的 batchSize 来源于此）
  - `qps`：单 worker 的 QPS
  - `cpuAvgUsage`、`gpuAvgUsage`：利用率
  - `peakMemoryMb`、`peakGramMb`：峰值内存/显存（仅供参考和调试，系统已通过 `Q_memory` 在整体层面控制内存不超限）

## 取整策略

算法中涉及多处取整操作，不同业务场景使用不同的取整方式，遵循统一原则：

| 业务场景 | 取整方式 | 原因 |
|---------|---------|------|
| 物理资源分配（机器台数、GPU卡数） | `ceil` 向上 | 宁多不少，不够就无法运行 |
| 装箱/共享（单卡装几个算子） | `floor` 向下 | 宁少不多，装多了会OOM/过载 |
| 并发度/比例（等QPS分配） | `round` 四舍五入 | 追求最接近理想比例 |
| 展示值（remarks） | `round` 四舍五入 | 展示值应最接近真实值 |

各处取整的详细对应关系：

- **Step 2** GPU装箱：`floor(单卡显存 / 峰值显存)` 和 `floor(100 / 利用率)` — 装箱数宁少不多
- **Step 3** CPU资源：`numCpus = cpuAvgUsage / 100`，无取整（浮点精度直接使用），防御性下限0.01（防止浮点精度产生0或负值）
- **Step 3.5** 机型升级：`ceil(maxPeakMemoryGb / (memoryPerCore × memoryUsageRatio))` 和 `ceil(maxNumCpus × 1.1)`，再向上对齐到8的整数倍（始终按标准机型步长8对齐，而非按用户传入的cpuCoresPerNode对齐） — 机型规格宁大不小
- **Step 4** 等QPS并发度：`round(Q / qps_i)` — 追求最接近理想值。随后的资源节约优化会对每个 estimatedQps 严格高于管线QPS 的节点，直接计算满足 `baselineQps × targetConcurrency >= pipelineQps` 的最小并发度（= `ceil(pipelineQps / baselineQps)`），一步削减到位。再之后的资源再利用优化会将节约出来的资源分配给瓶颈节点，使用 `floor((剩余资源 - 浮点容差) / 单worker资源)` 计算可增加的并发度上限（浮点容差防止微量超限）
- **Step 5** 机器台数：`max(ceil(总核数 / 单机核数), ceil(总内存 / 单机可用内存))` — 机器数宁多不少。其中单机可用内存 = `单机物理内存 × memoryUsageRatio`
- **Step 5** CPU推荐核数（remarks）：`alignCeiling(ceil(numCpus × 1.1))` — 推荐机型规格向上取整留余量，再对齐到8的整数倍（标准机型步长）

## 注意事项

1. **基线数据来源**：基线数据通过算子框架压测获得（参考 `base_ops/benchmark.py`），存储在 `OperatorVersionBaselineEntity`
2. **无基线数据时**：当前实现要求所有节点必须有基线数据，否则返回错误（列出所有缺失节点），不使用默认值
3. **异构场景**：同一个DAG中每个节点可独立指定不同的 `gpuType`（如节点A用H20、节点B用A100、节点C用CPU），支持GPU+GPU、GPU+CPU的混合部署
4. **GPU装箱**：GPU的 `numGpus` 会自动对齐到装箱粒度（如0.5、0.33、0.25等），从数学上消除按卡装箱的碎片（声明值不对齐 `1/N` 时，每张卡必然出现无法利用的残余容量，这是任何 bin packing 调度器都会遇到的问题）。通过 `gpuPackingThreshold` 参数可控制何种利用率的算子允许共享GPU卡。**当显存约束比利用率约束更严格时（如显存80GB、单卡96GB），即使利用率低也会独占整卡**。**当算子峰值显存超过单卡显存时（如峰值100GB、单卡96GB），直接返回错误，暂不支持单算子占用多张GPU卡的场景**
5. **CPU内存约束**：CPU的 `numCpus` 只反映利用率（如0.3表示30%），内存约束由等QPS分配中的 `Q_memory` 独立处理。当内存成为瓶颈时，系统会降低整体并发度（而非调高 numCpus），确保 `Σ(concurrency × peakMemoryMb) ≤ availableMemoryMb × memoryUsageRatio`（即实际可用内存上限，详见Step 4算法详解）
6. **内存配置**：`rayConfig` 中不返回 `memoryBytes`，因为CPU内存采集精度不够可靠，不建议用户手动配置 Ray 的 `memory` 参数。系统通过 `Q_memory` 在整体层面控制内存总量不超限（`Σ(concurrency × peakMemoryMb) ≤ availableMemoryMb × memoryUsageRatio`），无需逐 worker 配置。`baseline.peakMemoryMb` 仅供参考和调试
7. **资源公式**：返回的 `resourceFormula` 直接展示各算子的真实并发度和节点类型（如 `[download×160(CPU) + extract×800(CPU) + analyze×4000(H20) + write×80(CPU)]`）
8. **默认值**：`memoryPerCore` 默认4（每核4GB内存），`memoryUsageRatio` 默认0.8（预留20%给系统/Ray开销），`gpuPackingThreshold` 默认0.6（即GPU利用率≤60%的算子允许多个共享同一张卡，超过60%则独占），`cpuCoresPerNode` 默认8核（内存根据memoryPerCore计算）。这些参数不传时使用默认值。其中 `memoryPerCore` 和 `cpuCoresPerNode` 需同时传入才视为已有集群（详见第9条）
9. **用户指定机型 vs 未指定机型**：系统通过 `memoryPerCore` 和 `cpuCoresPerNode` 是否**同时**传入来判断用户是否已有特定规格的集群：
   - **未传（使用默认值）**：说明用户还没有集群或不关心机型。系统直接推荐最优方案（自动选择能满足所有算子的最小机型），remarks 中直接说"方案已按XX规划"。如果默认机型（8核32G）无法满足算子的内存或CPU核数需求，系统自动升级 `cpuCoresPerNode`（如从8核升级到16核、24核、32核等，保持1:4配比不变），升级后的机型规格体现在 `cpuNodeSpec` 中
   - **仅传其中一个**：表示用户的偏好，而非已有集群。例如仅传 `memoryPerCore=5` 表示用户偏好1:5配比，仅传 `memoryPerCore=2.5` 表示用户偏好1:2.5配比，仅传 `cpuCoresPerNode=16` 表示用户偏好16核。系统会尊重用户的偏好（保持用户指定的配比或核数），但在需要时仍会自动升级机型规格（与"未传"行为一致）
   - **两者都传（已有集群）**：说明用户已有确定规格的集群（如同时指定 `memoryPerCore=5` 和 `cpuCoresPerNode=8` 表示已有8核40G的机器）。系统方案**基于用户指定的机型**不变（因为集群销毁和创建浪费时间），但在 remarks 中给出是否建议更大规格的提示：
     - 如果当前规格能满足：不额外提示
     - 如果当前规格效率较低（场景B）："方案仍基于当前机型，不影响正常运行"（算子峰值内存较大，每台机器可运行的并发数受内存限制，存在CPU资源浪费）
     - 如果当前规格完全无法满足（内存场景A）：直接返回错误，不给出配置方案。错误信息中会列出所有超过整机可用内存的算子、峰值内存、需要的最小机型规格
     - 如果CPU核数不足（如算子需9核但机型只有8核）：**不报错**（算子仍能运行，只是性能受限），在 remarks 中提示"建议有条件时升级至≥16核机型以获得更优性能"
   - **配比建议策略**：如果用户未指定配比，默认按1:4推荐。如果用户已有集群（同时指定了 `memoryPerCore` 和 `cpuCoresPerNode`，配比≠1:4），系统会模拟"在相同总资源下改用1:4配比"的管线QPS，与当前配比下的QPS做对比：
     - 改1:4后QPS能提升（>1%）：建议"改用标准1:4配比后管线QPS可提升（1:4配比在底层调度中资源碎片更少），建议调整"
     - 改1:4后QPS不提升或下降：不建议改配比，仅建议"增加CPU侧可用内存"
     - 配比 = 1:4：最优标准配比，不建议修改
     - 核心判断标准：改配比后在有限资源下能否提升整体管线QPS，而非简单比较配比大小
     - **`availableMemoryMb` 与配比模拟的关系**：配比模拟使用离散装箱模型，并会对每个模拟配比**独立做机型最低规格检查**（复用 Step 3.5 的逻辑）。例如用户当前 1:2（8c16g），单算子需 20GB 内存 → Step 3.5 升级到 16c32g；但模拟 1:4 配比时，8c32g 本身就能装下 20GB → 不需要升级。不同配比的最终机型规格可能不同，进而影响同一总资源池下能开出的机器台数：`actualNodes = min(⌊totalCpu/coresPerNode⌋, ⌊totalMemory/memoryPerNode⌋)`。例如100核+200GB时，1:3配比最终机型8c24g能开min(12,8)=8台→64核可用，而1:4配比最终机型8c32g能开min(12,6)=6台→48核可用。当 `availableMemoryMb` 未传时，系统根据 `availableCpuCores × memoryPerCore` 推算总内存（再乘 `memoryUsageRatio` 得可用内存），不同配比推算出不同的总内存，同样能产生有意义的配比建议
10. **高CPU利用率场景**：当算子CPU利用率超过100%（如800%表示需要8核），`numCpus`会相应设置为8.0。用户指定了机型时在`remarks`中提示"建议有条件时升级至≥X核机型";用户未指定机型时系统已在 Step 3.5 中自动升级了 `cpuCoresPerNode`（取内存需求和CPU需求中较大的值），不会再额外提示
11. **机型规格校验与自动升级**：在计算资源分配之前，系统会同时检测两个维度：(1) CPU 算子的峰值内存是否超过整机可用内存；(2) CPU 算子的 numCpus 是否超过当前机型核数（如多核并行算子需要9核但机型只有8核）。两个维度取较大值来决定是否需要升级：
    - **场景A-已有集群（同时指定了 `memoryPerCore` 和 `cpuCoresPerNode`）**：内存超限 → **直接返回错误**（INVALID_ARGUMENT），错误信息列出所有超限算子的节点ID、算子名称、峰值内存、需要的最小机型规格。CPU核数超限 → **不报错**，仅在 remarks 中提示（算子仍能运行，只是性能受限）
    - **场景A-无集群（用户未指定机型）**：内存超限或CPU核数超限 → **自动升级 `cpuCoresPerNode`**（取两个维度中较大的值，如从8核升到16核、24核、32核等，保持配比不变）以满足最苛刻的算子需求，不报错。升级后的机型规格体现在 `cpuNodeSpec` 中，`remarks` 中提示"因部分算子资源需求超过默认机型规格，机型已自动从默认X核YG升级至X'核Y'G（保持1:N内存配比不变）"，其中配比N为用户实际使用的配比值（用户传了 `memoryPerCore` 则用用户值，否则用默认4）
    - **场景B（能跑但存在资源浪费）**：算子峰值内存较大，虽然不超过整机可用内存（不会OOM），但因内存限制，每台机器能同时运行的该算子数量少于CPU理论可支持的数量 → 正常返回配置方案，在汇总 remarks 中标记为【注意】，提示"算子[X]峰值内存较大，每台最多运行Y个（受内存限制），而按CPU理论可运行Z个，存在CPU资源浪费，当前使用1:N配比，不影响正常运行"
12. **机器台数由内存决定**：当`recommendedCpuNodes`由内存（而非CPU核数）决定时（即`nodesByMemory > nodesByCpu`），汇总`remarks`中会提示"CPU节点数由内存决定（按内存需X台 > 按核数需Y台）"。对于已有集群且配比≠1:4的情况，如果模拟1:4配比能QPS提升则建议调整；对于未指定机型或配比已等于1:4的情况，仅说明现状不给额外建议
13. **资源参数必填规则**：GPU场景（DAG中包含GPU算子）必须传 `availableGpuCardsByType`，且必须包含DAG中所有GPU算子对应卡型的可用卡数；CPU场景（DAG中包含CPU算子）必须传 `availableCpuCores`；混合场景两者都必须传。缺少必要资源参数时返回 `INVALID_ARGUMENT` 错误
14. **资源优化建议（瓶颈分析）**：核心目标是在有限的CPU、GPU资源里将整个管线DAG的QPS尽可能提高，然后给出瓶颈维度的建议。系统对GPU、CPU核数、内存三维资源进行瓶颈分析，通过比较各维度的**利用率**（推荐量/可用量）来识别瓶颈——利用率越高说明该维度资源被充分利用，利用率最高的维度就是瓶颈。当两个维度利用率差距超过20%时（如GPU利用率90%但CPU利用率50%），会在`remarks`中指出"GPU是当前瓶颈，若需进一步提升管线QPS，需要增加GPU资源"。**同时会给出富余资源的具体浪费量**，例如"GPU是当前瓶颈(利用率100%，已接近打满)，CPU资源富余(利用率7%，可用10000核仅需704核，9296核闲置)"，让用户清楚知道在当前瓶颈约束下有多少资源是浪费的。当CPU核数是瓶颈、内存富余时，会建议"增加可用CPU核数"并显示内存浪费量。当内存是瓶颈、CPU核数富余时，配比建议与上述"配比建议策略"一致：模拟1:4配比下的管线QPS，仅在QPS能提升时才建议改配比（并说明"1:4配比在底层调度中资源碎片更少"）；否则建议"增加CPU侧可用内存"
15. **DAG拓扑校验**：在计算开始之前，系统会校验DAG拓扑的合法性：DAG不能为空（至少一个节点）、DAG节点数量不能超过100个、DAG中不能包含null元素、节点必填字段不能为空（id、pipPackageName、pipPackageVersion、operatorName、operatorVersion）、nodeId不能重复、dependsOn引用的节点必须存在于当前DAG中、节点不能依赖自身、不能存在循环依赖（使用Kahn算法拓扑排序检测）。校验失败直接返回 `INVALID_ARGUMENT` 错误
    - **`dependsOn` 与资源推荐的关系**：`dependsOn` 用于描述 DAG 拓扑结构（上下游串行关系），系统据此进行拓扑合法性校验（循环依赖检测等）。在**资源推荐计算**中，`dependsOn` 不影响最终的并发度和 `numCpus`/`numGpus` 结果。原因：管线是串行执行的流水线（上游数据流向下游），整体 QPS 受**最慢算子**限制（木桶效应）。无论上下游关系如何排列，算法的目标都是让每个算子达到**相同的吞吐量**（等 QPS 分配），这样才不会出现数据积压或饥饿。因此并发度的计算只取决于各算子的单 worker QPS 和可用资源总量，与拓扑顺序无关
16. **类型一致性校验**：请求中的 `gpuType` 必须与算子在系统中注册的类型一致。GPU算子（数据库 type=GPU）必须传具体的GPU卡型（如 `gpuType=H20`），不能传 `gpuType=CPU`；CPU算子（数据库 type=CPU）必须传 `gpuType=CPU` 或不传（默认CPU），不能传GPU卡型。类型不一致时返回错误
17. **基线QPS有效性**：基线数据的QPS必须大于0，QPS<=0的基线记录视为无效数据，等同于无基线数据处理（报错并提示修正）
18. **GPU卡型合法性**：GPU算子的 `gpuType` 必须是系统支持的GPU卡型（如A100、H800、H20等），传入未知卡型（如拼写错误）将返回错误并列出支持的GPU类型列表
19. **基线数据有效性（统一校验）**：CPU和GPU算子采用统一的异常校验逻辑——所有关键指标必须>0，任一<=0即视为异常基线数据。具体规则：
    - **CPU算子**：`QPS`、`cpuAvgUsage`、`peakMemoryMb` 三个指标任一<=0 → 该条基线被标记为异常
    - **GPU算子**：`QPS`、`gpuAvgUsage`、`peakGramMb` 三个指标任一<=0 → 该条基线被标记为异常
    - **处理方式**：先过滤异常基线（记录日志、remarks提示过滤数量），从有效基线中选取最优。若过滤后无有效基线则报错，错误信息列出每个<=0指标的名称和值
    - **设计依据**：正常压测数据所有指标均>0（压测框架最低上报0.01），0值说明数据采集异常或压测未正常完成
20. **卡型名称大小写不敏感**：`availableGpuCardsByType` 的 key 和 DAG 节点的 `gpuType` 均不区分大小写（如 "h20" 和 "H20" 等效）。系统内部统一转为大写处理
21. **参数校验**：所有可选参数传入不合法的值时，系统会直接返回 `INVALID_ARGUMENT` 错误，不会静默使用默认值。不传参数时使用默认值。具体校验规则：
    - `availableGpuCardsByType`：传入时每个卡型的值必须 ≥ 1（通过 all.yaml `minimum: 1` 约束 + 代码层兜底校验，因Map值约束无法通过Wedata手写注解覆盖）。Map 中的 key 和 value 不能为 null，传入 null 时直接返回 `INVALID_ARGUMENT` 错误
    - `availableCpuCores`：传入时必须 ≥ 1（通过 all.yaml `minimum: 1` 约束 + Wedata `@Min(1)` 注解）
    - `availableMemoryMb`：传入时必须 > 0（通过 all.yaml `exclusiveMinimum` 约束 + Wedata `@DecimalMin` 注解）
    - `memoryPerCore`：传入时必须 > 0（通过 all.yaml `exclusiveMinimum` 约束 + Wedata `@DecimalMin` 注解），支持小数（如2.5表示1:2.5配比）
    - `memoryUsageRatio`：传入时必须在 (0, 1.0] 范围内（通过 all.yaml `exclusiveMinimum` + `maximum` 约束 + Wedata `@DecimalMin` + `@DecimalMax` 注解）
    - `gpuPackingThreshold`：传入时必须在 (0, 1.0] 范围内（通过 all.yaml `exclusiveMinimum` + `maximum` 约束 + Wedata `@DecimalMin` + `@DecimalMax` 注解）
    - `cpuCoresPerNode`：传入时必须 ≥ 1（通过 all.yaml `minimum: 1` 约束 + Wedata `@Min(1)` 注解）
