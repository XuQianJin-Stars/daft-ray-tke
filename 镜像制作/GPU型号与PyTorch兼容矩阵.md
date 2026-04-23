# GPU 型号与 PyTorch 兼容矩阵

> 适用场景：`daft-ray-tke` 项目在腾讯云 TKE 上构建 Ray + PyTorch GPU 镜像时，选择与集群 GPU 架构匹配的 PyTorch 版本。
>
> 核心概念：**Compute Capability (CC)** 是 NVIDIA GPU 的计算能力版本号。PyTorch 官方二进制包只会为特定的 CC 列表预编译 CUDA kernel，**GPU 的 CC 必须落在 PyTorch 编译支持的范围内，matmul/conv 等 CUDA kernel 才能正常运行**。
>
> **约束**：本项目保留 **CUDA 12.8（cu128）** 作为基础镜像的 CUDA 版本。

---

## 1. 本项目当前集群 GPU：Tesla V100

| 项目 | 值 |
| --- | --- |
| 型号 | Tesla V100-SXM2-32GB |
| 架构 | Volta |
| Compute Capability | **7.0** (sm_70) |
| 显存 | 32 GB HBM2 |
| 当前集群 Worker IP 示例 | `10.0.0.88` |

### 1.1 已知踩坑

在当前镜像 `ccr.ccs.tencentyun.com/kube-ray/ray:2.53.0-py312-cu128-torch2.11.0-daft0.7.9` 上运行 PyTorch 任务时会出现：

```
UserWarning: Found GPU0 Tesla V100-SXM2-32GB which is of compute capability (CC) 7.0.
The following list shows the CCs this version of PyTorch was built for and the hardware CCs it supports:
- 7.5 which supports hardware CC >=7.5,<8.0
- 8.0 which supports hardware CC >=8.0,<9.0 except {8.7}
- 8.6 which supports hardware CC >=8.6,<9.0 except {8.7}
- 9.0 which supports hardware CC >=9.0,<10.0
- 10.0 which supports hardware CC >=10.0,<11.0 except {10.1}
- 12.0 which supports hardware CC >=12.0,<13.0
Please follow the instructions at https://pytorch.org/get-started/locally/ to install a PyTorch release that supports one of these CUDA versions: 12.6, 12.8
```

**根因**：PyTorch **2.11.0 的 cu128 wheel 已移除 Volta (sm_70) kernel**（见 [PyTorch 官方公告 2026-01-15](https://dev-discuss.pytorch.org/)），V100 上只能导入 torch 但执行 CUDA kernel 时报 `CUDA error: no kernel image is available for execution on the device`。

---

## 2. 保留 cu128 前提下，V100 支持的 PyTorch 版本

### 2.1 PyTorch cu128 wheel 的 Volta (sm_70) 支持演进（官方）

来源：[PyTorch dev-discuss 公告](https://dev-discuss.pytorch.org/t/cuda-toolkit-version-and-architecture-support-update-maxwell-and-pascal-architecture-support-removed-in-cuda-12-8-and-12-9-builds/3128)（2025-07-14）及后续 [Dropping Volta support from CUDA-12.8 binaries for release 2.11](https://dev-discuss.pytorch.org/)（2026-01-15）。

| PyTorch 版本 | cu128 wheel 对 V100 (sm_70) | 备注 |
| --- | --- | --- |
| 2.7.0 / 2.7.1 | ⚠️ 标记 deprecated，实际 **已移除** | 当时 Volta 被 NVIDIA 声明为 deprecated |
| **2.8.0** | ✅ **重新引入** sm_70 支持 | 官方听取社区反馈后恢复 |
| **2.9.0 / 2.9.1** | ✅ 支持 | 同 2.8 策略，继续保留 Volta |
| **2.10.0** | ✅ 支持 | cu128 wheel 中 V100 最后一个受支持版本 |
| 2.11.0+ | ❌ **再次移除** | 2026-01 官方决定仅在后续版本的 cu126 中保留 Volta |

> 同时被公告影响的还有：Maxwell (sm_50/52)、Pascal (sm_60/61) 在 cu128 / cu129 wheel 中从 PyTorch 2.8 起被彻底移除，不再恢复。

### 2.2 保留 cu128 的可用版本

**PyTorch 2.8.0 ～ 2.10.0 的 cu128 wheel 都支持 V100。**

| 维度 | 推荐值 | 备注 |
| --- | --- | --- |
| PyTorch | **`2.10.0`** | cu128 下**最后一个**支持 V100 的版本，生态最新 |
| torchvision | `0.25.0` | 与 torch 2.10.0 对应（跟随官方同步发布） |
| torchaudio | `2.10.0` | 与 torch 2.10.0 对应 |
| CUDA wheel | `cu128` | 保留项目既定 CUDA 12.8 |
| 驱动最低要求 | NVIDIA Driver ≥ 525.60 | CUDA 12.8 runtime 要求（向后兼容，建议 ≥ 550） |

> 若需要更稳定、已大规模生产验证的版本，选 **`2.8.0+cu128`**；需要较新特性（如 `torch.compile` 改进、新算子）选 `2.9.1+cu128` 或 `2.10.0+cu128`。

**安装命令**（替换 `镜像制作/gpu镜像.txt` 中第 24 行的 torch 安装）：

```bash
 pip install torch==2.10.0 torchvision==0.25.0 torchaudio==2.10.0 \
     --index-url https://download.pytorch.org/whl/cu128
```

**验证 V100 是否被识别且 kernel 可正常运行**：

```bash
 python - <<'PY'
 import torch
 print("torch:", torch.__version__)
 print("cuda runtime:", torch.version.cuda)
 print("is_available:", torch.cuda.is_available())
 print("device:", torch.cuda.get_device_name(0))
 print("capability:", torch.cuda.get_device_capability(0))
 print("arch_list:", torch.cuda.get_arch_list())
 # 实际 kernel 运行测试 —— 如果 sm_70 未编译，这一步会抛 CUDA error
 a = torch.randn(1024, 1024, device="cuda")
 b = torch.randn(1024, 1024, device="cuda")
 (a @ b).sum().item()
 torch.cuda.synchronize()
 print("matmul OK")
 PY
```

`arch_list` 输出中**必须包含 `sm_70`**（或 `compute_70`），且 `matmul OK` 正常打印才算通过。

### 2.3 如果业务必须使用 PyTorch ≥ 2.11 又要跑 V100

`pip` 下的官方 cu128 wheel 已无 sm_70 kernel，只能三选一：

1. **切 cu126 wheel**（2.11+ 的 cu126 仍保留 Volta）—— 与当前项目 "保留 cu128" 的硬约束冲突
2. **源码重编 cu128**：设置 `TORCH_CUDA_ARCH_LIST="7.0;8.0;8.6;8.9;9.0+PTX"` 后从 `github.com/pytorch/pytorch` 本地 build（耗时 1~2h）
3. **使用社区重编 wheel**：如 [`cg8-5712/pytorch-cuda`](https://github.com/cg8-5712/pytorch-cuda)（非官方，生产慎用）

本项目建议先 **锁定 2.10.0+cu128**，后续如需升级到 2.11+ 再重新评估 GPU 硬件替换。

---

## 3. 候选替代 GPU：Tesla T4（腾讯云 GN7 实例）

### 3.1 规格

| 项目 | 值 |
| --- | --- |
| 型号 | NVIDIA Tesla T4 |
| 架构 | Turing |
| Compute Capability | **7.5** (sm_75) |
| 显存 | 16 GB GDDR6 |
| FP32 算力 | 8.1 TFLOPS |
| FP16 (Tensor Core) | 65 TFLOPS |
| 腾讯云实例族 | GN7 / GN7vw |
| 典型规格 | `GN7.5XLARGE80`（20 核 vCPU / 80 GB 内存 / 1× T4）|

### 3.2 cu128 + PyTorch 兼容性

| PyTorch 版本 | cu128 wheel 对 T4 (sm_75) | 备注 |
| --- | --- | --- |
| 2.7.x ～ 2.10.x | ✅ | Turing 始终在 arch_list 首位 |
| **2.11.0** | ✅ | 官方仅移除 sm_70（Volta），sm_75 不受影响 |
| 后续版本 | ✅ | Turing 是目前官方支持的**最低 CC**，短期不会被移除 |

**T4 与当前镜像 `torch==2.11.0+cu128` 完全兼容，不需要任何修改**。

### 3.3 验证命令

```bash
 python - <<'PY'
 import torch
 print("device:", torch.cuda.get_device_name(0))        # 期望: Tesla T4
 print("capability:", torch.cuda.get_device_capability(0))  # 期望: (7, 5)
 print("arch_list:", torch.cuda.get_arch_list())         # 期望包含 'sm_75'
 a = torch.randn(1024, 1024, device="cuda")
 (a @ a).sum().item(); torch.cuda.synchronize()
 print("matmul OK")
 PY
```

T4 上运行**不会**出现 `Found GPU0 ... which is of compute capability (CC) 7.0` 的 UserWarning，也不会有 `no kernel image is available` 错误。

### 3.4 相对 V100 的差异（选型参考）

| 维度 | V100-SXM2-32GB | T4 | 影响 |
| --- | --- | --- | --- |
| 显存 | 32 GB HBM2 | **16 GB GDDR6** | 大模型 / 大 batch 需要调小 |
| FP32 | 15.7 TFLOPS | 8.1 TFLOPS | 训练场景约 V100 的 50% |
| FP16 Tensor Core | 125 TFLOPS | 65 TFLOPS | 推理 / 混合精度训练够用 |
| NVLink | ✅ 300 GB/s | ❌ | 多卡训练带宽低（单卡场景无影响）|
| PyTorch 生态支持 | 收缩中（仅 2.8～2.10 cu128）| **长期支持** | T4 无需纠结版本 |

对 **Daft + Ray 数据处理 / 推理 / 小规模训练**场景，T4 是开箱即用的最佳选择。

---

## 4. 主流 GPU 型号的 CC 速查表

| 型号 | 架构 | CC (sm) | 兼容 PyTorch 最新版 + cu128 | 备注 |
| --- | --- | --- | --- | --- |
| Tesla P4 / P40 | Pascal | 6.1 | ❌ | cu128 自 2.8 起移除 sm_60/61 |
| Tesla P100 | Pascal | 6.0 | ❌ | 同上 |
| **Tesla V100** | **Volta** | **7.0** | **⚠️ 仅 2.8 ～ 2.10 的 cu128 支持** | **本项目当前 GPU** |
| **Tesla T4** | **Turing** | **7.5** | **✅ 所有版本包括 2.11** | **本项目候选替代（GN7 实例）** |
| Quadro RTX 6000 / 8000 | Turing | 7.5 | ✅ | |
| A10 / A10G | Ampere | 8.6 | ✅ | |
| A30 | Ampere | 8.0 | ✅ | |
| A100 | Ampere | 8.0 | ✅ | |
| A40 | Ampere | 8.6 | ✅ | |
| RTX 3090 / 3080 / 3070 | Ampere | 8.6 | ✅ | |
| L4 | Ada Lovelace | 8.9 | ✅ | |
| L20 / L40 / L40S | Ada Lovelace | 8.9 | ✅ | |
| RTX 4090 / 4080 | Ada Lovelace | 8.9 | ✅ | |
| H20 | Hopper | 9.0 | ✅ | |
| H100 / H800 | Hopper | 9.0 | ✅ | |
| B100 / B200 | Blackwell | 10.0 | ✅ | 需要 cu128 及以上 |

---

## 5. 本项目镜像选型建议

### 5.1 方案 A：保留 V100 + cu128（需降 PyTorch 版本）

**镜像 tag**：`ccr.ccs.tencentyun.com/kube-ray/ray:2.53.0-py312-cu128-torch2.10.0-daft0.7.9`

- 基础镜像：`rayproject/ray:2.53.0-py312-cu128`（沿用）
- PyTorch：`torch==2.10.0 torchvision==0.25.0 torchaudio==2.10.0` + `--index-url https://download.pytorch.org/whl/cu128`
- Daft：`daft[ray]==0.7.9`（依赖 `ray<2.54.0`，与 2.53.0 兼容）

### 5.2 方案 B：切换到 T4（GN7 实例）+ cu128（**推荐**，无需改代码）

**镜像 tag**：`ccr.ccs.tencentyun.com/kube-ray/ray:2.53.0-py312-cu128-torch2.11.0-daft0.7.9`（即当前镜像）

- 基础镜像：`rayproject/ray:2.53.0-py312-cu128`
- PyTorch：**保持 `torch==2.11.0+cu128`**，无需降级
- 只需在 `集群yaml/ray-gpu-daft.yaml` 中把 Worker 节点的机型从 V100 改为 `GN7.5XLARGE80`（1× T4）或更高规格
- Daft：`daft[ray]==0.7.9`

> **如何选**：若业务显存需求 >16 GB 或需 V100 的 NVLink 多卡带宽，选方案 A；否则强烈建议方案 B（镜像生态长期受官方维护，不用再追 PyTorch 版本）。

### 5.3 若集群升级到 A10 / L20 / H20 等更新的卡

可直接沿用方案 B 的镜像（`torch==2.11.0+cu128`），PyTorch 最新版对 Ampere 及以上架构均原生支持。

### 5.4 判定当前集群 GPU 型号的命令

```bash
 # 在 Ray worker Pod 中执行
 nvidia-smi --query-gpu=name,compute_cap --format=csv
```

输出示例：
```
 name, compute_cap
 Tesla V100-SXM2-32GB, 7.0
```

---

## 6. 参考链接

- PyTorch 官方公告：[CUDA toolkit version and architecture support update (2025-07-14)](https://dev-discuss.pytorch.org/t/cuda-toolkit-version-and-architecture-support-update-maxwell-and-pascal-architecture-support-removed-in-cuda-12-8-and-12-9-builds/3128)
- PyTorch 官方公告：Dropping Volta support from CUDA-12.8 binaries for release 2.11（2026-01-15）
- PyTorch 历史版本下载：<https://pytorch.org/get-started/previous-versions/>
- PyTorch cu128 wheel 索引：<https://download.pytorch.org/whl/cu128/torch/>
- NVIDIA CUDA GPU 计算能力官方表：<https://developer.nvidia.com/cuda-gpus>
- 社区 V100 重编仓库（非官方）：<https://github.com/cg8-5712/pytorch-cuda>
- 本项目相关文档：
  - `镜像制作/gpu镜像.txt`：GPU 镜像构建步骤
  - `镜像制作/cpu镜像.txt`：CPU 镜像构建步骤
  - `jupyter/pytorch.ipynb`：PyTorch GPU 验证 notebook

---

## 7. 变更日志

| 日期 | 变更 | 记录人 |
| --- | --- | --- |
| 2026-04-23 | 初版，确认 V100 (CC 7.0) 与 PyTorch 2.11 (cu128) 不兼容 | - |
| 2026-04-23 | **修正**：基于 PyTorch 官方 2026-01-15 公告，cu128 在 2.8～2.10 支持 V100，2.11 起移除；推荐保留 cu128 场景使用 `torch==2.10.0+cu128` | - |
| 2026-04-23 | **新增**：第 3 节 Tesla T4 兼容性（GN7 实例，sm_75 全版本 cu128 支持）；第 5 节镜像选型加入"方案 B：T4 + 保留 torch 2.11" | - |
