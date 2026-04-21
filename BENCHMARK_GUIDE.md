# 算子Benchmark测试完整指南

## 快速开始

### 1. 为算子添加测试方法

为算子添加 `sample_data` 和 `sample_specs` 静态方法即可启用 Benchmark 测试。

#### 基础示例（从已有 Dataset 获取测试数据）

这是最常见的场景：测试数据来自管线中已有的 Dataset（如 map_batches 的输出）。

```python
from datalab_base_ops import operator
import pandas as pd

# 假设这是管线中已有的 Dataset（来自上游算子或数据源）
ds_preprocessed = ds_source.map_batches(Preprocessor, batch_size=100)

@operator(name='text_processor', name_zh='文本处理器', op_type="CPU")
class TextProcessor:
    def __call__(self, batch):
        """
        算子主逻辑
        
        batch 格式说明：
        - 默认为 Dict[str, np.ndarray]（无类型注解或 dict 类型注解时）
        - 如需 pd.DataFrame，请添加类型注解：def __call__(self, batch: pd.DataFrame)
        """
        # 默认 batch 是 Dict[str, np.ndarray] 格式，用字典方式访问
        texts = batch['text']  # np.ndarray
        result = dict(batch)
        result['processed'] = np.char.upper(texts.astype(str))
        return result
    
    @staticmethod
    def sample_data(spec_value):
        """
        返回测试数据（Ray Dataset）
        
        Args:
            spec_value: 数据规格值，由 sample_specs 定义
        
        Returns:
            Ray Dataset 对象
            
        说明：
            框架会自动调用 limit() 和 materialize()，
            所以这里可以直接返回原始 Dataset，无需手动处理。
        """
        # 直接返回已有的 Dataset 即可
        return ds_preprocessed
    
    @staticmethod
    def sample_specs() -> tuple:
        """
        定义测试规格
        
        Returns:
            (spec_map, batch_sizes) 元组
        """
        spec_map = {
            '短文本(1-20字符)': (1, 20),
            '中文本(20-100字符)': (20, 100),
            '长文本(100-500字符)': (100, 500),
        }
        batch_sizes = [1, 5, 10, 20]
        return spec_map, batch_sizes
```

### Batch 格式说明

Benchmark 框架会根据 `__call__` 方法的参数类型注解自动选择 batch 格式：

| `__call__` 定义 | 推断的格式 | batch 类型 |
|----------------|-----------|-----------|
| `def __call__(self, batch):` | `"numpy"` | `Dict[str, np.ndarray]` |
| `def __call__(self, batch: dict):` | `"numpy"` | `Dict[str, np.ndarray]` |
| `def __call__(self, batch: Dict[str, np.ndarray]):` | `"numpy"` | `Dict[str, np.ndarray]` |
| `def __call__(self, batch: pd.DataFrame):` | `"pandas"` | `pd.DataFrame` |

**大多数情况下无需添加类型注解**，默认的 `Dict[str, np.ndarray]` 格式适用于绝大多数场景：

```python
def __call__(self, batch):
    # batch 是 Dict[str, np.ndarray]，用字典方式访问
    texts = batch["text"]        # np.ndarray
    ids = batch["id"]            # np.ndarray
    
    result = dict(batch)         # 复制为新的 dict
    result["output"] = ...
    return result
```

如果算子需要 pandas DataFrame，添加类型注解即可：

```python
def __call__(self, batch: pd.DataFrame):
    # batch 是 pd.DataFrame
    result = batch.copy()
    result['processed'] = result['text'].str.upper()
    return result
```

#### 从数据源读取测试数据

```python
@staticmethod
def sample_data(spec_value):
    """从 HDFS/Iceberg/S3 等数据源读取测试数据"""
    import ray
    
    # 从 HDFS 读取
    return ray.data.read_parquet(f"hdfs://data/samples/{spec_value}/")
    
    # 从 Iceberg 读取
    # return ray.data.read_iceberg(table_identifier="db.table", ...)
    
    # 从 S3 读取
    # return ray.data.read_parquet("s3://bucket/path/")
```

#### 从内存数据创建测试数据（小数据量场景）

```python
@staticmethod
def sample_data(spec_value):
    """从内存数据创建 Dataset（适用于小数据量测试）"""
    import ray
    import pandas as pd
    import random
    import string
    
    min_len, max_len = spec_value
    # 创建足够多的测试数据，框架会自动 limit 到需要的数量
    data = []
    for i in range(10000):  # 创建足够多的数据
        text_len = random.randint(min_len, max_len)
        text = ''.join(random.choices(string.ascii_letters, k=text_len))
        data.append({'id': str(i), 'text': text})
    
    return ray.data.from_pandas(pd.DataFrame(data))
```

#### 多模态场景示例（自定义spec_value类型）

对于多模态算子，spec_value可以使用字典来定义多维度参数：

```python
@operator(name='multimodal_processor', name_zh='多模态处理器', op_type="GPU")
class MultimodalProcessor:
    """多模态算子示例：处理文本+图像+音频"""
    
    def __call__(self, batch: pd.DataFrame) -> pd.DataFrame:
        # 多模态处理逻辑
        return batch.copy()
    
    @staticmethod
    def sample_data(spec_value):
        """
        根据自定义的spec_value生成多模态测试数据（返回 Ray Dataset）
        
        Args:
            spec_value: 字典格式，包含多维度参数
                       {'text_len': (10, 100), 'image_size': 256, 'audio_duration': 5}
        
        Returns:
            Ray Dataset 对象
        """
        import random
        import ray
        import pandas as pd
        
        # 从spec_value字典中提取各维度参数
        text_len_range = spec_value.get('text_len', (10, 50))
        image_size = spec_value.get('image_size', 128)
        audio_duration = spec_value.get('audio_duration', 0)
        
        # 创建足够多的测试数据，框架会自动 limit
        data = []
        for i in range(10000):
            text_len = random.randint(text_len_range[0], text_len_range[1])
            data.append({
                'id': str(i),
                'text': 'x' * text_len,
                'image_width': image_size,
                'image_height': image_size,
                'audio_duration': audio_duration,
            })
        
        return ray.data.from_pandas(pd.DataFrame(data))
    
    @staticmethod
    def sample_specs() -> tuple:
        """
        定义多模态测试规格（使用字典格式）
        """
        spec_map = {
            '轻量级-纯文本': {
                'text_len': (10, 50),
                'image_size': 64,
                'audio_duration': 0,
            },
            '标准级-图文': {
                'text_len': (50, 200),
                'image_size': 256,
                'audio_duration': 0,
            },
            '完整级-图文音频': {
                'text_len': (100, 500),
                'image_size': 512,
                'audio_duration': 10,
            },
        }
        batch_sizes = [1, 5, 10, 20]
        return spec_map, batch_sizes
```

### 2. 运行测试

```python
# 本地模式
results = TextProcessor.run_benchmark(
    warmup=True,
    test_rounds=3,
    mode='local',
    sample_count=1000  # 测试数据条数
)

# Ray模式（使用ActorPool并发加速）
import ray
ray.init()

results = TextProcessor.run_benchmark(
    warmup=True,
    test_rounds=3,
    mode='ray',
    ray_options={'num_cpus': 0, 'num_gpus': 1},
    concurrency=4,      # 4个并发Actor
    sample_count=1000
)

ray.shutdown()
```

## 核心概念

### 压测系统架构（重要）

框架采用 **Driver-Worker 分层架构**，通过 Ray Dataset 惰性加载机制避免内存溢出（OOM）：

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    Driver 节点                                           │
├─────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                         │
│  ① sample_data(spec, 1000) 被调用                                                       │
│                    ↓                                                                    │
│  ② 返回 Ray Dataset（只是元数据引用，几 KB）                                              │
│                    ↓                                                                    │
│  ③ 检测到 Dataset 类型，不调用 ray.put                                                   │
│                    ↓                                                                    │
│  ④ 内存预检查（采样 5 条，每次 1 条，取中位数估算，倒序检查，最大能过则全部能过）                     │
│     - batch_size=100: 预估 5GB > 阈值 → 跳过 ⚠️                                          │
│     - batch_size=20:  预估 1GB   ✓                                                      │
│     - batch_size=10:  预估 500MB ✓                                                      │
│     - batch_size=1:   预估 50MB  ✓                                                      │
│                    ↓                                                                    │
│  ⑤ 直接传递 Dataset 引用给 Workers（不复制数据）                                          │
│                                                                                         │
│  ✅ Driver 内存占用: 几 MB                                                               │
│                                                                                         │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                         ↓
                                    （传递引用）
                                         ↓
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    Worker 节点                                           │
├─────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                         │
│  ① 收到 Dataset 引用（不是实际数据）                                                      │
│                    ↓                                                                    │
│  ② 开始按 batch_size 迭代拉取数据:                                                       │
│                                                                                         │
│     for batch in dataset.iter_batches(batch_size=10):                                   │
│        ┌─────────────────────────────────────────────────────────────────────────┐      │
│        │ 从存储拉取 10 条数据 (500MB)           │← 只占这么多内存                 │      │
│        │              ↓                        │                                 │      │
│        │ operator(batch)  # 处理这 10 条       │                                 │      │
│        │              ↓                        │                                 │      │
│        │ 释放内存, 拉取下一个 batch             │                                 │      │
│        └─────────────────────────────────────────────────────────────────────────┘      │
│        重复 100 次 (100 × 10 = 1000 条)                                                 │
│                    ↓                                                                    │
│  ③ 返回结果: duration, num_batches=100                                                  │
│                                                                                         │
│  QPS = 1000 / duration   ← 计算方式完全一样！                                            │
│                                                                                         │
│  ✅ Worker 内存占用: 只需容纳 1 个 batch（如 500MB）                                       │
│                                                                                         │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

#### 为什么这样设计？

| 设计要点 | 说明 | 好处 |
|---------|------|------|
| **惰性加载** | Worker 通过 `iter_batches` 按需拉取数据 | 避免 Worker OOM，支持大数据量测试 |
| **引用传递** | Driver 只传递 Dataset 引用，不复制数据 | 避免 Driver OOM，减少内存占用 |
| **内存预检查** | 采样估算各 batch_size 内存占用 | 自动跳过可能 OOM 的 batch_size |
| **物化控制** | 调用 `materialize()` 缓存数据 | 多轮测试不重复计算，保证数据一致性 |

#### 数据流完整流程

```
                    Driver 端                                    Worker 端
                       │                                            │
    ┌──────────────────┼────────────────────┐                       │
    │ sample_data()    │                    │                       │
    │ 返回 Dataset     │                    │                       │
    │ (仅元数据引用)   │                    │                       │
    └──────────────────┼────────────────────┘                       │
                       │                                            │
    ┌──────────────────┼────────────────────┐                       │
    │ limit(1000)      │                    │                       │
    │ (惰性操作)       │                    │                       │
    └──────────────────┼────────────────────┘                       │
                       │                                            │
    ┌──────────────────┼────────────────────┐                       │
    │ materialize()    │                    │                       │
    │ (数据存入Object  │                    │                       │
    │  Store,Driver不  │                    │                       │
    │  加载到内存)     │                    │                       │
    └──────────────────┼────────────────────┘                       │
                       │                                            │
    ┌──────────────────┼────────────────────┐                       │
    │ 内存预检查       │                    │                       │
    │ (采样5条估算)    │                    │                       │
    └──────────────────┼────────────────────┘                       │
                       │                                            │
                       │   ═══════════════════════════════════════> │
                       │   传递 Dataset 引用                        │
                       │   (不是数据本身)                           │
                       │                                            │
                       │                     ┌──────────────────────┼──────────────┐
                       │                     │ iter_batches()       │              │
                       │                     │ 逐批从Object Store   │              │
                       │                     │ 拉取数据             │              │
                       │                     └──────────────────────┼──────────────┘
                       │                                            │
                       │                     ┌──────────────────────┼──────────────┐
                       │                     │ 处理每个batch        │              │
                       │                     │ 释放内存             │              │
                       │                     │ 拉取下一个batch      │              │
                       │                     └──────────────────────┼──────────────┘
                       │                                            │
                       │   <═══════════════════════════════════════ │
                       │   返回: duration, num_batches              │
                       │                                            │
```

### 测试原理（重要）

**固定数据集测试，公平对比不同batch_size**：

```
测试原理说明：

[原始数据] 1000条数据（固定数量）
    ↓
[batch_size=1]   → 分成1000个batch，每batch 1条  → 测试总耗时 → QPS
[batch_size=10]  → 分成100个batch，每batch 10条  → 测试总耗时 → QPS
[batch_size=100] → 分成10个batch，每batch 100条  → 测试总耗时 → QPS
[batch_size=200] → 分成5个batch，每batch 200条   → 测试总耗时 → QPS

QPS计算方式：
- QPS = 总样本数 / 平均总耗时
- 例如：1000条数据，总耗时10秒，QPS = 100条/秒

这样设计的好处：
1. 公平对比：所有batch_size测试相同数量的数据
2. 真实反映：QPS反映的是实际吞吐量
3. 找最优配置：哪个batch_size的QPS最高，就是最优配置
```

### Batch 数据格式（Benchmark 场景）

在 Benchmark 测试中，batch 格式由框架通过 `iter_batches` 获取，**仅支持以下两种格式**：

| 格式 | 说明 | 如何触发 |
|-----|------|---------|
| `Dict[str, np.ndarray]` | 默认格式，适合大多数场景 | 无类型注解或 dict 类型注解 |
| `pd.DataFrame` | pandas 格式 | `__call__` 参数类型注解为 `pd.DataFrame` |

> **注意**：`list/tuple` 不是 `iter_batches` 支持的输出格式。如需此格式，请在算子 `__call__` 内部自行转换。

```python
# Dict 格式示例（默认，无需类型注解）
def __call__(self, batch):
    images = batch["image_data"]      # np.ndarray
    texts = batch["text"]             # np.ndarray
    results = [self.process(img, txt) for img, txt in zip(images, texts)]
    output = dict(batch)
    output["result"] = np.array(results)
    return output

# DataFrame 格式示例（需要类型注解）
def __call__(self, batch: pd.DataFrame):
    return batch.assign(result=batch['text'].str.upper())

# 如需 list 格式，自行转换
def __call__(self, batch):
    # batch 是 Dict[str, np.ndarray]，转换为 list of dicts
    batch_size = len(batch["id"])
    items = [
        {key: batch[key][i] for key in batch}
        for i in range(batch_size)
    ]
    # 现在 items 是 list 格式
    for item in items:
        self.process_single(item)
    return batch
```

### sample_data 方法

`sample_data` 是一个静态方法，用于提供 Benchmark 测试所需的数据。

#### 方法签名

```python
@staticmethod
def sample_data(spec_value):
    """
    返回测试数据
    
    Args:
        spec_value: 数据规格值，由 sample_specs() 中的 spec_map 定义
    
    Returns:
        Ray Dataset 对象（框架会自动 limit 和 materialize）
    """
    return ray.data.read_parquet(f"hdfs://path/to/{spec_value}/")
```

#### 支持的数据源

| 数据源 | 示例 |
|-------|------|
| **已有 Dataset** | `return ds_preprocessed` |
| **HDFS/S3** | `ray.data.read_parquet("hdfs://...")` |
| **Iceberg/Delta** | `ray.data.read_iceberg(...)` |
| **SQL/MongoDB** | `ray.data.read_sql(...)` |
| **内存数据** | `ray.data.from_pandas(df)` |

#### 常见用法

```python
# 1. 直接返回管线中已有的 Dataset（最常见）
def sample_data(spec_value):
    return ds_from_map_batches  # 上游 map_batches 的输出

# 2. 从数据湖读取
def sample_data(spec_value):
    return ray.data.read_iceberg(table_identifier="db.test_samples")

# 3. 从内存构造
def sample_data(spec_value):
    data = [{'text': f'sample_{i}'} for i in range(10000)]  # 创建足够多
    return ray.data.from_items(data)  # 框架会自动 limit
```

#### 框架自动优化

无论 `sample_data` 返回什么样的 Dataset，框架都会自动处理：

1. **`limit(sample_count)`**：只取需要的数据量（sample_count 由 `run_benchmark` 参数指定）
2. **`materialize()`**：避免多轮测试时重复计算

```
处理流程：
用户返回 Dataset → limit(sample_count) → materialize() → 按 batch 迭代
```

#### 计时准确性保证

```python
# 每个 batch 单独计时，只统计算子执行时间
total_operator_duration = 0
for batch in dataset.iter_batches(batch_size):
    # ↓ 数据拉取时间不计入
    start = time.time()
    operator(batch)  # ← 只统计这部分
    end = time.time()
    # ↑ 数据拉取时间不计入
    total_operator_duration += (end - start)

QPS = sample_count / total_operator_duration  # 准确的 QPS
```

#### 内存预检查

框架会根据算子类型决定是否执行内存预检查：

| 算子类型 | 是否预检查 | 原因 |
|---------|-----------|------|
| **CPU 算子** | ✅ 执行 | 内存占用 ≈ 数据大小 × batch_size，可静态估算 |
| **GPU 算子** | ❌ 跳过 | 显存占用由模型权重和中间激活值决定，难以静态估算 |

**CPU 算子预检查策略**：
```
1. 只采样一次：从 Dataset 分散采样（最多 5 条，数据量少时自动适应）
2. 倒序快速检查：先检查最大的 batch_size
   - 最大的能过 → 所有都能过，直接跳过剩余检查
   - 最大的不能过 → 逐个找临界点
3. 简单乘法：预估 batch 内存 = 单条中位数 × batch_size
4. 与 Worker 可用内存的 80% 比较，超限则跳过
```

**配置选项**：
```bash
# 内存使用比例（默认 80%）
# 例如 Worker 有 100GB 内存，阈值 = 100GB × 0.8 = 80GB
export BENCHMARK_MEMORY_USAGE_RATIO=0.8

# 如果无法自动获取 Worker 内存，使用此默认值（MB）
export BENCHMARK_MAX_BATCH_MEMORY_MB=10240
```

**环境变量汇总**：

| 环境变量 | 默认值 | 说明 |
|---------|--------|------|
| `RAY_ACTOR_TIMEOUT` | `3600` | Ray 模式下任务超时时间（秒），详见[超时配置](#超时配置) |
| `BENCHMARK_MEMORY_USAGE_RATIO` | `0.8` | 内存使用比例阈值（0-1），用于内存预检查 |
| `BENCHMARK_MAX_BATCH_MEMORY_MB` | `10240` | 无法获取 Worker 内存时的默认阈值（MB） |
| `SKIP_MONITORING_WAIT` | 未设置 | 设置为 `1` 时跳过监控数据等待（测试环境加速） |

### 数据规格（Spec）

**spec_value支持任意类型，用户自定义！**

```python
# 示例1：元组格式（适用于简单范围场景）
spec_map = {
    '短文本': (1, 20),      # 1-20字符
    '中文本': (20, 100),    # 20-100字符
    '长文本': (100, 500),   # 100-500字符
}

# 示例2：字典格式（适用于多模态/多维度场景）
spec_map = {
    '小规格': {'width': 64, 'height': 64, 'channels': 3},
    '大规格': {'width': 512, 'height': 512, 'channels': 3},
}

# 示例3：混合格式（根据业务需求自定义）
spec_map = {
    '文本场景': {'type': 'text', 'length': (10, 100)},
    '图像场景': {'type': 'image', 'size': 256, 'format': 'RGB'},
}
```

### Ray模式并发执行

```
示意图（test_rounds轮测试并发执行，先完成先释放资源）：

假设：concurrency=4, test_rounds=3, batch_sizes=[5, 10, 20]
3轮测试同时并发执行，每轮独立管理自己的4个Actor

时间线 ──────────────────────────────────────────────────────────────────────→

[第1轮] 创建4个Actor → 执行任务(内含预热) ────────────→ 完成，立即销毁4个Actor释放资源
[第2轮] 创建4个Actor → 执行任务(内含预热) ─────→ 完成，立即销毁4个Actor释放资源
[第3轮] 创建4个Actor → 执行任务(内含预热) ─────────────────→ 完成，立即销毁4个Actor释放资源

   ↑                                    ↑              ↑                    ↑
启动所有轮次                          第2轮先完成     第1轮完成           第3轮最后完成
                                      先释放资源     再释放资源          最后释放资源

每轮内部任务执行（并发）：
┌──────────────────────────────────────────────────────────────┐
│ Actor1 执行 Task(bs=5):  [预热(重试3次)] → [测试] → 返回结果   │
│ Actor2 执行 Task(bs=10): [预热(重试3次)] → [测试] → 返回结果   │
│ Actor3 执行 Task(bs=20): [预热(重试3次)] → [测试] → 返回结果   │
│ Actor4 等待下一个任务...                                      │
└──────────────────────────────────────────────────────────────┘

关键特性：
- 先完成先释放：哪轮先执行完毕，就先销毁该轮的Actor
- 预热在任务内部：每个任务独立预热（支持3次重试），不影响其他任务
- 预热不计入QPS：计时只统计测试阶段的耗时

时间节省对比：
- 顺序执行3轮：需要3倍时间
- 并发执行3轮：只需1倍时间（节省66%）

测试轮次越多，节省越明显：
- 2轮并发：节省50%时间
- 3轮并发：节省66%时间
- 5轮并发：节省80%时间
- 10轮并发：节省90%时间
```

**并发策略保证测试独立性**：
- 每轮使用独立的Actor集合（不同轮次不共享Actor）
- 每轮都会预热，确保各轮测试的起始状态一致
- **先完成先释放**：每轮执行完毕后立即销毁该轮的Actor，不等待其他轮次
- 避免vLLM KV缓存、JIT编译等影响结果

### Ray Actor节点独占（自动配置）

为保证benchmark测试结果的准确性，框架支持**自动实现节点独占**。

**什么是节点独占？**
- 每个Actor独占一个Ray节点，避免多个Actor调度到同一节点
- 这样每个Actor的CPU/GPU/内存监控数据是独立准确的
- 避免资源争抢导致的性能波动

**自动独占策略（不指定ray_options时）**：

```python
# 不指定ray_options，框架自动实现节点独占
results = MyOperator.run_benchmark(
    mode='ray',
    concurrency=4,  # 请求4个并发Actor
    # ray_options不指定
)
```

**GPU场景**：按卡独占（每个Actor占用1张GPU卡，`num_gpus=1`），更贴近生产环境

> **为什么GPU采用按卡独占？** 生产环境中算子任务通常是按卡分配的，一台8卡机器可以同时跑8个任务。按卡独占的测试结果更贴近实际生产环境的性能表现。

**CPU场景**：整机独占，自动检测集群节点规格，动态设置`num_cpus=节点核数`

```
集群配置检测示例：

集群: 10台5核机器 + 20台3核机器
请求并发数: 15

自动策略:
1. 先创建10个Actor，num_cpus=5（占用10台5核机器）
2. 再创建5个Actor，num_cpus=3（占用5台3核机器）
3. 共15个Actor，每个独占一个节点

如果请求并发数超过可用节点数:
- 只创建能独占的Actor数量
- 给出警告提示
```

**手动指定ray_options**：

如果用户指定了`ray_options`，框架将直接使用用户配置，不再自动实现独占：

```python
# 用户自己负责配置，框架不保证独占
results = MyOperator.run_benchmark(
    mode='ray',
    concurrency=4,
    ray_options={'num_cpus': 2, 'num_gpus': 0.5},  # 用户自定义配置
)
```

> ⚠️ **注意**：如果手动指定的ray_options不能保证节点独占，可能导致多个Actor调度到同一节点，影响benchmark测试准确性。

## 输出报告

测试完成后会输出详细的性能报告，包含完整的指标信息：

```
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
【算子Benchmark测试汇总报告】
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════

【基本信息】
  算子名称:   text_processor
  算子版本:   1.0.0
  算子类型:   GPU
  测试时间:   2025-01-27 14:30:22

【测试配置】
  测试模式:   ray (并发度=4)
  预热:       是
  测试轮次:   2 (每个batch_size执行2次取平均)
  数据规格:   1个
  测试数据量: 1000条 (所有batch_size使用相同数据集)
  Batch sizes: [1, 10, 50, 100, 200]

【分布式压测】
  并发数:     4（数据分成4份并行处理）
  测试轮次:   2（每个batch_size执行2轮取平均）
  总任务数:   40（5个batch_size × 4分片 × 2轮）
  执行统计:   成功=38, 失败=2 (成功率95.0%)
  监控间隔:   30秒（确保指标准确）
  DEBUG模式:  关闭（设置BENCHMARK_DEBUG=1开启详细日志）

【指标说明】
  batch_size:    每次调用算子时传入的样本数量
  batch数量:     总batch数量 = 总样本数 / batch_size（向上取整），反映完整数据集的处理规模
  总耗时(s):     单个分片处理数据的平均耗时（各分片取平均）
  标准差(s):     各分片耗时的波动程度，反映不同节点间的性能差异
  QPS:           各分片QPS取平均，反映单节点平均性能
  单样本(s):     处理单条样本的平均耗时 = 总耗时 / 分片样本数
  平均CPU(%):    测试期间CPU的平均利用率百分比（各分片取平均）
  峰值内存(MB):  测试期间进程占用内存的最大值（各分片取平均）
  平均GPU(%):    测试期间GPU的平均利用率百分比（各分片取平均，按卡独占模式）
  峰值显存(MB):  测试期间GPU显存占用的最大值（各分片取平均）
  节点数:        成功分片所在的不重复节点数（去重后的机器数）
  分片状态:      成功分片数/总分片数(成功率%)，总分片数=并发数×轮次，★表示QPS最优

─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────
【数据规格: 短文本(1-20字符)】
─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────
batch_size   batch数量  总耗时(s)    标准差(s)    QPS        单样本(s)    平均CPU(%)   峰值内存(MB)   平均GPU(%)   峰值显存(MB)   节点数    分片状态
------------------------------------------------------------------------------------------------------------------------------------------
1            1000       25.0000      0.5000       10.00      0.1000       25.5         4096           45.0         8192           2         8/8(100%)成功
10           100        5.0000       0.2000       50.00      0.0200       35.0         4200           65.0         9000           2         8/8(100%)成功
50           20         2.0000       0.1000       125.00     0.0080       45.0         4500           78.0         10240          1         6/8(75%)部分
100          10         1.2500       0.0800       200.00     0.0050       50.0         4800           85.0         11000          2         8/8(100%)成功  ★
200          5          1.3750       0.1000       181.82     0.0055       48.0         5200           80.0         12000          2         8/8(100%)成功

═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
最优配置汇总
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
数据规格                       最优batch_size  最大QPS      平均CPU(%)   平均GPU(%)   峰值内存(MB)   峰值显存(MB)
----------------------------------------------------------------------------------------------------------------
短文本(1-20字符)               100             200.00       50.0         85.0         4800           11000
--------------------------------------------------------------------------------------------------------------

结论: 在 [短文本(1-20字符)] 规格下，batch_size=100 时QPS最优，达到 200.00

资源配置建议:
  平均GPU利用率: 85.0%
  峰值显存: 11000MB

  理论建议:
    - 如果只看平均GPU利用率，num_gpus=0.85 即可满足需求

  装箱约束提醒:
    - 实际配置时需要考虑显存装箱约束！
    - 当前峰值显存为 11000MB，请对照您的GPU显存上限判断

═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
测试完成
═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
```

### 分布式压测说明

在 Ray 模式下，框架采用**分布式压测**策略：

1. **数据分片**：每个 batch_size 的测试数据被分成 `concurrency` 份
2. **并行执行**：各分片在不同节点上并行执行，充分利用集群资源
3. **结果聚合**：各分片的结果聚合后输出，QPS 取平均值反映单节点性能
4. **更接近生产**：数据分布到多台机器，更贴近实际生产环境

**DEBUG 模式**：设置环境变量 `BENCHMARK_DEBUG=1` 可以开启详细日志，查看每个分片的详细信息。

**开启方式**：
```bash
export BENCHMARK_DEBUG=1
# 或在 Python 中
import os
os.environ["BENCHMARK_DEBUG"] = "1"
```

**DEBUG 模式下的详细报告样例**：

```
分布式压测: 将每个 batch_size 的数据分成 4 份并行处理
测试轮次: 3, 监控间隔: 30秒
================================================================================

  batch_size=1: 将 1000 条数据分成 4 份，每份 250 条
  batch_size=10: 将 1000 条数据分成 4 份，每份 250 条

第 1/3 轮测试（同步屏障模式）

--- batch_size=1: 4 个分片 ---
  提交 4 个分片任务到 4 个 Actor
  Actor0 分配任务 → batch_size=1 分片0
  Actor1 分配任务 → batch_size=1 分片1
  Actor2 分配任务 → batch_size=1 分片2
  Actor3 分配任务 → batch_size=1 分片3
  等待所有分片完成...
  batch_size=1 完成: 成功 4/4 个分片, 预热 4 次, 耗时 12.8s

--- batch_size=10: 4 个分片 ---
  提交 4 个分片任务到 4 个 Actor
  Actor0 分配任务 → batch_size=10 分片0
  Actor1 分配任务 → batch_size=10 分片1
  Actor2 分配任务 → batch_size=10 分片2
  Actor3 分配任务 → batch_size=10 分片3
  等待所有分片完成...
  batch_size=10 完成: 成功 4/4 个分片, 预热 4 次, 耗时 4.2s

第 1 轮完成

================================================================================
聚合分布式压测结果...
================================================================================
  batch_size=1 第1轮: 成功分片=4, 平均QPS=20.15

  【DEBUG】batch_size=1 第1轮 分片详情:
  分片ID   节点信息                   开始时间               结束时间               耗时(s)    样本数   QPS
  -----------------------------------------------------------------------------------------------------------------------
  0        192.168.1.10:8080         2025-01-27 14:30:22    2025-01-27 14:30:34    12.345     250      20.25
  1        192.168.1.11:8080         2025-01-27 14:30:22    2025-01-27 14:30:35    12.567     250      19.89
  2        192.168.1.12:8080         2025-01-27 14:30:22    2025-01-27 14:30:34    12.123     250      20.62
  3        192.168.1.13:8080         2025-01-27 14:30:22    2025-01-27 14:30:35    12.890     250      19.39

  batch_size=10 第1轮: 成功分片=4, 平均QPS=62.50

  【DEBUG】batch_size=10 第1轮 分片详情:
  分片ID   节点信息                   开始时间               结束时间               耗时(s)    样本数   QPS
  -----------------------------------------------------------------------------------------------------------------------
  0        192.168.1.12:8080         2025-01-27 14:31:05    2025-01-27 14:31:09    4.012      250      62.31
  1        192.168.1.10:8080         2025-01-27 14:31:05    2025-01-27 14:31:09    3.998      250      62.53
  2        192.168.1.11:8080         2025-01-27 14:31:05    2025-01-27 14:31:09    4.021      250      62.17
  3        192.168.1.13:8080         2025-01-27 14:31:05    2025-01-27 14:31:09    3.985      250      62.73

第 1 轮完成
...
```

**DEBUG 模式下额外打印的信息**：
- **数据分片信息**：每个 batch_size 分成多少份，每份多少条数据
- **Actor 调度信息**：哪个 Actor 处理哪个分片
- **分片详情表格**：每个分片的节点 IP:端口、开始/结束时间、耗时、样本数、QPS

### 同步屏障调度策略

分布式压测采用**同步屏障（Barrier）调度模式**，保证测试结果的准确性和可复现性：

1. **每个 batch_size 独立执行完整流程**：
   - 创建 Actor 池（分散到所有节点）
   - 并行执行当前 batch_size 的所有分片
   - 等待所有分片完成（同步屏障）
   - 统一销毁所有 Actor
   - 进入下一个 batch_size

2. **节点完整覆盖**：
   - 每个 batch_size 开始时创建全新的 Actor，保证分散到所有可用节点
   - 测试数据来自所有节点，结果更有代表性

3. **环境完全隔离**：
   - 不同 batch_size 之间完全隔离（Actor 全部重建）
   - 避免 vLLM KV缓存等影响结果准确性

4. **结果稳定可复现**：
   - 每次运行行为一致，便于对比分析
   - 调度逻辑简单清晰，易于调试和维护

## 参数配置

### run_benchmark 参数速查表

| 参数 | 类型 | 默认值 | 作用说明 | ⚠️ 配置建议 |
|-----|------|--------|---------|------------|
| **`mode`** | str | `"local"` | 测试模式 | `"local"`=本地单机调试<br>`"ray"`=集群分布式测试 |
| **`concurrency`** | int | `1` | **并发数**<br>CPU算子=独占CPU机器数<br>GPU算子=占用GPU卡数 | 填你想同时使用的资源数<br>⚠️ **会抢占集群资源，配大了影响其他任务运行！**<br>✅ 填大了自动调整到实际可用资源数，不会报错 |
| `test_rounds` | int | `3` | 测试轮次，结果取平均 | 越大结果越稳定，但**出报告时间越长**<br>一般填3即可（Ray模式下若集群资源充足，多轮可并行执行） |
| `sample_count` | int | `1000` | 测试数据总条数 | 所有batch_size共用这批数据<br>太少→结果不稳定；太多→耗时长 |
| `warmup` | bool | `True` | 预热：用少量数据（约10条）<br>提前完成模型加载、JIT编译等 | **强烈建议保持True**<br>关闭后首轮测试会包含加载耗时，结果不准 |
| `save_results` | bool | `False` | 是否保存结果到本地JSON文件 | True时会在当前目录生成<br>`benchmark_算子名_时间戳.json` |
| `init_args` | tuple | `None` | 算子`__init__`方法的位置参数 | 用于算子需要初始化参数的场景<br>如 `init_args=(2,)` |
| `init_kwargs` | dict | `None` | 算子`__init__`方法的关键字参数 | 用于算子需要初始化参数的场景<br>如 `init_kwargs={"prefix": "test"}` |

### 🔑 核心概念：concurrency = 数据分片数 + 资源占用数

> **⚠️ 重要**：`concurrency` 决定了数据如何分片以及占用多少集群资源。

| 算子类型 | concurrency 含义 | 资源占用方式 | 填多大合适 |
|---------|-----------------|---------|-----------|
| **CPU算子** | 数据分片数 = 独占CPU机器数 | 每个Actor独占**整台CPU机器**（全部CPU核+内存） | ≤ CPU机器数 |
| **GPU算子** | 数据分片数 = 占用GPU卡数 | 每个Actor占用**1张GPU卡**（按卡独占） | ≤ 总GPU卡数 |

**分布式压测工作原理**：
1. 每个 batch_size 的数据被分成 `concurrency` 份（分片）
2. 各分片在不同节点/GPU卡上并行执行
3. 结果聚合后输出（QPS取平均，反映单节点性能）
4. 更接近生产环境（数据分布到多台机器）

> **为什么GPU采用按卡独占？** 生产环境中算子任务通常按卡分配，一台8卡机器可以同时跑8个任务。按卡独占的测试结果更贴近实际生产环境的性能表现。

**填大了会怎样？**
- **超过可用资源数** → 自动调整到实际可用资源数，输出警告日志
- **数据量不足以分片** → 实际分片数会自动调整（每个分片至少1条数据）

### 边界情况处理

框架会自动处理各种边界情况，确保测试能够正常进行：

#### 分片数计算公式

```python
actual_shards = min(
    max_parallelism,      # 用户请求的并发数（受集群资源限制）
    total_samples,        # 数据总条数
    max_shards_by_data    # 数据量约束：total_samples // batch_size（每个分片至少 batch_size 条数据）
)
```

#### 典型边界场景

| 场景 | 参数 | 实际分片数 | 说明 |
|-----|------|-----------|------|
| **资源充足** | 数据=1000条, batch_size=10, 节点=10 | 10 | 每个节点处理100条数据（10个batch） |
| **数据不足** | 数据=6条, batch_size=3, 节点=10 | 2 | 6÷3=2，最多分2份，其余8个节点空闲 |
| **极端情况** | 数据=1条, batch_size=1, 节点=3 | 1 | 只有1条数据，只需要1个节点 |
| **资源不足** | 数据=1000条, batch_size=10, 节点=3 | 3 | 节点数是瓶颈，每个节点处理333条数据 |
| **batch_size过大** | 数据=50条, batch_size=100, 节点=10 | 0 | 数据不够一个batch，跳过该batch_size |

#### 详细示例

**场景1：数据量远小于机器数（极少数情况）**

```
你有 10 台机器，但只有 6 条测试数据，batch_size=3

计算过程：
  max_parallelism = 10（集群有10个节点）
  total_samples = 6
  max_shards_by_data = 6 // 3 = 2（每份至少3条，最多分2份）

  actual_shards = min(10, 6, 2) = 2

结果：
  创建 2 个 Actor，每个处理 3 条数据
  另外 8 个节点空闲（合理，因为没有足够数据）
```

**场景2：数据量充足，正常分片**

```
你有 4 台机器，1000 条测试数据，batch_size=10

计算过程：
  max_parallelism = 4
  total_samples = 1000
  max_shards_by_data = 1000 // 10 = 100（最多分100份）

  actual_shards = min(4, 1000, 100) = 4

结果：
  创建 4 个 Actor，每个处理 250 条数据（25个batch）
  所有机器都被利用
```

**场景3：batch_size 比数据量大**

```
你有 4 台机器，50 条测试数据，batch_size=100

计算过程：
  max_parallelism = 4
  total_samples = 50
  max_shards_by_data = 50 // 100 = 0（数据不够一个batch）

  actual_shards = min(4, 50, 0) = 0

结果：
  跳过该 batch_size，不创建 Actor
  日志提示："数据量(50)不足以支持batch_size=100，跳过"
```

#### 设计保证

1. **1:1 匹配**：分片数 = Actor 数，每个分片恰好一个 Actor 处理
2. **不超额创建**：永远不会创建超过实际需要的 Actor
3. **优雅降级**：数据不足时只用部分节点，不会报错
4. **自动跳过**：batch_size 过大导致分片为0时，自动跳过该配置

### 📋 常见场景配置

```python
# 场景1：本地调试（不需要集群）
results = MyOperator.run_benchmark(mode='local')

# 场景2：CPU算子集群测试（假设集群有10台CPU机器）
results = MyOperator.run_benchmark(
    mode='ray',
    concurrency=10,      # 独占10台CPU机器
)

# 场景3：GPU算子集群测试（假设集群有8台GPU机器）
results = MyGpuOperator.run_benchmark(
    mode='ray',
    concurrency=8,       # 独占8台GPU机器
)

# 场景4：不确定集群有多少资源？填大点就行
results = MyOperator.run_benchmark(
    mode='ray',
    concurrency=100,     # 填大了没关系，框架会自动调整到实际可用节点数
)

# 场景5：带初始化参数的算子
# 当算子的 __init__ 方法需要参数时，使用 init_args 和 init_kwargs
results = MyOperatorWithInit.run_benchmark(
    mode='ray',
    concurrency=4,
    init_args=(3,),                    # 传递位置参数给 __init__
    init_kwargs={"prefix": "custom"},  # 传递关键字参数给 __init__
)
```

### 带初始化参数的算子示例

当你的算子需要在 `__init__` 方法中接收参数时，可以使用 `init_args` 和 `init_kwargs` 参数：

```python
@operator(name="processor_with_init", name_zh="带初始化参数的处理器", op_type="CPU")
class ProcessorWithInit:
    """需要初始化参数的算子"""

    def __init__(self, multiplier: int, prefix: str = "result"):
        """
        初始化算子

        Args:
            multiplier: 乘数因子
            prefix: 结果列名前缀
        """
        self.multiplier = multiplier
        self.prefix = prefix

    def __call__(self, batch: pd.DataFrame) -> pd.DataFrame:
        """处理数据"""
        result = batch.copy()
        result[f"{self.prefix}_value"] = result["value"] * self.multiplier
        return result

    @staticmethod
    def sample_data(spec_value):
        """生成测试数据"""
        import ray
        data = [{"id": str(i), "value": i + 1} for i in range(50)]
        return ray.data.from_pandas(pd.DataFrame(data))

    @staticmethod
    def sample_specs() -> tuple:
        """定义测试规格"""
        return {"Default": "default"}, [5, 10]


# 运行 benchmark 时传递初始化参数
results = ProcessorWithInit.run_benchmark(
    mode="local",
    test_rounds=1,
    sample_count=100,
    init_args=(3,),  # multiplier=3
    init_kwargs={"prefix": "custom"},  # prefix="custom"
)
```

> **注意**：`init_args` 和 `init_kwargs` 会在每次创建算子实例时传递给 `__init__` 方法，
> 包括本地模式创建实例和 Ray 模式创建 Actor 时。

---

### 详细说明（可选阅读）

<details>
<summary>📖 点击展开：为什么要独占？concurrency 的工作原理</summary>

#### 为什么 Benchmark 要独占资源？

为了保证测试结果**准确可重复**，框架采用**节点独占**策略：
- 避免多个任务争抢CPU/GPU/内存，导致性能指标不准
- 确保监控数据（CPU利用率、内存、GPU利用率等）真实反映算子消耗

#### concurrency 超出可用资源时的处理

```
你填的 concurrency = 20
实际可用节点数   = 10

→ 框架只创建 10 个 Actor（保证每个独占）
→ 输出警告日志："请求并发数(20)超过可用节点数(10)，已自动调整"
→ 测试正常执行，不会报错
```

#### CPU算子独占原理

```
集群: 10台8核机器，concurrency=10

机器1          机器2          ...        机器10
┌──────────┐  ┌──────────┐             ┌──────────┐
│  Actor1  │  │  Actor2  │             │ Actor10  │
│ 8核独占   │  │ 8核独占  │             │ 8核独占   │
└──────────┘  └──────────┘             └──────────┘

每个Actor通过 num_cpus=8（等于机器核数）实现整机独占
```

#### GPU算子按卡独占原理

```
集群: 2台GPU机器（每台4张卡，共8卡），concurrency=8

机器1                              机器2
┌────┬────┬────┬────┐           ┌────┬────┬────┬────┐
│GPU0│GPU1│GPU2│GPU3│           │GPU0│GPU1│GPU2│GPU3│
├────┼────┼────┼────┤           ├────┼────┼────┼────┤
│Act1│Act2│Act3│Act4│           │Act5│Act6│Act7│Act8│
└────┴────┴────┴────┘           └────┴────┴────┴────┘

每个Actor通过 num_gpus=1 占用1张GPU卡
一台8卡机器可同时运行8个Actor，更贴近生产环境
```

#### 单机多卡场景

GPU场景采用**按卡独占**策略（每个Actor占用1张GPU卡），这与生产环境更接近：
- 一台8卡机器可以同时运行8个Actor
- concurrency 参数表示总共使用多少张GPU卡
- 框架会自动根据集群总GPU卡数调整实际并发数

</details>

---

### 已移除的参数

以下参数已从新版本中移除：
- `gpu_type`: 不再需要手动指定GPU类型
- `upload_baseline`: 不再在benchmark模块中处理上报逻辑
- `created_by`: 不再需要创建人参数

## 监控指标采集

### Grafana数据采集机制

框架会自动等待Grafana完成监控数据采集：

**采集机制**：
- **Grafana采集粒度**：10秒/次
- **等待时间**：15秒（大于采集粒度，确保数据完整）
- **等待时机**：每个batch_size测试完成后立即等待

**流程图**：
```
[测试batch=1] 60秒 → [等15秒] → [采集指标1]
[测试batch=5] 60秒 → [等15秒] → [采集指标2]
[测试batch=10] 60秒 → [等15秒] → [采集指标3]
```

**为什么要等待15秒？**
- Grafana采集粒度是10秒
- 测试结束时，Grafana可能刚采集完，也可能还差几秒才采集
- 等待15秒（>10秒）确保覆盖完整的采集周期
- 这样查询到的监控数据才准确

**为什么要在每个batch_size测试后立即等待？**
- 如果每个batch_size测试耗时很长（如1分钟），所有测试完成可能需要很久
- 如果等所有测试完成后再统一采集，不同batch_size的监控数据会混在一起
- **正确做法**：每个batch_size测完后，立即等待15秒，立即采集该batch_size的独立监控数据
- 这样每个batch_size的监控指标（CPU、GPU、内存等）是独立准确的

**跳过等待（测试环境）**：
```bash
export SKIP_MONITORING_WAIT=1  # 加速测试
```

### 监控指标详细说明

Benchmark测试会自动采集以下监控指标，帮助您了解算子的资源消耗情况：

#### 报告中展示的指标

| 指标名称 | 说明 | 用途 |
|---------|------|------|
| **节点信息** | 执行测试的工作节点IP地址（多机时显示IP:端口） | 多机场景下区分不同机器的测试结果 |
| **平均CPU(%)** | 测试期间CPU的平均利用率（100%=1核，200%=2核） | 评估CPU资源需求，用于配置并发数 |
| **峰值内存(MB)** | 测试期间进程占用内存的最大值 | 评估内存需求，用于装箱计算 |
| **平均GPU(%)** | 测试期间GPU的平均利用率（按卡独占模式） | 评估GPU计算资源使用情况 |
| **峰值显存(MB)** | 测试期间GPU显存占用的最大值 | 评估显存需求，用于装箱计算 |

#### 结果JSON中的额外指标

以下指标在结果JSON中返回，但不在报告表格中显示：

| 指标名称 | 字段名 | 说明 |
|---------|--------|------|
| **平均CPU核数** | `cpuAvgUsageCores` | 测试期间平均使用的CPU核心数 |
| **磁盘读取量** | `diskTotalReadMb` | 磁盘总读取量（MB），待实现 |
| **磁盘写入量** | `diskTotalWriteMb` | 磁盘总写入量（MB），待实现 |
| **网络发送量** | `networkTotalSentMb` | 网络总发送量（MB），待实现 |
| **网络接收量** | `networkTotalReceivedMb` | 网络总接收量（MB），待实现 |

#### 指标用途说明

**1. 平均利用率指标（平均CPU%/平均GPU%）**
- 反映资源使用效率
- 用于判断是否可以通过资源分片（如`num_gpus=0.5`）来提高资源利用率
- 如果GPU平均利用率只有50%，理论上可以在一张卡上运行2个算子

**2. 峰值占用指标（峰值内存/峰值显存）**
- 反映资源峰值需求，是装箱计算的关键约束
- **装箱公式**：单机/单卡最大算子数 = 资源上限 / 峰值占用
- 例如：H20显存96GB，峰值显存60GB → 单卡最多运行1个算子（60GB × 2 > 96GB）

> ⚠️ **注意**：实际配置资源时，需要同时考虑利用率和峰值占用。即使GPU利用率只有50%，如果峰值显存超过总显存的一半，也无法配置`num_gpus=0.5`。

### 多机并发场景

当使用Ray ActorPool进行多机并发测试时：
```
机器A (IP: 192.168.1.10)
  ├── Actor1: 测试 batch_size=1
  └── Actor2: 测试 batch_size=5

机器B (IP: 192.168.1.11)
  ├── Actor3: 测试 batch_size=10
  └── Actor4: 测试 batch_size=20
```

采集监控数据时：
- batch_size=1: 查询 `node_ip=192.168.1.10` + `[start_time, end_time]`
- batch_size=10: 查询 `node_ip=192.168.1.11` + `[start_time, end_time]`
- 这样避免了不同机器的监控数据混淆

**不同IP可以同时执行测试**：
- 15秒等待只是针对**同一台机器**的连续batch_size测试
- **不同IP的Actor可以同时并行执行**，无需等待
- 因为监控数据采集是按IP区分的，不同机器的数据不会混淆
- 这也是使用ActorPool并发的主要优势：多台机器同时测试，大幅缩短总测试时间

### 节点IP获取

框架使用Ray的方式获取节点IP（在GPU机器上更准确）：

```python
# 优先使用Ray的方式
from ray.util import get_node_ip_address
ip = get_node_ip_address()

# 失败时回退到socket方式
import socket
hostname = socket.gethostname()
ip = socket.gethostbyname(hostname)
```

## 预热策略

### 工作节点预热（重要）

预热必须在实际的工作节点上执行，而不是driver：

```
错误方式：在driver预热
[Driver] → 预热 → [GPU Worker1] 未预热！
                → [GPU Worker2] 未预热！

正确方式：在每个Worker上预热
[Driver] → [GPU Worker1] → 预热 → 模型加载完成
        → [GPU Worker2] → 预热 → 模型加载完成
```

### 每轮都预热（避免缓存问题）

为确保benchmark结果准确，每轮测试都会：
1. **创建新实例**：本地模式创建新算子实例，Ray模式为每轮创建独立的Actor集合
2. **执行预热**：每个任务内部先预热（支持3次重试），然后再测试

**本地模式流程（顺序执行）**：
```
第1轮:
  [创建新实例] → [任务内部: 预热(支持3次重试) → 执行测试] → [采集监控]

第2轮:
  [创建新实例] → [任务内部: 预热(支持3次重试) → 执行测试] → [采集监控]

第3轮:
  [创建新实例] → [任务内部: 预热(支持3次重试) → 执行测试] → [采集监控]

最终汇总: 3轮耗时取平均值和标准差
```

**Ray模式流程（并发执行，先完成先释放）**：
```
┌────────────────────────────────────────────────────────────────────┐
│ 第1轮（独立线程）                                                    │
│ [创建4个Actor] → [执行任务(内含预热)] → [销毁Actor释放资源]            │
│                      ↓                                              │
│              每个任务内部流程:                                        │
│              预热(重试3次) → 测试 → 返回结果                          │
└────────────────────────────────────────────────────────────────────┘
┌────────────────────────────────────────────────────────────────────┐
│ 第2轮（独立线程）                              ↗ 可能先完成           │
│ [创建4个Actor] → [执行任务(内含预热)] → [销毁Actor释放资源]            │
└────────────────────────────────────────────────────────────────────┘
┌────────────────────────────────────────────────────────────────────┐
│ 第3轮（独立线程）                                                    │
│ [创建4个Actor] → [执行任务(内含预热)] → [销毁Actor释放资源]            │
└────────────────────────────────────────────────────────────────────┘
          ↓
     3轮同时并发启动
          ↓
  哪轮先完成，就先释放该轮的Actor
          ↓
最终汇总: 3轮耗时取平均值和标准差
```

**为什么每轮都要重新创建实例？**
- vLLM等推理框架有KV缓存，相同数据二次推理会更快
- JIT编译后的代码会被缓存
- 算子内部可能有结果缓存
- 如果复用实例，后续轮次可能走缓存，导致结果不准确

**预热数据为什么要独立？**
- 预热使用少量独立数据（通过 `sample_data` 生成约10条）
- 不能用测试数据预热，否则测试时会命中缓存
- 预热只是为了让模型加载、CUDA kernel编译等完成

### 预热机制详解

**单个任务内部的预热流程（本地和Ray模式共用）**：

```
_run_single_round 函数内部流程：
┌────────────────────────────────────────────────────────────────────────┐
│                                                                        │
│  1. 创建算子实例                                                        │
│     instance = instance_factory()                                      │
│                        ↓                                               │
│  2. 预热阶段（如果传入 warmup_dataset）                                  │
│     ┌────────────────────────────────────────────────────────────┐     │
│     │ 准备最多3个预热 batch（用于重试）                             │     │
│     │ warmup_batches = [batch1, batch2, batch3]                  │     │
│     │                        ↓                                   │     │
│     │ 第1次尝试: instance(batch1)                                │     │
│     │     ├─ 成功 → 跳出，进入测试阶段                            │     │
│     │     └─ 失败 → 记录错误，继续重试                            │     │
│     │                        ↓                                   │     │
│     │ 第2次尝试: instance(batch2)  ← 换不同的数据                 │     │
│     │     ├─ 成功 → 跳出，进入测试阶段                            │     │
│     │     └─ 失败 → 记录错误，继续重试                            │     │
│     │                        ↓                                   │     │
│     │ 第3次尝试: instance(batch3)  ← 再换数据                     │     │
│     │     ├─ 成功 → 跳出，进入测试阶段                            │     │
│     │     └─ 失败 → 预热失败，返回 success=False                  │     │
│     └────────────────────────────────────────────────────────────┘     │
│                        ↓                                               │
│  3. 测试阶段（计时，只统计这部分）                                       │
│     ┌────────────────────────────────────────────────────────────┐     │
│     │ start_time = time.time()     ← 计时开始                    │     │
│     │                                                            │     │
│     │ for batch in test_dataset.iter_batches():                  │     │
│     │     batch_start = time.time()                              │     │
│     │     instance(batch)          ← 执行算子                    │     │
│     │     batch_end = time.time()                                │     │
│     │     total_duration += (batch_end - batch_start)            │     │
│     │                                                            │     │
│     │ end_time = time.time()       ← 计时结束                    │     │
│     └────────────────────────────────────────────────────────────┘     │
│                        ↓                                               │
│  4. 返回结果                                                           │
│     return {                                                           │
│         "success": True,                                               │
│         "duration": total_duration,  ← 只包含测试阶段耗时              │
│         ...                                                            │
│     }                                                                  │
│                                                                        │
└────────────────────────────────────────────────────────────────────────┘

关键点：
- 预热耗时不计入 QPS 计算
- 预热失败支持换数据重试（最多3次）
- 本地模式和 Ray 模式共用此逻辑
```

**预热重试机制的作用**：

```
场景：warmup_dataset 中有部分异常数据

warmup_dataset: [正常数据, 异常数据, 正常数据, ...]
                     ↓
准备3个 batch:   batch1(异常), batch2(正常), batch3(正常)
                     ↓
第1次尝试 batch1 → 失败（数据异常）
第2次尝试 batch2 → 成功！
                     ↓
预热成功，继续测试阶段

如果没有重试机制：遇到异常数据就直接失败
有重试机制：换数据重试，排除偶发的数据问题
```

### 测试失败处理

**Benchmark框架采用"标记失败并继续"策略，确保完整报告输出。**

无论是预热阶段还是正式测试阶段，单个 batch_size 失败不会中断整个测试：

```
规格=短文本, batch_size=5: 预热失败（已重试3次，均使用不同数据）
  - 第1次: RuntimeError: 模型加载失败
  - 第2次: RuntimeError: 模型加载失败
  - 第3次: RuntimeError: 模型加载失败
规格=短文本, batch_size=10: 测试成功, QPS=125.3
规格=短文本, batch_size=20: 测试成功, QPS=142.8
```

**失败处理策略**：
- 预热支持多批次重试（最多3次，每次使用不同数据），排除异常数据导致的失败
- 单个 batch_size 预热/测试失败 → 标记 `success=False`，继续测试其他 batch_size
- 最终报告包含所有结果，失败的 batch_size 会显示失败原因
- 本地模式和 Ray 模式共用同一套预热和失败处理逻辑

**常见失败原因**：
- 模型文件下载失败或路径错误
- GPU资源不足或CUDA错误
- 算子`__init__`方法中的初始化错误
- 算子`__call__`方法执行出错
- 依赖服务不可用

**为什么采用"标记失败并继续"？**
- 不能因为一个 batch_size 失败就中断整个测试
- 保证最终产出完整的 benchmark 报告
- 用户可以根据报告识别哪些配置可用、哪些有问题
- 失败信息包含详细的错误描述和重试记录

### 超时配置

考虑到模型下载等耗时操作，默认超时时间设置为1小时。

**支持自定义超时时间**：

通过环境变量 `RAY_ACTOR_TIMEOUT` 可以自定义 Ray 模式下 `actor_pool.get_next()` 的超时时间（单位：秒）。

```bash
# 设置超时时间为 2 小时（7200秒）
export RAY_ACTOR_TIMEOUT=7200

# 设置超时时间为 30 分钟（1800秒）
export RAY_ACTOR_TIMEOUT=1800

# 快速验证场景：设置为 60 秒
export RAY_ACTOR_TIMEOUT=60
```

或在 Python 代码中设置：
```python
import os
os.environ["RAY_ACTOR_TIMEOUT"] = "7200"  # 2小时

# 然后运行 benchmark
results = MyOperator.run_benchmark(mode="ray", ...)
```

**默认值**：
```python
RAY_ACTOR_TIMEOUT = int(os.environ.get("RAY_ACTOR_TIMEOUT", 3600))  # 默认 1 小时
```

**超时机制说明**：

在 Ray 模式下，采用同步屏障调度，每个 batch_size 的分片任务会并行提交到 Actor 执行。框架使用**任务级别**的超时策略：

```
batch_size=5 开始
    │
    ├─── Actor0 执行分片0 ───┐
    ├─── Actor1 执行分片1 ───┼─── 同步等待所有分片完成
    └─── Actor2 执行分片2 ───┘
                           │
                           ↓
batch_size=5 完成，销毁所有 Actor
                           │
                           ↓
batch_size=10 开始（创建新的 Actor）
    ...

超时计算（针对每个分片任务）：
remaining_timeout = max(RAY_ACTOR_TIMEOUT - (当前时间 - submit_time), 0)
```

**关键特性**：
- 所有并行任务共享同一个 `submit_time`（任务提交时间）
- `remaining_timeout` 随时间递减，确保整体超时时间不超过 `RAY_ACTOR_TIMEOUT`
- 如果某个任务执行时间过长，后续任务的 `remaining_timeout` 会相应减少
- 当 `remaining_timeout = 0` 时，立即检查是否有已完成的结果，没有则标记为超时

**何时需要调整超时时间？**

| 场景 | 建议配置 |
|-----|---------|
| 模型首次下载（几十GB） | `RAY_ACTOR_TIMEOUT=7200`（2小时） |
| 大模型推理（单次耗时长） | `RAY_ACTOR_TIMEOUT=3600`（1小时，默认） |
| 快速验证/调试 | `RAY_ACTOR_TIMEOUT=60`（1分钟） |
| 轻量级 CPU 算子 | `RAY_ACTOR_TIMEOUT=300`（5分钟） |

**超时日志示例**：
```
[W] [第1轮] 默认规格, batch=100 获取结果失败: Timed out waiting for result，继续测试其他配置...
```

### 耗时统计原理

**关键：耗时统计在Actor内部（remote函数内）执行**

```python
# 耗时统计在远端工作节点上执行，不包含Ray调度开销
def _run_single_round(instance_factory, data, batch_size, warmup_data=None):
    """单轮测试（Actor内部执行）"""
    # 获取执行实例
    instance = instance_factory()
    
    # 预热（可选）
    if warmup_data:
        instance(warmup_data)
    
    # 将数据分成batch
    batches = split_data(data, batch_size)
    
    # 在remote函数内部计时
    start_time = time.time()
    for batch in batches:
        instance(batch)  # 执行算子
    duration = time.time() - start_time
    
    return {'duration': duration, 'success': True}
```

**多轮测试并发执行（Ray模式，先完成先释放）**：
```python
import concurrent.futures
import threading

# 线程安全的结果收集
all_round_results = defaultdict(list)
results_lock = threading.Lock()

def run_single_round(round_idx: int):
    """单轮测试（在独立线程中运行），完成后立即释放资源"""
    actors = []
    try:
        # 1. 创建本轮的Actor
        actors = _create_exclusive_actors(operator_cls, concurrency, op_type)
        
        # 2. 执行本轮的所有测试任务（每个任务内部先预热再测试）
        # 预热数据通过 warmup_dataset 参数传递给 _run_benchmark_task
        # 预热逻辑（包括多批次重试）在 _run_single_round 内部处理
        actor_pool = ActorPool(actors)
        for task in test_tasks:
            actor_pool.submit(
                lambda actor, t: actor._run_benchmark_task.remote(
                    t["dataset"], t["batch_size"], t["total_samples"],
                    warmup_dataset  # 传入预热数据，复用内部预热逻辑
                ), task
            )
        
        # 收集结果（线程安全）
        with results_lock:
            # 将本轮结果合并到全局结果
            ...
    finally:
        # 3. 无论成功失败，立即销毁本轮Actor释放资源
        for actor in actors:
            ray.kill(actor)

# 多轮并行执行（使用ThreadPoolExecutor）
with concurrent.futures.ThreadPoolExecutor(max_workers=test_rounds) as executor:
    futures = {executor.submit(run_single_round, i): i for i in range(test_rounds)}
    
    # 先完成的轮次会先释放资源
    for future in concurrent.futures.as_completed(futures):
        round_idx = futures[future]
        print(f"第{round_idx+1}轮已完成并释放资源")
```

**并发执行的优势**：
- 多轮测试同时进行，大幅缩短总测试时间
- 每轮使用独立Actor，保证测试结果的独立性和准确性
- **先完成先释放**：每轮完成后立即销毁Actor，不等待其他轮次
- 避免资源不足导致后续测试失败（特别是集群资源紧张时）
- 集群规模越大、test_rounds越多，加速效果越明显

**为什么要在remote函数内统计耗时？**
- 如果在driver端统计，会包含Ray的调度开销和网络传输时间
- 在remote函数内统计，只包含算子实际执行时间
- 这样得出的QPS才是算子的真实性能，而不是受Ray调度影响的性能

## ObjectStore优化

**自动使用，无需手动配置**：
- 测试数据通过`ray.put()`放入ObjectStore
- Actor通过`ray.get()`从ObjectStore获取数据
- 数据只需要序列化一次，多个Actor共享
- 适合大数据量场景，避免每次调用都传输数据

## 最佳实践

### 1. 选择合适的sample_count

```python
# 数据量太少可能导致结果不稳定
results = TextProcessor.run_benchmark(sample_count=100)  # 不推荐

# 推荐使用足够的数据量
results = TextProcessor.run_benchmark(sample_count=1000)  # 推荐

# 对于耗时较长的算子，可以适当减少
results = TextProcessor.run_benchmark(sample_count=500)
```

### 2. 选择合适的batch_sizes

```python
@staticmethod
def sample_specs():
    spec_map = {'默认规格': (1, 10)}
    
    # 根据算子特性选择batch_sizes
    # CPU算子：可以测试较小的batch_size
    batch_sizes = [1, 5, 10, 20, 50]
    
    # GPU算子：建议测试更大的batch_size以充分利用GPU
    batch_sizes = [1, 10, 50, 100, 200, 500]
    
    return spec_map, batch_sizes
```

### 3. 根据报告优化配置

```python
# 报告输出：
# batch_size=200时QPS最优，GPU利用率50%

# 根据报告调整Ray配置：
ds.map_batches(
    MyOperator,
    batch_size=200,       # 使用最优batch_size
    num_gpus=0.5,         # GPU利用率50%，可以减少资源分配
    concurrency=(1, 2)
)
```

### 4. sample_data/sample_specs使用静态方法

**设计原则**：

`sample_data` 和 `sample_specs` 必须是**静态方法**，这样：
- Driver 端不需要创建算子实例（不执行 `__init__`）
- 避免在 Driver 端下载/加载模型
- 模型加载只在工作节点的 Actor 中执行

```
Driver端                              工作节点（Ray Actor）
    |                                        |
    v                                        |
OperatorClass.sample_data()   ← 静态方法，不执行__init__  |
OperatorClass.sample_specs()  ← 静态方法              |
    |                                        |
    v                                        |
actor_cls = ray.remote(OperatorClass)        |
    |                                        |
    +----------------------------------------+
                                             v
                          actors = [actor_cls.remote()]  ← 只在工作节点执行 __init__
```

**正确示例**：

```python
@operator(name='gpu_model', name_zh='GPU模型算子', op_type="GPU")
class GpuModelProcessor:
    def __init__(self):
        # 这里可以加载模型，只会在工作节点执行
        from transformers import AutoModel
        self.model = AutoModel.from_pretrained("my-model")
        self.model.to('cuda')
    
    def __call__(self, batch: pd.DataFrame) -> pd.DataFrame:
        result = self.model.predict(batch['text'].tolist())
        return batch.assign(result=result)
    
    @staticmethod
    def sample_data(spec_range: tuple):
        """生成测试数据 - 静态方法，返回 Ray Dataset"""
        import ray
        min_len, max_len = spec_range
        data = [{'text': 'x' * random.randint(min_len, max_len)} for _ in range(10000)]
        return ray.data.from_pandas(pd.DataFrame(data))
    
    @staticmethod
    def sample_specs() -> tuple:
        """定义测试规格 - 静态方法，不访问self"""
        spec_map = {'默认规格': (1, 100)}
        batch_sizes = [1, 10, 50, 100]
        return spec_map, batch_sizes
```

**静态方法的好处**：
- Driver 端直接通过类调用，无需创建实例
- `__init__` 中的模型加载只在工作节点执行
- 避免了资源浪费和启动时间延迟

### 5. 装箱问题与资源配置

**什么是装箱问题？**

即使GPU利用率只有50%，也不一定能配置`num_gpus=0.5`让一张卡跑2个算子，需要考虑显存（GPU）或内存（CPU）的装箱约束。

**GPU场景示例**：
```
H20 GPU显存上限: 96GB

场景1: 可以装箱
  - 峰值显存: 40GB
  - 一张卡可以跑: 96GB / 40GB ≈ 2个算子
  - 可以配置: num_gpus=0.5

场景2: 无法装箱
  - 峰值显存: 60GB
  - 一张卡可以跑: 96GB / 60GB ≈ 1个算子
  - 即使GPU利用率只有50%，也只能配置: num_gpus=1
  - 因为: 60GB * 2 = 120GB > 96GB，一张卡装不下
```

**CPU场景示例**：
```
机器内存上限: 128GB

峰值内存: 30GB
单机最大并发: 128GB / 30GB ≈ 4个算子
```

**报告中的资源配置建议**：
- 报告会显示GPU利用率和峰值显存（或CPU利用率和峰值内存）
- 根据您的机器配置，计算: `单卡/单机最大算子数 = 资源上限 / 峰值占用`
- 配置`num_gpus`或并发数时，不能超过这个限制

## 更多信息

- 📖 框架README：[README.md](README.md)
- 📖 完整示例：[examples/simplified_usage.py](examples/simplified_usage.py)
