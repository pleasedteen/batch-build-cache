# 本地增量构建缓存（TypeScript + Node.js）

以构建键（build key）索引目标文件与调试信息的本地缓存。纯 Node.js 内置模块
实现、零运行时依赖，使用本地文件持久化，支持同一台开发机上的多个独立进程
打开同一个缓存目录。

## 构建与启动

```bash
npm install        # 仅安装 typescript / @types/node（devDependencies）
npm run build      # 编译到 dist/
npm run verify     # 一条命令运行全部多进程验证（约 19 秒，限制 80 秒）
```

## 命令行用法

```bash
CACHE=./cache-data
QUOTA=134217728   # 128 MiB 正文配额

# 发布单份正文（文件，或 - 表示标准输入）
node dist/cli.js put --dir $CACHE --quota $QUOTA build/foo.o ./build/foo.o

# 批量发布：要么全部生效，要么整批拒绝
node dist/cli.js batch-put --dir $CACHE --quota $QUOTA \
  build/foo.o=out/foo.o build/foo.d=out/foo.d

# 批量读取：整批命中才输出，逐份做 SHA-256 完整性校验
node dist/cli.js batch-get --dir $CACHE --quota $QUOTA build/foo.o build/foo.d

# 查看已提交索引、读热度与磁盘占用
node dist/cli.js info --dir $CACHE --quota $QUOTA
```

也可通过环境变量 `BUILD_CACHE_DIR` / `BUILD_CACHE_QUOTA` 指定目录与配额。

### 作为库调用

```ts
import { BuildCache, QuotaExceededError } from './dist/cache.js';

const cache = await BuildCache.open({
  cacheDir: './cache-data',
  quotaBytes: 128 * 1024 * 1024,
});

// 批量发布（原子）
const pub = await cache.publishBatch([
  { key: 'build/foo.o', data: bodyBuffer },
  { key: 'build/foo.d', data: debugBuffer },
]);

// 批量读取（整批命中 / 可重试 / 硬未命中）
const r = await cache.readBatch(['build/foo.o', 'build/foo.d'], {
  afterItem: async (index, key) => { /* 可在两件产物之间停顿 */ },
});
if (r.hit) {
  for (const item of r.items) {
    // item.data 已通过 sha256 与长度校验，全部来自同一个已提交 stateId
  }
} else if (r.retryable) {
  // 读取期间请求的键发生了变化，重试同一请求即可
}
```

## 目录结构

```
cache-dir/
├── state/state.json   # 已提交的键索引（原子 rename 切换，读路径无锁）
├── blobs/xx/<sha256>  # 内容寻址的正文（目标文件 / 调试信息）
├── txn/               # 两阶段事务日志（正常情况下为空）
├── staging/           # 发布过程中的临时文件（正常情况下为空）
├── lock/              # 跨进程排他锁（owner.json 记录 pid + 进程启动时间）
└── cache.log          # 轮转调试日志（计入磁盘占用）
```

## 语义与设计要点

### 多进程

- 排他锁基于 `mkdir` 的 `O_EXCL` 语义；`owner.json` 记录
  `(pid, /proc/<pid>/stat 启动时间, token)`，只有确认持锁进程的那个
  *化身*已死亡才回收陈旧锁，PID 被复用也不会误判。
- 读路径不加锁：读前取一份状态快照，读完再比对每个请求键的身份
  （`sha256:size`）。任一请求键身份变化即返回 `retryable` 的整批未命中。
- 状态文件通过“临时文件 + fsync + rename + 目录 fsync”原子切换，任何进程
  都只能看到完整的旧状态或完整的新状态。

### 批量发布（事务）

1. 新正文合计超过配额 → 直接拒绝整批，不写任何文件，原状保留。
2. 加锁，正文写入内容寻址存储（staging → 原子 rename 进 blobs）。
3. 按规则淘汰**本批发布键以外**的旧版本：
   先淘汰从未成功读取的版本（`lastReadAt == 0`），
   再按最近一次成功读取时间从早到晚，按键名确定性平局。
4. 写事务日志（journal）并 fsync，随后原子切换状态文件——
   新增、覆盖、淘汰在同一次状态切换中同时可见，可见正文总大小不超过配额。
5. 删除新状态不再引用的 blob，移除 journal。
   中途被 SIGKILL 也安全：重开时仅凭 journal 的代次决定整体前滚或整体回滚，
   **恢复过程不读取任何正文**。

### 批量读取

- 只有整批命中才返回；任一正文缺失或 SHA-256/长度校验失败即整批未命中
  （非可重试的硬未命中）。
- 所有正文必须来自同一个已提交状态；读取期间请求键变化则返回可重试结果。
- 仅在整批命中时，在锁内复核身份后刷新**实际读到的版本**的热度
  （`lastReadAt`、`readCount`），未命中不刷新。

### 磁盘占用上界

- 已提交正文 ≤ 配额 Q；发布过程中同时存在的只有“旧状态 blob + 本批 blob”，
  二者各自 ≤ Q，加上状态文件、日志和临时文件，缓存目录全部文件长度总和
  远低于 `4Q + 1 MiB`。验证中的 watcher 进程每 80 ms 递归统计整个目录
  （含临时文件与日志），在读者停顿期间持续断言该上界。

## 自带数据的多进程验证（`npm run verify`）

一条命令完成，无需外部数据，约 19 秒：

| 阶段 | 内容 |
| --- | --- |
| A（10 项） | 单进程语义：整批命中与完整性、原子覆盖、缺失/损坏整批未命中、超额整批拒绝且原状保留、淘汰顺序与配额、热度刷新规则、读取中变化返回可重试、无临时文件残留 |
| B（4 项） | 4 个独立进程（2 读者 + 2 发布者 + 1 监视者）操作同一目录、1 MiB 大块产物；一个读者在两件产物之间停顿 6 秒，发布者持续覆盖固定键组；断言 `4Q+1MiB` 磁盘上界、无硬未命中、停顿期间持续有提交、最终无锁/无孤儿 |
| C（5 项） | 发布者在 staging 后 / 提交前 / 提交后三个位置被 SIGKILL；重开缓存后已确认发布保留、中断批次及其淘汰整体生效或撤销、旧 blob 保留、恢复不读正文（8 MiB blob 重开耗时约 1–2 ms） |

退出码 0 表示全部通过，输出为带 ✅/❌ 的可读报告。
