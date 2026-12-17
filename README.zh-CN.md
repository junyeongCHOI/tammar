![Tammar](assets/tammar.png)

[English](README.md) · [한국어](README.ko.md) · **简体中文** · [日本語](README.ja.md)

# Tammar

**基于 Valkey 的通用 TypeScript 任务队列。** 同一消费组内的工作进程分担任务。多个消费组订阅同一事件时，各组独立处理，事件正文只存一份。

## 核心功能

- **任务调度** — 支持即时任务和定时任务。定时任务的有效期（TTL）从预定执行时间开始计算。
- **消费组** — 按事件类型过滤，各组独立管理处理确认（ACK）、重试和死信队列（DLQ）。
- **消费限速** — 领取任务时同时执行订阅限额和跨队列共享限额。支持暂停和恢复整个队列组。
- **去重** — 从任务入队到所有消费组完成处理，默认再延长 15 分钟，阻止重复提交相同 ID。
- **吞吐量扩展** — 将任务分配到多个分片。SDK 自动合并请求，每组最多 64 个任务，使用 Zstd 压缩。
- **S3 归档** — 可在指定时间后将暂停队列中的待处理任务和死信归档到 S3。

[SDK 指南](docs/guide.md) · [ElastiCache](docs/elasticache.md) · [S3 归档](docs/archive.md) · [投递保障](docs/reliability.md) · [安全](SECURITY.md)

## 快速开始

需要 Node.js 22.x（至少 22.15）或 23.8 以上版本，以及 Valkey 9。设置 `VALKEY_URL` 或[在本地启动 Valkey](docs/guide.md#run-locally)。将以下示例保存为 `demo.mjs`，运行 `node demo.mjs`。

```sh
npm install git+https://github.com/junyeongCHOI/tammar.git#main
```

```js
import { randomUUID } from 'node:crypto'
import { Queue } from 'tammar'

const queue = new Queue({ url: process.env.VALKEY_URL })
try {
  await queue.createConsumerGroup(1, 'workers', { filters: ['text.uppercase'] })
  await queue.publishEvent(1, {
    eventId: randomUUID(),
    type: 'text.uppercase',
    payload: Buffer.from('hello')
  })
  await queue.processEvents(1, 'workers', event => {
    console.log(event.payload.toString().toUpperCase())
  })
} finally {
  await queue.close()
}
```

## 路线图

- [ ] Python、Rust 和 Go 客户端
- [ ] 支持 Redis 和 Dragonfly
- [ ] 基于 PostgreSQL 或 S3 的待发布消息发件箱
- [ ] 在服务端支持的环境中评估 LuaJIT
- [ ] 为超过 N 小时无人领取的任务或暂停 N 小时的队列提供自定义归档适配器

## 性能对比

**1 个发布进程、1 个消费进程和 1 个 Valkey 实例，各限 1 vCPU 和 1 GiB 内存。** 本地 Linux arm64 容器，Node.js 22.23.2，Valkey 9.2.2，单队列、单订阅。每个任务包含 256 字节的随机 Base64 文本。发布和消费同时开始，所有发布和处理确认（ACK）均完成后停止计时，按每秒完成的任务数计算。未启用持久化、外部操作、重试或限速。Tammar 使用原生模块，关闭定期维护。

### 单条调用与每批 64 条

关闭自动批处理。预热后每轮处理 8,192 个即时任务，取 8 轮中位数。单条模式下每个进程的并发上限为 1 或 64。[快速单条模式](docs/guide.md#direct-single-events)要求将已完成任务的 ID 保留时间设为 0 秒，完成后即可复用 ID。批量模式下 Tammar 批量领取并确认任务。

| 库 · 已完成任务的 ID 保留时间 | 单条 · 并发 1 | 单条 · 并发 64 | 每批 64 条 |
| --- | ---: | ---: | ---: |
| Tammar 1.0.0 · 15 分钟（默认） | 10,682 | 13,122 | **187,929** |
| Tammar 1.0.0 · 0 秒 | 10,451 | 14,011 | 176,900 |
| Tammar 1.0.0 · `fastSingle` · 0 秒 | **19,295** | **82,478** | — |
| BullMQ 6.7.15 | 11,796 | 31,069 | 29,619 |
| Bee-Queue 2.0.0 | 9,059 | 61,590 | 65,679 |

### 打包与内存占用

**每次显式发布 512 条时，每秒完成 559,906 个任务。** 单条调用并发 512、由 SDK 自动合并时，每秒完成 **461,249** 个任务。下表中 Tammar 保留已完成任务的 ID 15 分钟。BullMQ 和 Bee-Queue 以 64 并发逐条确认，成功后删除任务。

- **自动**表示单条调用的并发上限，**批量**表示每次发布的任务数。Tammar 每包最多存储 64 个任务，每次最多领取并确认 64 或 512 个任务。自动模式并发 64 时，启用 Zstd 后 Valkey 总收发流量比仅打包减少 20%。
- **消费端也应批量读取。** 自动模式并发 64 时，逐条读取会重复传输同一个包。在单独的 8,192 个任务测试中，改为每次读取 64 条后，吞吐量从每秒 4,581 个任务升至 192,553 个。
- **每轮 65,536 个任务。** 吞吐量取预热后 5 轮中位数，内存取每种场景独立启动进程的 3 轮中位数。

内存单位为 MiB。**待处理**和**完成后**分别表示全部任务等待处理时和全部确认后 Valkey 的内存分配总量。**RSS** 来自独立的并行发布和消费测试，表示各进程从启动起的常驻内存峰值。两个 Node.js 进程各包含 18.25 MiB 测试输入。

| 配置 | 每秒完成数 | 待处理 | 完成后 | 发布端 RSS | 消费端 RSS | Valkey RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Tammar · 自动 64，不打包 | 140,466 | 36.9 | 12.1 | 105.3 | 103.4 | 43.9 |
| Tammar · 自动 64，打包 | 212,645 | 29.5 | 9.3 | 107.3 | 104.7 | 36.8 |
| Tammar · 自动 64，打包 + Zstd | 195,048 | 23.5 | 9.3 | 108.6 | 109.3 | 34.5 |
| Tammar · 自动 512，打包 + Zstd | 461,249 | 23.5 | 9.3 | 112.1 | 104.1 | 35.7 |
| Tammar · 批量 512，打包 + Zstd | **559,906** | 23.6 | 9.3 | 107.1 | 104.1 | 32.3 |
| BullMQ · 批量 512 | 31,777 | 52.9 | 3.1 | 127.7 | 123.6 | 38.3 |
| Bee-Queue · 批量 512 | 64,098 | 32.1 | 1.9 | 107.9 | 105.6 | 41.5 |
