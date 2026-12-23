![Tammar](assets/tammar.png)

[English](README.md) · [한국어](README.ko.md) · **简体中文** · [日本語](README.ja.md)

# Tammar · Valkey 任务队列

Tammar 是基于 Valkey 的后台任务队列。只需在 Node.js 中发布一次任务，Go 和 Python 服务就能通过不同的消费组各自处理该任务。

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

[快速上手 Node.js](#快速上手-nodejs) · [功能与 API](#功能与-api) · [基准测试](#基准测试)

## 快速上手 Node.js

Node.js 22.x 需要 22.15 及以上版本，更新的主版本需使用 23.8 或更高版本。将 `VALKEY_URL` 设为 Valkey 9 的连接地址，或[在本地启动 Valkey](docs/guide.md#run-locally)。

```sh
npm install git+https://github.com/junyeongCHOI/tammar.git#v1.10.0
```

将以下代码保存为 `demo.mjs`，运行 `node demo.mjs`。`workers` 组会订阅队列 1，处理示例发布的任务并输出 `HELLO`。

```js
import { randomUUID } from 'node:crypto'
import { Queue } from 'tammar'

const queue = new Queue({ url: process.env.VALKEY_URL, namespace: 'demo' })
const lane = 1
try {
  await queue.createConsumerGroup(lane, 'workers', { filters: ['text.uppercase'] })
  await queue.publishEvent(lane, {
    eventId: randomUUID(),
    type: 'text.uppercase',
    payload: Buffer.from('hello')
  })
  await queue.processEvents(lane, 'workers', event => {
    console.log(event.payload.toString().toUpperCase())
  })
} finally {
  await queue.close()
}
```

## 功能与 API

下表列出了 Node.js 和 Bun 中 `Queue` 的主要方法和选项。示例中的 `lane` 是队列编号。其他语言请参阅 [SDK 指南](sdk/README.md)。

| 功能 | API 和选项 | 说明 |
| --- | --- | --- |
| [订阅设置](docs/guide.md#delivery) | `createConsumerGroup`, `setConsumerFilters` | 先创建消费组，再按任务类型筛选新发布的任务。 |
| [单条和批量发布](docs/guide.md#bulk-delivery) | `publishEvent`, `publishEvents` | 每次最多发布 1,000 条，批量发布返回新增任务数。 |
| [必需的订阅组](docs/guide.md#required-consumer-groups) | `requiredGroups` | 指定的组尚未注册或其筛选条件不匹配时，单条和批量发布都会被拒绝。工作进程可以稍后启动。 |
| [定时任务](docs/guide.md#delivery) | `scheduledAt`, `{ scheduled: true }` | 用 `Date` 指定执行时间，定时任务与即时任务分开读取。有效期从预定时间开始计算。 |
| [自动处理](docs/guide.md#automatic-workers-and-shutdown) | `processEvents`, `runEventWorkers` | `processEvents` 处理一批任务，`runEventWorkers` 持续轮询，处理函数失败也不会停止，并可用 `maxInFlight` 限制同时持有的任务数。成功的任务会自动确认。 |
| [手动处理](docs/guide.md#delivery) | `consumeEvents`, `ackEvents`, `failEvents` | 每次领取任务都会获得 `receipt`，用它确认成功或报告失败。 |
| [连续处理](docs/guide.md#packed-batch-turns) | `turnEvent`, `turnEventBlocks` | 一次调用即可确认上一轮任务并领取下一条或下一批任务。 |
| [多订阅联合处理](docs/guide.md#co-located-subscriptions) | `fanoutGroups`, `consumeFanoutBlocks` | 多个订阅共用一份正文，各自保留独立的确认凭据。 |
| [重试](docs/guide.md#delivery) | `maxRetries`, `deadLetters`, `redriveEvents` | 默认不自动重试。查看最终失败的任务，按 ID 重新投递尚未过期的任务。 |
| [限流](docs/guide.md#rate-limits-and-storage) | `setConsumerRate`, `setGroupRate` | 限制单个订阅的领取量，或让多个队列共享额度，也可按每个任务的大小（`cost`）计算。 |
| [公平消费](docs/fairness.md) | `fairKey`, `cost`, `{ fair: true }` | 即使某个客户积压大量任务，各客户仍会轮流处理。按任务大小分配份额，无需预先注册客户。 |
| [暂停与恢复](docs/guide.md#group-edits-under-load) | `pauseConsumerGroup`, `resumeConsumerGroup` | 暂停领取新任务，已领取的任务仍可完成。 |
| [任务分配](docs/guide.md#automatic-workers-and-shutdown) | `shards`, `workerGroup`, `assignedShards` | 将任务分散到多个分片，并查看当前工作进程负责的分片。 |
| [S3 归档](docs/archive.md#restoring-on-resume) | `setRetention`, `resumeConsumerGroup` | 用 `S3ArchiveSink` 归档暂停订阅的任务，恢复订阅时用 `{ restore: true }` 取回。 |
| [数据丢失恢复](docs/guide.md#saving-waiting-jobs-to-s3) | `persistence`, `S3PersistenceStore` | 可将长时间等待的任务保存到 S3。分片数据丢失时，工作进程会恢复已保存的任务。 |
| [状态与关闭](docs/guide.md#rate-limits-and-storage) | `storageStats`, `flush`, `close` | 查看等待和失败的任务数，等待发布完成或关闭连接。 |

## 架构

- **任务分配** — 同组工作进程分担任务。每个匹配的消费组独立管理完成确认（ACK）、重试和失败记录。默认确认期限为 15 分钟。
- **存储** — SDK 根据 UUID 选择分片，将符合条件的任务打包，每包最多 64 条。仅在能节省空间时使用 Zstandard 压缩。多个消费组共享同一份任务正文。
- **防止重复发布** — 重试时请使用原来的 ID 和内容。默认情况下，所有组处理完成后，Tammar 还会保留 ID 1 分钟。[外部操作的防重机制](docs/reliability.md)需要单独设置。

[分片与工作进程分配](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [安全](SECURITY.md)

## 基准测试

在使用 4 个 Valkey 分片的两次本地测试中，从发布到最后一次确认，Rust 分别处理了**每秒 293 万条和 189 万条**任务。

下表使用一个生产者、一个消费者和一台 Valkey 服务器，各自运行在独立容器中。每个容器的资源上限为 1 vCPU 和 1 GiB 内存。

| SDK | 即时任务（条/秒） | 定时任务（条/秒） |
| :--- | ---: | ---: |
| Go | **969,403** | 779,022 |
| Rust | 960,413 | **860,076** |
| Bun | 831,333 | 769,263 |
| Node.js | 799,762 | 688,376 |
| Python | 638,047 | 505,817 |

每条任务正文为 32 字节，每批发布 1,000 条。每轮处理 16,000 条，表中数据为 15 轮的中位数。定时任务分布在 67 个已到期的时间点。

<details>
<summary>SDK 测试条件与四分片结果</summary>

测试在本地 Linux arm64 环境中运行，使用 Valkey 9.2.2、回环网络和一个消费组。Node.js 与 Bun 使用原生编解码模块。预热后，消费者逐条核对预先准备的 ID 和正文，再发送 ACK。已完成任务的 ID 保留 1 分钟。计时不包含过期记录清理、持久化、定期维护和业务处理。测试期间未启用限流。

Rust 四分片测试分两次进行，即时任务吞吐量分别为 **每秒 2,931,188 条** 和 **每秒 1,888,618 条**。每次测试均为每轮 256,000 条，取 20 轮的中位数。每个分片各有一个生产者、一个消费者和一台 Valkey，12 个容器使用相同的资源限制。12 个容器共享一台 10 vCPU 的 Docker 主机。任务 ID 预先按分片分配。两组数据都反映本地短时吞吐量，生产环境的表现取决于正文大小、网络延迟和持久化设置。

Node.js 22.23.2 · Bun 1.4.5 · Go 1.25.14 · Python 3.12.16 · Rust 1.100.1

</details>

<details>
<summary>Node.js 任务队列对比（Tammar 1.2.0）</summary>

| 库 | 即时任务（条/秒） | 生产者内存（MiB） | 消费者内存（MiB） |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

三个库使用相同的三个容器、任务 ID 和 32 字节文本，每批发布 1,000 条，任务完成后立即删除。每轮处理 16,000 条，吞吐量取 15 轮的中位数。内存为各进程的常驻内存峰值。

Tammar 每次最多领取 1,000 条并批量确认。Bee-Queue 和 BullMQ 并发处理 64 条，逐条确认。

</details>

### 逐条发布性能

在本地对比测试中，采用 1.7.0 所含优化的 Rust SDK **每秒发布 16,662 条任务**，比 1.5.0 的每秒 16,473 条提高了 1.15%。一个生产者向一个 Valkey 分片逐条发送 32 字节的任务。测试注册了一个消费组，未启动消费者。每个版本测试 24 次，共计 241,920 条任务。

五种 SDK 均支持使用 [`--publish-only`](docs/benchmarks.md#single-publishes-without-a-consumer) 单独测量发布性能。`total_jobs_s` 是任务总数除以总测量时间，`median_jobs_s` 是各轮每秒发布量的中位数。

[运行测试和基准测试](docs/benchmarks.md)

## 路线图

计划支持 Redis 和 Dragonfly，使用 PostgreSQL 或 S3 暂存待发布任务，为长时间未处理的任务提供自定义归档适配器，并在支持的环境中评估 LuaJIT。
