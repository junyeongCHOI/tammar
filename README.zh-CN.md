![Tammar](assets/tammar.png)

[English](README.md) · [한국어](README.ko.md) · **简体中文** · [日本語](README.ja.md)

# Tammar · Valkey 任务队列

**Millions of jobs/sec. Ready to scale.**<br>
Valkey. Packed jobs. Native speed.

Tammar 是基于 Valkey 的后台任务队列。任务只需发布一次，不同语言编写的工作进程就能按消费组独立处理。

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

[本地短时测试](#基准测试)中，每条任务正文为 32 字节，从发布到最后一条任务确认完成，吞吐量达到 **每秒 293 万条**。测试使用 4 个 Valkey 分片，每个分片各配一个 Rust 生产者和一个 Rust 消费者。

## 架构

- **发布** — SDK 根据 UUID 选择分片，将符合条件的任务打包，每包最多 64 条。仅在能节省空间时使用 Zstandard 压缩。多个消费组共享同一份任务正文。
- **消费** — 同组的工作进程分担任务。每个组按类型筛选任务，分别管理确认、重试和死信。工作进程领取任务时，Valkey 会检查共享速率限制。
- **调度** — 即时任务和定时任务分别轮询。定时任务从预定时间开始计算有效期。可以暂停或恢复整个队列组，也可以[将暂停的任务归档到 S3](docs/archive.md)，并在恢复时取回。还可以选择[把等待过久的任务保存到 S3](docs/guide.md#saving-waiting-jobs-to-s3)，在数据丢失后恢复。

默认情况下，从任务发布到所有组处理完毕后的 1 分钟内，Tammar 会阻止同一 ID 的重复发布。重试发布时请沿用原 ID。[外部操作的防重机制](docs/reliability.md)需要单独设置。

[分片与工作进程分配](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [安全](SECURITY.md)

## 快速上手 Node.js

将 `VALKEY_URL` 设为 Valkey 9 的连接地址，或[在本地启动 Valkey](docs/guide.md#run-locally)。Node.js 22.x 需要 22.15 及以上版本，更新的主版本需使用 23.8 或更高版本。将代码保存为 `demo.mjs`，运行 `node demo.mjs` 即可看到 `HELLO`。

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

## 基准测试

**一个生产者、一个消费者、一台 Valkey**，各自运行在独立容器内，每个容器限制为 1 vCPU 和 1 GiB 内存。计时从发布开始，到收到最后一条任务的处理确认（ACK）结束。

### 单台 Valkey 上的五款 SDK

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

### Node.js 任务队列对比

| 库 | 即时任务（条/秒） | 生产者内存（MiB） | 消费者内存（MiB） |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

三个库使用相同的三个容器、任务 ID 和 32 字节文本，每批发布 1,000 条，任务完成后立即删除。每轮处理 16,000 条，吞吐量取 15 轮的中位数。内存为各进程的常驻内存峰值。

Tammar 每次最多领取 1,000 条并批量确认。Bee-Queue 和 BullMQ 并发处理 64 条，逐条确认。

<details>
<summary>运行测试与基准测试</summary>

[单元测试](test/)使用 Node.js。集成测试与[基准测试](bench/run.py)还需要 Docker 和 Python 3.9 以上版本。以下四条基准测试命令依次对比 Node.js 队列库、五款 SDK、单条与批量处理以及 Rust 四分片配置。

```sh
npm ci
npm test
npm run test:integration
npm run bench -- compare
npm run bench -- sdks
npm run bench -- modes
npm run bench -- scale
```

</details>

## 路线图

计划支持 Redis 和 Dragonfly，使用 PostgreSQL 或 S3 暂存待发布任务，为长时间未处理的任务提供自定义归档适配器，并在支持的环境中评估 LuaJIT。
