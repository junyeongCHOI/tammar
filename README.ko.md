![Tammar](assets/tammar.png)

[English](README.md) · **한국어** · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# Tammar · Valkey 작업 큐

Tammar는 Valkey 기반 백그라운드 작업 큐입니다. Node.js에서 한 번 발행한 작업을 Go 서비스와 Python 서비스가 서로 다른 소비자 그룹에서 각각 처리할 수 있습니다.

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

[Node.js로 시작하기](#nodejs로-시작하기) · [기능별 API](#기능별-api) · [벤치마크](#벤치마크)

## Node.js로 시작하기

Node.js 22.x는 22.15 이상, 23.x부터는 23.8 이상을 사용하세요. `VALKEY_URL`에 Valkey 9 접속 주소를 지정하거나 [로컬에서 Valkey를 실행](docs/guide.md#run-locally)하세요.

```sh
npm install git+https://github.com/junyeongCHOI/tammar.git#v1.10.0
```

아래 코드를 `demo.mjs`로 저장하고 `node demo.mjs`를 실행하세요. `workers` 그룹이 1번 큐를 구독한 뒤 예제에서 발행한 작업을 처리해 `HELLO`를 출력합니다.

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

## 기능별 API

Node.js와 Bun에서 쓰는 `Queue`의 주요 메서드와 설정입니다. 예제의 `lane`은 큐를 구분하는 번호입니다. 다른 언어의 사용법은 [SDK별 안내](sdk/README.md)를 참고하세요.

| 기능 | 주요 API와 옵션 | 동작 |
| --- | --- | --- |
| [구독 설정](docs/guide.md#delivery) | `createConsumerGroup`, `setConsumerFilters` | 발행 전에 그룹을 만들고 새로 받을 작업 유형을 지정합니다. |
| [단건·일괄 발행](docs/guide.md#bulk-delivery) | `publishEvent`, `publishEvents` | 한 번에 최대 1,000건을 발행합니다. 일괄 발행 시 새로 등록한 건수를 반환합니다. |
| [필수 구독 그룹](docs/guide.md#required-consumer-groups) | `requiredGroups` | 지정한 그룹이 없거나 작업 유형이 필터와 맞지 않으면 단건·일괄 발행을 거부합니다. 워커는 나중에 시작해도 됩니다. |
| [예약 발행](docs/guide.md#delivery) | `scheduledAt`, `{ scheduled: true }` | 예약 시각을 `Date`로 지정하고 즉시 작업과 따로 조회합니다. 유효 시간은 예약 시각부터 계산합니다. |
| [자동 처리](docs/guide.md#automatic-workers-and-shutdown) | `processEvents`, `runEventWorkers` | `processEvents`는 한 묶음을, `runEventWorkers`는 새 작업을 계속 처리합니다. 처리 함수가 실패해도 멈추지 않으며 `maxInFlight`로 동시에 쥘 작업 수를 제한합니다. 성공한 작업은 자동으로 완료됩니다. |
| [수동 처리](docs/guide.md#delivery) | `consumeEvents`, `ackEvents`, `failEvents` | 작업을 받을 때마다 발급되는 확인 번호(`receipt`)로 성공 또는 실패를 알립니다. |
| [연속 처리](docs/guide.md#packed-batch-turns) | `turnEvent`, `turnEventBlocks` | 이전 작업의 완료를 알리고 다음 작업이나 묶음을 한 번의 호출로 받습니다. |
| [여러 구독 함께 처리](docs/guide.md#co-located-subscriptions) | `fanoutGroups`, `consumeFanoutBlocks` | 한 워커가 여러 구독의 본문을 한 번만 읽고 완료 여부는 구독별로 관리합니다. |
| [재시도](docs/guide.md#delivery) | `maxRetries`, `deadLetters`, `redriveEvents` | 자동 재시도는 기본 0회입니다. 최종 실패한 작업 중 만료되지 않은 작업을 ID로 다시 넣을 수 있습니다. |
| [속도 제한](docs/guide.md#rate-limits-and-storage) | `setConsumerRate`, `setGroupRate` | 한 구독의 수신량을 제한하거나 여러 큐가 한도를 나눠 쓰게 합니다. 작업마다 정한 크기(`cost`)로도 셉니다. |
| [공정 소비](docs/fairness.md) | `fairKey`, `cost`, `{ fair: true }` | 한 고객의 작업이 많이 쌓여도 고객마다 번갈아 처리합니다. 작업 크기를 기준으로 나누며 고객을 미리 등록할 필요가 없습니다. |
| [일시 중지와 재개](docs/guide.md#group-edits-under-load) | `pauseConsumerGroup`, `resumeConsumerGroup` | 구독을 중지해도 이미 받은 작업은 완료할 수 있습니다. |
| [작업 분산](docs/guide.md#automatic-workers-and-shutdown) | `shards`, `workerGroup`, `assignedShards` | 작업을 여러 저장 단위(샤드)에 나누고 현재 워커가 담당하는 샤드를 확인합니다. |
| [S3 보관](docs/archive.md#restoring-on-resume) | `setRetention`, `resumeConsumerGroup` | `S3ArchiveSink`로 중지한 구독의 작업을 보관하고 재개할 때 `{ restore: true }`로 복원합니다. |
| [데이터 유실 복구](docs/guide.md#saving-waiting-jobs-to-s3) | `persistence`, `S3PersistenceStore` | 오래 대기한 작업을 S3에 저장해 두면 샤드 데이터가 사라졌을 때 워커가 복구합니다. |
| [상태 확인과 종료](docs/guide.md#rate-limits-and-storage) | `storageStats`, `flush`, `close` | 대기·실패 건수를 확인하고, 발행 중인 작업을 기다리거나 연결을 닫습니다. |

## 아키텍처

- **작업 분배** — 같은 그룹의 워커는 작업을 나눠 맡습니다. 각 그룹은 완료 확인(ACK), 재시도, 실패 내역을 따로 관리합니다. 완료 확인 기한은 기본 15분입니다.
- **저장 방식** — SDK는 작업의 고유 ID(UUID)로 저장할 샤드를 고릅니다. 조건이 맞는 작업을 최대 64건씩 묶고 크기가 줄어들 때만 Zstandard로 압축합니다. 구독 그룹이 여럿이어도 본문은 한 번만 저장합니다.
- **중복 발행 방지** — 발행을 재시도할 때는 원래 ID와 내용을 그대로 사용하세요. 기본 설정에서는 모든 그룹이 작업을 마친 뒤 1분까지 같은 ID로 다시 발행할 수 없습니다. [외부 작업의 중복 실행 방지](docs/reliability.md)는 별도로 설정하세요.

[샤드 분산과 워커 배정](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [보안](SECURITY.md)

## 벤치마크

Valkey 샤드 4개를 사용한 두 차례의 로컬 시험에서 Rust는 **초당 293만 건과 189만 건**을 처리했습니다. 발행부터 마지막 완료 확인까지 걸린 시간을 기준으로 계산했습니다.

아래 SDK 비교에서는 발행기 1개, 소비기 1개, Valkey 서버 1개를 각각 별도 컨테이너에서 실행했습니다. 각 컨테이너의 자원 한도는 CPU 1개, 메모리 1 GiB입니다.

| SDK | 즉시 작업(건/초) | 예약 작업(건/초) |
| :--- | ---: | ---: |
| Go | **969,403** | 779,022 |
| Rust | 960,413 | **860,076** |
| Bun | 831,333 | 769,263 |
| Node.js | 799,762 | 688,376 |
| Python | 638,047 | 505,817 |

32바이트 작업 본문을 1,000건씩 발행해 회당 16,000건을 처리했습니다. 각 수치는 15회 측정한 중앙값입니다. 예약 작업은 서로 다른 67개 시각을 지정했고 모두 실행 시각이 지난 상태였습니다.

<details>
<summary>SDK 측정 조건과 샤드 4개 구성의 결과</summary>

로컬 Linux arm64에서 Valkey 9.2.2와 소비자 그룹 하나를 사용했습니다. 컨테이너끼리는 같은 호스트의 내부 네트워크로 통신했습니다. Node.js와 Bun은 네이티브 모듈로 데이터를 변환했습니다. 예열 후 미리 준비한 작업의 ID와 본문을 대조하고 ACK를 보냈습니다. 완료한 ID는 1분간 보관했습니다. 만료 이력 정리, 디스크 저장, 주기적인 유지보수, 실제 업무 처리 시간은 제외했습니다. 속도 제한은 껐습니다.

샤드 4개를 쓴 Rust 시험을 두 차례 진행했습니다. 즉시 작업 처리량은 각각 **초당 2,931,188건**과 **1,888,618건**이었습니다. 두 수치 모두 회당 256,000건씩 20회 측정한 중앙값입니다. 샤드마다 발행기, 소비기, Valkey를 하나씩 두고 컨테이너 12개에 같은 자원 제한을 적용했습니다. Docker 호스트는 10 vCPU였으며 작업 ID는 샤드별로 미리 배정했습니다. 두 시험 모두 짧은 시간에 처리한 양을 측정했으며 운영 환경에서는 본문 크기, 네트워크 지연, 저장 방식에 따라 달라집니다.

Node.js 22.23.2 · Bun 1.4.5 · Go 1.25.14 · Python 3.12.16 · Rust 1.100.1

</details>

<details>
<summary>Node.js 큐 라이브러리 비교(Tammar 1.2.0 기준)</summary>

| 라이브러리 | 즉시 작업(건/초) | 발행기 메모리(MiB) | 소비기 메모리(MiB) |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

같은 컨테이너 3개에서 동일한 ID와 32바이트 텍스트를 1,000건씩 발행했습니다. 세 라이브러리 모두 완료한 작업은 즉시 삭제했습니다. 처리량은 회당 16,000건씩 15회 측정한 중앙값이고, 메모리는 각 프로세스가 실제로 사용한 최댓값입니다.

Tammar는 최대 1,000건을 한 번에 가져와 묶어서 완료 처리했습니다. Bee-Queue와 BullMQ는 최대 64건을 동시에 실행하고 건별로 완료 처리했습니다.

</details>

### 단건 발행 성능

1.7.0에 포함된 최적화를 적용한 Rust SDK는 로컬 비교에서 **초당 16,662건**을 발행했습니다. 1.5.0의 초당 16,473건보다 1.15% 높았습니다. 발행기 하나가 Valkey 샤드 하나에 32바이트 작업을 한 건씩 보냈습니다. 소비자 그룹 하나를 등록하고 워커는 실행하지 않았습니다. 각 버전에서 24회에 걸쳐 총 241,920건을 측정했습니다.

5개 SDK 모두 [`--publish-only`](docs/benchmarks.md#single-publishes-without-a-consumer)로 발행만 측정할 수 있습니다. `total_jobs_s`는 전체 건수를 총 측정 시간으로 나눈 값이고, `median_jobs_s`는 구간별 초당 발행 건수의 중앙값입니다.

[테스트와 벤치마크 실행 방법](docs/benchmarks.md)

## 로드맵

Redis·Dragonfly 지원, 발행 대기 작업을 PostgreSQL이나 S3에 보관하는 아웃박스, 장기 미처리 작업용 보관 어댑터, 지원 환경에서의 LuaJIT 적용을 검토합니다.
