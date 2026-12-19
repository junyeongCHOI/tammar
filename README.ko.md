![Tammar](assets/tammar.png)

[English](README.md) · **한국어** · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# Tammar · Valkey 작업 큐

**Millions of jobs/sec. Ready to scale.**<br>
Valkey. Packed jobs. Native speed.

Tammar는 Valkey 기반 백그라운드 작업 큐입니다. Node.js에서 발행한 작업을 Go 워커가 처리하고, 별도 그룹의 Python 워커가 같은 본문을 읽을 수 있습니다.

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

**초당 293만 건**을 처리했습니다. [로컬 단기 시험](#벤치마크)에서 Valkey 샤드 4개에 Rust 발행기와 소비기를 하나씩 붙이고 32바이트 작업의 발행부터 마지막 처리 확인까지 측정했습니다.

## 아키텍처

- **발행** — SDK가 작업 ID(UUID)로 저장할 샤드를 고릅니다. 함께 저장할 수 있는 작업을 최대 64건씩 묶고 크기가 줄어들 때만 Zstandard로 압축합니다. 소비자 그룹이 여럿이어도 본문은 한 번만 저장합니다.
- **소비** — 같은 그룹의 워커는 작업을 나눠 맡습니다. 그룹마다 받을 작업 유형을 고르고 처리 확인, 재시도, 최종 실패 작업을 따로 관리합니다. Valkey는 워커가 작업을 가져갈 때 그룹의 공통 속도 한도를 적용합니다.
- **예약** — 워커는 즉시 작업과 예약 작업을 따로 조회합니다. 예약 작업의 유효 시간은 예약 시각부터 흐릅니다. 큐 그룹을 멈췄다가 재개하거나 [멈춘 작업을 S3에 보관](docs/archive.md)했다가 재개할 때 되돌릴 수 있습니다. 필요하면 [오래 기다린 작업을 S3에 저장](docs/guide.md#saving-waiting-jobs-to-s3)해 데이터가 사라져도 복구할 수 있습니다.

기본 설정에서는 발행 시점부터 모든 그룹이 처리를 마친 뒤 1분까지 같은 ID의 중복 발행을 막습니다. 발행을 재시도할 때는 원래 ID를 쓰세요. [외부 시스템의 중복 실행 방지](docs/reliability.md)는 별도로 설정해야 합니다.

[샤드 분산과 워커 배정](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [보안](SECURITY.md)

## Node.js로 시작하기

`VALKEY_URL`에 Valkey 9 주소를 지정하거나 [로컬에서 Valkey를 실행](docs/guide.md#run-locally)하세요. Node.js 22.x는 22.15 이상, 23.x부터는 23.8 이상을 사용합니다. 아래 코드를 `demo.mjs`로 저장하고 `node demo.mjs`를 실행하면 `HELLO`가 출력됩니다.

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

## 벤치마크

**발행기 1개, 소비기 1개, Valkey 1개**를 각각 1 vCPU, 메모리 1 GiB로 제한한 별도 컨테이너에서 실행했습니다. 발행을 시작한 시점부터 마지막 처리 확인(ACK)까지 초당 몇 건을 처리했는지 측정했습니다.

### Valkey 한 대에서 SDK 5종 비교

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

### Node.js 큐 라이브러리 비교

| 라이브러리 | 즉시 작업(건/초) | 발행기 메모리(MiB) | 소비기 메모리(MiB) |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

같은 컨테이너 3개에서 동일한 ID와 32바이트 텍스트를 1,000건씩 발행했습니다. 세 라이브러리 모두 완료한 작업은 즉시 삭제했습니다. 처리량은 회당 16,000건씩 15회 측정한 중앙값이고, 메모리는 각 프로세스가 실제로 사용한 최댓값입니다.

Tammar는 최대 1,000건을 한 번에 가져와 묶어서 완료 처리했습니다. Bee-Queue와 BullMQ는 최대 64건을 동시에 실행하고 건별로 완료 처리했습니다.

<details>
<summary>테스트와 벤치마크 실행하기</summary>

[단위 테스트](test/)는 Node.js로 실행합니다. 통합 테스트와 [벤치마크](bench/run.py)에는 Docker와 Python 3.9 이상이 필요합니다. 아래 벤치마크 명령은 차례로 Node.js 라이브러리, SDK 5종, 단건·일괄 처리, Rust 샤드 4개 구성을 측정합니다.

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

## 로드맵

Redis·Dragonfly 지원, 발행 대기 작업을 PostgreSQL이나 S3에 보관하는 아웃박스, 장기 미처리 작업용 보관 어댑터, 지원 환경에서의 LuaJIT 적용을 검토합니다.
