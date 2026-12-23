![Tammar](assets/tammar.png)

[English](README.md) · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · **日本語**

# Tammar · Valkey ジョブキュー

Tammar は Valkey を使うバックグラウンドジョブキューです。Node.js から一度登録したジョブを、Go と Python のサービスが別々のコンシューマーグループで処理できます。

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

[Node.js で始める](#nodejs-で始める) · [機能と API](#機能と-api) · [ベンチマーク](#ベンチマーク)

## Node.js で始める

Node.js 22.x では 22.15 以上、それ以降では 23.8 以上を使います。`VALKEY_URL` に Valkey 9 の接続先を設定するか、[ローカルで Valkey を起動](docs/guide.md#run-locally)してください。

```sh
npm install git+https://github.com/junyeongCHOI/tammar.git#v1.10.0
```

以下のコードを `demo.mjs` に保存して `node demo.mjs` を実行します。`workers` グループがキュー 1 を購読し、登録したジョブを処理して `HELLO` と表示します。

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

## 機能と API

Node.js と Bun の `Queue` で使う主なメソッドと設定です。例の `lane` はキューを識別する番号です。他の言語については [SDK 別ガイド](sdk/README.md)をご覧ください。

| 機能 | API と設定 | 動作 |
| --- | --- | --- |
| [購読設定](docs/guide.md#delivery) | `createConsumerGroup`, `setConsumerFilters` | 登録前にグループを作成し、受け取るジョブの種類を指定します。 |
| [単件・一括登録](docs/guide.md#bulk-delivery) | `publishEvent`, `publishEvents` | 一度に最大1,000件を登録できます。一括登録では新規登録数を返します。 |
| [必須の購読グループ](docs/guide.md#required-consumer-groups) | `requiredGroups` | 指定したグループが未登録の場合やフィルターが一致しない場合は、単件・一括ともに登録を拒否します。ワーカーは後から起動できます。 |
| [予約実行](docs/guide.md#delivery) | `scheduledAt`, `{ scheduled: true }` | 時刻を `Date` で指定し、即時ジョブとは別に取得します。有効期間は予約時刻から始まります。 |
| [自動処理](docs/guide.md#automatic-workers-and-shutdown) | `processEvents`, `runEventWorkers` | `processEvents` は1回分を処理し、`runEventWorkers` は取得を続けます。処理が失敗しても止まらず、`maxInFlight` で同時に保持する件数を制限できます。どちらも成功時に完了を通知します。 |
| [手動処理](docs/guide.md#delivery) | `consumeEvents`, `ackEvents`, `failEvents` | 受信ごとに発行される `receipt` で成功または失敗を通知します。 |
| [連続処理](docs/guide.md#packed-batch-turns) | `turnEvent`, `turnEventBlocks` | 前回の完了通知と次のジョブまたはブロックの取得を1回の呼び出しで行います。 |
| [複数購読の一括取得](docs/guide.md#co-located-subscriptions) | `fanoutGroups`, `consumeFanoutBlocks` | 同じ本文を一度だけ読み、完了は購読ごとに管理します。 |
| [再試行](docs/guide.md#delivery) | `maxRetries`, `deadLetters`, `redriveEvents` | 自動再試行は既定で0回です。最終的に失敗したジョブは有効期限内なら ID で再投入できます。 |
| [レート制限](docs/guide.md#rate-limits-and-storage) | `setConsumerRate`, `setGroupRate` | 購読ごとに取得量を制限するか、複数のキューで上限を共有します。ジョブごとの大きさ（`cost`）でも数えます。 |
| [公平な取得](docs/fairness.md) | `fairKey`, `cost`, `{ fair: true }` | 1人の顧客のジョブが溜まっても、顧客ごとに順番に処理します。ジョブの大きさに応じて配分し、顧客の事前登録は不要です。 |
| [一時停止と再開](docs/guide.md#group-edits-under-load) | `pauseConsumerGroup`, `resumeConsumerGroup` | 新たな取得を止めても、受信済みのジョブは完了できます。 |
| [分散処理](docs/guide.md#automatic-workers-and-shutdown) | `shards`, `workerGroup`, `assignedShards` | ジョブを複数のシャードに分散し、ワーカーの担当シャードを確認します。 |
| [S3 アーカイブ](docs/archive.md#restoring-on-resume) | `setRetention`, `resumeConsumerGroup` | `S3ArchiveSink` で停止中のジョブを保管し、再開時に `{ restore: true }` で復元します。 |
| [データ消失時の復旧](docs/guide.md#saving-waiting-jobs-to-s3) | `persistence`, `S3PersistenceStore` | 長く待機しているジョブを S3 に保存し、シャードのデータ消失時にワーカーが復元します。 |
| [状態確認と終了](docs/guide.md#rate-limits-and-storage) | `storageStats`, `flush`, `close` | 待機・失敗件数の確認、登録処理の完了待ち、接続の終了に使います。 |

## アーキテクチャ

- **配信** — 同じグループのワーカーはジョブを分担します。各グループが完了確認（ACK）、再試行、失敗を個別に管理します。ACK の既定の期限は15分です。
- **保存** — SDK は UUID で保存先のシャードを選び、条件が合うジョブを最大64件ずつまとめます。サイズが小さくなる場合は Zstandard で圧縮します。複数のグループが購読しても、本文は1つだけ保存します。
- **重複登録の防止** — 再試行には元と同じ ID と内容を使ってください。既定では全グループの処理完了からさらに1分間、ID を保持します。[外部処理の二重実行対策](docs/reliability.md)は別途必要です。

[シャードとワーカーの割り当て](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [セキュリティ](SECURITY.md)

## ベンチマーク

Valkey の4シャード構成で行った2回のローカル測定で、Rust は登録から最後の ACK まで **毎秒293万件と189万件** を処理しました。

以下の SDK 比較では、発行側、受信側、Valkey 各1台を別々のコンテナで実行しました。各コンテナの上限は 1 vCPU、メモリ 1 GiB です。

| SDK | 即時（件/秒） | 予約（件/秒） |
| :--- | ---: | ---: |
| Go | **969,403** | 779,022 |
| Rust | 960,413 | **860,076** |
| Bun | 831,333 | 769,263 |
| Node.js | 799,762 | 688,376 |
| Python | 638,047 | 505,817 |

本文は32バイトで、1,000件ずつ登録しました。1回あたり16,000件を処理し、15回の中央値を示しています。予約ジョブにはすでに到来した67通りの時刻を指定しました。

<details>
<summary>SDK の測定条件と4シャードの結果</summary>

ローカルの Linux arm64 上で Valkey 9.2.2 とコンシューマーグループを1つ使用し、ループバックで通信しました。Node.js と Bun はネイティブモジュールを使いました。ウォームアップ後、事前に用意した各ジョブの ID と本文を照合してから ACK を返しました。処理済み ID の保持期間は1分です。期限切れの履歴の削除、永続化、定期メンテナンス、アプリケーションの処理時間は含みません。レート制限は無効にしました。

Rust の4シャード構成では、2回のテストで即時ジョブを **毎秒2,931,188件** と **毎秒1,888,618件** 処理しました。それぞれ1回256,000件を20回測定した中央値です。シャードごとに発行側、受信側、Valkey を1つずつ配置し、計12コンテナに同じリソース制限を適用しました。12コンテナで 10 vCPU の Docker ホストを共有し、ID はシャードごとに事前に割り当てました。どちらも短時間の測定で、本番の処理能力は本文の大きさ、通信遅延、永続化の設定によって変わります。

Node.js 22.23.2 · Bun 1.4.5 · Go 1.25.14 · Python 3.12.16 · Rust 1.100.1

</details>

<details>
<summary>Node.js ジョブキューの比較（Tammar 1.2.0）</summary>

| ライブラリ | 即時（件/秒） | 発行側（MiB） | 受信側（MiB） |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

同じ3コンテナで、共通の ID と32バイトのテキストを使って1,000件ずつ登録しました。どのライブラリも処理済みジョブを即時削除しました。処理件数は1回16,000件、15回の中央値です。メモリは各プロセスの常駐メモリの最大値です。

Tammar は最大1,000件をまとめて取得し、一括で完了を通知しました。Bee-Queue と BullMQ は64件を並行処理し、1件ずつ完了を通知しました。

</details>

### 1件ずつ発行した場合の性能

1.7.0 に含まれる最適化を適用した Rust SDK は、ローカル測定で **毎秒16,662件** を発行しました。1.5.0 の毎秒16,473件から 1.15% 向上しました。発行側は1台で、32バイトのジョブを1つの Valkey シャードに1件ずつ送信しました。消費者グループを1つ登録し、ワーカーは起動せず、各バージョンで24回、合計241,920件を測定しました。

5つの SDK すべてで [`--publish-only`](docs/benchmarks.md#single-publishes-without-a-consumer) を使って発行だけを測定できます。`total_jobs_s` は総件数を総測定時間で割った値、`median_jobs_s` は各測定区間の毎秒発行件数の中央値です。

[テストとベンチマークの実行方法](docs/benchmarks.md)

## ロードマップ

Redis と Dragonfly への対応、PostgreSQL または S3 を使ったアウトボックス、長時間未処理のジョブ向けのカスタム保管先、対応環境での LuaJIT を検討しています。
