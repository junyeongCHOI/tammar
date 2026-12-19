![Tammar](assets/tammar.png)

[English](README.md) · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · **日本語**

# Tammar · Valkey ジョブキュー

**Millions of jobs/sec. Ready to scale.**<br>
Valkey. Packed jobs. Native speed.

Tammar は Valkey でバックグラウンドジョブを処理するキューです。ジョブを一度登録すれば、言語の異なるワーカーがグループごとに独立して処理できます。

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

[ローカルの短時間テスト](#ベンチマーク)では、本文が32バイトのジョブを使い、登録から最後の処理確認まで **毎秒293万件** を記録しました。Valkey の4つのシャードに、Rust の発行側と受信側を1つずつ配置した構成です。

## アーキテクチャ

- **登録** — SDK は UUID で保存先のシャードを選び、条件が合うジョブを最大64件ずつまとめます。サイズが小さくなる場合は Zstandard で圧縮します。複数のグループが購読しても、本文は1つだけ保存します。
- **受信** — 同じグループのワーカーはジョブを分担します。グループごとに種類を絞り込み、処理確認、再試行、失敗したジョブを個別に管理します。Valkey はジョブの取得時に共有レート制限を適用します。
- **予約** — 即時ジョブと予約ジョブは別々に取得します。予約ジョブの有効期間は指定時刻から始まります。キューグループの一時停止と再開、[停止中のジョブの S3 保管](docs/archive.md)と再開時の復元にも対応します。必要に応じて[長く待っているジョブを S3 に保存](docs/guide.md#saving-waiting-jobs-to-s3)し、データ消失後に復元できます。

既定では、全グループの処理が完了してからさらに1分間、同じ ID の重複登録を防ぎます。登録の再試行には元の ID を使ってください。[外部処理の二重実行対策](docs/reliability.md)は別途必要です。

[シャードとワーカーの割り当て](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [セキュリティ](SECURITY.md)

## Node.js で始める

`VALKEY_URL` に Valkey 9 の接続先を設定するか、[ローカルで Valkey を起動](docs/guide.md#run-locally)します。Node.js 22.x では 22.15 以上、それ以降では 23.8 以上を使います。以下のコードを `demo.mjs` に保存し、`node demo.mjs` を実行すると `HELLO` と表示されます。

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

## ベンチマーク

**発行側、受信側、Valkey を各1台**、それぞれ 1 vCPU、メモリ 1 GiB の独立したコンテナで実行しました。ジョブの登録開始から最後の処理確認（ACK）までの処理件数です。

### Valkey 1台での SDK 比較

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

### Node.js ジョブキューの比較

| ライブラリ | 即時（件/秒） | 発行側（MiB） | 受信側（MiB） |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

同じ3コンテナで、共通の ID と32バイトのテキストを使って1,000件ずつ登録しました。どのライブラリも処理済みジョブを即時削除しました。処理件数は1回16,000件、15回の中央値です。メモリは各プロセスの常駐メモリの最大値です。

Tammar は最大1,000件をまとめて取得し、一括で完了を通知しました。Bee-Queue と BullMQ は64件を並行処理し、1件ずつ完了を通知しました。

<details>
<summary>テストとベンチマークの実行方法</summary>

[単体テスト](test/)には Node.js を使います。結合テストと[ベンチマーク](bench/run.py)には Docker と Python 3.9 以上も必要です。下のベンチマークは順に Node.js のライブラリ、5つの SDK、単発と一括の処理、Rust の4シャード構成を測定します。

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

## ロードマップ

Redis と Dragonfly への対応、PostgreSQL または S3 を使ったアウトボックス、長時間未処理のジョブ向けのカスタム保管先、対応環境での LuaJIT を検討しています。
