# BIG MEMORY 2

複数のブラウザのメモリを WebRTC で束ねて提供する NBD サーバー。主な用途は swap。
ブラウザ（ドナー）側で配信ページを開いて Start を押すと、選択した容量（64/128/256/512 MiB）の `Uint8Array` を貸し出す。
コーディネーター（この Rust バイナリ）はそれらのメモリ上に 4 KiB ページ単位のブロックデバイスを構築し、NBD として公開する。

データは揮発性であり、暗号化・チェックサム・認証はいずれも備えていない。永続性や処理の進行も保証せず、読み出せない場合は EIO を返す（ただし誤ったデータは返さない）。
HTTP は内部ネットワーク上、またはアクセス制御付きプロキシの背後に配置すること。NBD はループバック限定。

## しくみ

- 4 KiB ページ単位で管理する。全バイトが同じ値のページはメタデータのみ保持し、それ以外は LZ4 で圧縮する（十分に縮まない場合は無圧縮）。
- Reed-Solomon 符号（4+4 固定）を用いる。ページごとに異なる 4〜8 台のドナーへ 1 シャードずつ配置し、そのうち任意の 4 個が揃えば復元できる。
  接続中のドナーが 4 台未満のときは新規書き込みが EIO になる。欠けたシャードは、残存シャードが少ないページから順に、バックグラウンドで他のドナーへ同じシャード番号で補完する。
- 書き込みは毎回新しい世代番号と新しいスロットを割り当てる。各シャード先頭 8 バイトに世代番号を持たせて古いデータを弾く。
  4 + ⌈(配置数 − 4) / 2⌉ 個の ACK が返った時点でコミットし、残りの書き込みはバックグラウンドで完了を待つ。上書きされた古い世代の未送信分は破棄する。
- 読み込みは有効な全シャードへ同時にリクエストを送り、先に揃った 4 個から復元する（再送なしのチャネルを使い、必要に応じてアプリケーション側で再送する）。
- 切断されたドナーは猶予時間のあいだ状態を保持し、同じページが再接続すればそのまま再開する。Stop ボタンの押下やタブを閉じた場合は即座に破棄される。

## ビルドと起動

```sh
cargo build --release
BIGMEM2_HTTP=0.0.0.0:8793 target/release/bigmem2      # ブラウザで http://<host>:8793/bigmem2/ を開いて Start
```

| 環境変数 | デフォルト | 説明 |
|---|---|---|
| `BIGMEM2_HTTP` | `127.0.0.1:8793` | HTTP 待ち受けアドレス（ドナーページ・シグナリング・状態 API） |
| `BIGMEM2_NBD` | `127.0.0.1:10810` | NBD 待ち受けアドレス（ループバック以外を指定しないこと） |
| `BIGMEM2_DEVICE_MIB` | `1024` | 仮想デバイス容量（MiB、シンプロビジョニング） |
| `BIGMEM2_GRACE_SECS` | `60` | 切断されたドナーの再接続を待つ猶予時間（秒） |
| `BIGMEM2_OP_TIMEOUT_MS` | `10000` | 1 回の読み書き操作のタイムアウト（ミリ秒） |
| `BIGMEM2_RTC_UDP` | `0.0.0.0:0` | WebRTC の UDP 待ち受けアドレス（`IP:PORT` または `IP:LO-HI`、カンマ区切り） |
| `BIGMEM2_RTC_PUBLIC_IP` | なし | ICE の host 候補として通知する公開 IP（1:1 NAT・ポート転送用） |
| `BIGMEM2_ICE_SERVERS` | `[]` | `RTCIceServer` の JSON 配列（STUN/TURN）。ドナーページにも同じ設定が渡される |
| `RUST_LOG` | `info` | ログレベル |

ドナーからコーディネーターへ UDP が到達できる必要がある。NAT の内側にある場合は STUN（対称型 NAT の場合は TURN）を `BIGMEM2_ICE_SERVERS` に指定する。

## 外部インターフェース

HTTP（`BIGMEM2_HTTP`）:
- `GET /bigmem2/` ドナーページを配信する。
- `POST /bigmem2/offer` `{token, mib, label, offer}` を受け取り、answer（`RTCSessionDescription` の JSON）を返す（non-trickle ICE）。
  `token` はページ読み込みごとに生成するランダム文字列（16〜64 文字）で、同じ `token` での再接続は既存ドナーの再開扱いとなる。`mib` は 64/128/256/512 のいずれか。
- `GET /bigmem2/api/status` クラスター状態の JSON を返す（ドナー一覧、ページ数、有効シャード数ごとのページ分布、修復待ち件数、エラー数など）。

WebRTC: ドナーページ側から DataChannel を 2 本開く。`rel`（信頼性あり・順序保証なし）で書き込みと JSON 制御メッセージ（`welcome` / `status` / `bye` / `path`）を、
`lossy`（順序保証なし・`maxRetransmits: 0`）で読み込みを行う。バイナリフレームはビッグエンディアンで
`op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload`（`READ=1` / `WRITE=2`）、応答は `op | 0x80` として同じチャネルに返す。

NBD（`BIGMEM2_NBD`）: fixed newstyle、デフォルトのエクスポートのみ対応、Simple Reply（単純応答）形式。`READ` / `WRITE` / `FLUSH` / `TRIM` / `WRITE_ZEROES` をサポートし、
1 接続上で複数リクエストを並行処理する。オフセットと長さは 4 KiB 境界・倍数のみ受け付ける（最小ブロックサイズ 4096 を通知し、それ以外は `EINVAL`）。
`WRITE` はコミット完了後に応答するため、`FLUSH` は即座に成功を返す。エラーは `EIO`（読み書き不可）、`ENOSPC`（範囲外への書き込み）、`EINVAL`。

## swap として使う例（使い捨ての Linux 環境限定・普段使いのホストでは実行しないこと）

コーディネーターと NBD クライアントを同じマシン上で動かし、ドナーを 4 台以上接続したうえで実行する:

```sh
sudo modprobe nbd
sudo nbd-client -b 4096 -t 30 127.0.0.1 10810 /dev/nbd0
sudo mkswap /dev/nbd0 && sudo swapon /dev/nbd0
# 終了（解除）
sudo swapoff /dev/nbd0 && sudo nbd-client -d /dev/nbd0
```

## テスト

```sh
cargo test --release                            # 決定論的テスト（擬似ドナー + Tokio の仮想時間）、1 秒未満
cargo build --release && node scripts/smoke-test.mjs   # 実ブラウザを使ったスモークテスト（約 12 秒）
```

スモークテストには `google-chrome`（ヘッドレス）、Node.js 22 以降、`python3`、および libnbd の Python バインディング（`nbd`）が必要。
テスト専用ポート（HTTP 28793 / NBD 28810）でコーディネーターと 5 タブを起動し、4 MiB の書き込み・読み込みを行ったあと、1 タブを切断しても読み出せることと、新しいタブを追加すると欠けたシャードが修復されることを確認する。
