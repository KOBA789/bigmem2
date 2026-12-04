# BIG MEMORY 2

ブラウザ群のメモリを WebRTC で束ねた NBD サーバー。主な用途は swap。
ブラウザ（ドナー）は配信されるページを開いて Start を押すと、選んだ大きさ（64/128/256/512 MiB）の Uint8Array を貸し出す。
コーディネーター（この Rust バイナリ）はその上に 4 KiB ページのブロックデバイスを作り、NBD で提供する。

揮発性で、暗号化・チェックサム・認証はない。耐久性も前進も保証せず、読めないときは EIO（間違ったデータは返さない）。
HTTP は内部ネットワークか、アクセス制御付きのプロキシの後ろに置くこと。NBD はループバックのみ。

## しくみ

- 4 KiB ページ。全バイト同じページはメタデータだけ、それ以外は LZ4（縮まなければ無圧縮）。
- Reed-Solomon 4+4 固定。ページごとに 4〜8 台の別々のドナーに 1 シャードずつ置き、任意の 4 個で読める。
  生きたドナーが 4 台未満なら新しい書き込みは EIO。欠けたシャードは後で空いているドナーに同じ番号で足す
  （生き残りが少ないページから、背景で）。
- 書き込みは毎回新しい世代・新しいスロット。シャード先頭 8 バイトの世代で古いデータを弾く。
  4 + ⌈(置いた数−4)/2⌉ 個の ACK でコミットし、残りは背景で完了を待つ。上書きされた世代の未送信分は捨てる。
- 読みは生きたシャード全部に同時に要求し、先に揃った 4 個で復元する（再送なしのチャネル、アプリ側で再送）。
- 切れたドナーは猶予時間のあいだ保持し、同じページが戻ればそのまま再開する。Stop・タブを閉じると即座に失う。

## ビルドと起動

```sh
cargo build --release
BIGMEM2_HTTP=0.0.0.0:8793 target/release/bigmem2      # ブラウザで http://<host>:8793/bigmem2/ を開いて Start
```

| 環境変数 | 既定 | 意味 |
|---|---|---|
| `BIGMEM2_HTTP` | 127.0.0.1:8793 | ドナーページ・シグナリング・状態 |
| `BIGMEM2_NBD` | 127.0.0.1:10810 | NBD（ループバック以外にしないこと） |
| `BIGMEM2_DEVICE_MIB` | 1024 | デバイス容量（シンプロビジョニング） |
| `BIGMEM2_GRACE_SECS` | 60 | 切れたドナーを待つ時間 |
| `BIGMEM2_OP_TIMEOUT_MS` | 10000 | 1 回の読み・書きの上限 |
| `BIGMEM2_RTC_UDP` | 0.0.0.0:0 | WebRTC の UDP 待ち受け。`IP:PORT` か `IP:LO-HI`、カンマ区切り |
| `BIGMEM2_RTC_PUBLIC_IP` | なし | host 候補として広告する IP（1:1 NAT・ポート転送） |
| `BIGMEM2_ICE_SERVERS` | `[]` | RTCIceServer の JSON 配列（STUN/TURN）。ページにも同じものが渡る |
| `RUST_LOG` | info | ログ |

ドナーからコーディネーターの UDP に届くこと。NAT の内側なら STUN（対称型 NAT には TURN）を `BIGMEM2_ICE_SERVERS` に。

## 外部インターフェース

HTTP（`BIGMEM2_HTTP`）:
- `GET /bigmem2/` ドナーページ。
- `POST /bigmem2/offer` `{token, mib, label, offer}` → answer（RTCSessionDescription の JSON）。non-trickle。
  token はページを開くたびに作る乱数（16〜64 文字）で、同じ token の再接続は再開扱い。mib は 64/128/256/512。
- `GET /bigmem2/api/status` 状態の JSON（ドナー一覧、ページ数、ページごとの生きたシャード数、修復待ち、エラー数など）。

WebRTC: ページが DataChannel を 2 本開く。`rel`（信頼性あり・順序なし）で書き込みと JSON 制御（welcome / status / bye / path）、
`lossy`（順序なし・maxRetransmits 0）で読み込み。バイナリフレームはビッグエンディアンで
`op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload`、READ=1 / WRITE=2、応答は op|0x80 を同じチャネルに返す。

NBD（`BIGMEM2_NBD`）: fixed newstyle、既定のエクスポートのみ、単純応答。READ / WRITE / FLUSH / TRIM / WRITE_ZEROES、
1 接続で並行処理。要求は 4 KiB の倍数・境界のみ（最小ブロックサイズ 4096 を通知、それ以外は EINVAL）。
WRITE はコミット後に応答するので FLUSH はすぐ返る。エラーは EIO（読めない・書けない）、ENOSPC（範囲外の書き込み）、EINVAL。

## swap の例（使い捨ての Linux で。普段使いのホストではやらない）

コーディネーターと NBD クライアントを同じマシンに置き、ドナーを 4 台以上つないでから:

```sh
sudo modprobe nbd
sudo nbd-client -b 4096 -t 30 127.0.0.1 10810 /dev/nbd0
sudo mkswap /dev/nbd0 && sudo swapon /dev/nbd0
# 終わり
sudo swapoff /dev/nbd0 && sudo nbd-client -d /dev/nbd0
```

## 試験

```sh
cargo test --release                            # 決定的テスト（偽ドナー + Tokio の停止時間）、1 秒未満
cargo build --release && node scripts/run.mjs   # 実ブラウザのスモーク試験（約 12 s）
```

スモーク試験は google-chrome（ヘッドレス）、Node 22 以降、python3 と libnbd の Python バインディング（`nbd`）を使う。
自前のポート（HTTP 28793 / NBD 28810）でコーディネーターと 5 タブを起動し、4 MiB を書いて読み、1 タブを落として読み、
新しいタブに欠けたシャードが足されるのを確かめる。
