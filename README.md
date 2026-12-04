# BIG MEMORY 2

ブラウザのタブが貸し出すメモリ（TypedArray）を集めて、1 つの NBD ブロックデバイスにするデモ。
データは消えてよい実験用のものだけを扱う（暗号化・チェックサムなし。耐久性も前進も保証しない。可用性を優先する）。

```
ブラウザ（ドナー, Uint8Array 64/128/256/512 MiB）
   │ HTTP POST /bigmem2/offer（シグナリング 1 往復, non-trickle）
   ⇅ WebRTC DataChannel × 2（UDP, ICE/DTLS/SCTP）
   │   rel   : 信頼性あり・順序なし … 書き込み、JSON 制御（welcome / status / bye）
   │   lossy : 順序なし・maxRetransmits 0 … 読み込み（アプリ側でタイムアウト再送）
bigmem2 コーディネーター（Rust, スター型, webrtc-rs 0.21.2）
   ⇅ NBD 127.0.0.1:10810（ループバックのみ。公開しない）
NBD クライアント（libnbd / nbdcopy / 使い捨てゲストの nbd-client）
```

親ディレクトリの webrtc-nbd-demo（元の PoC）とは別クレートで、そちらは変更していない。
WebSocket をデータ転送に使った最初の版は git の 4c75034 に残してある（削除済み）。

## しくみ

- **ページ**: 4 KiB 単位。全バイト同じページ（ゼロ含む）はメタデータだけで保持する（ドナーに送らない）。
  それ以外は LZ4 で圧縮し、1/16 以上縮まなければ無圧縮。
- **Reed-Solomon（ページごと）**: 圧縮後のバイト列を k 個のデータシャードに分け、m 個のパリティを足して、別々のドナーに 1 個ずつ置く。
  形は書いた時点で使えるドナー数 n で決める: 1→1+0, 2→1+1, 3→1+2, 4→2+2, 5→2+3, 6→3+3, 7→3+4, 8 以上→4+4。
  可用性優先なので m ≥ k。ブラウザ 1 台でも動く（1+0）。
- **世代**: ページを書くたびに新しい世代 ID を振り、新しいスロットに書く（既存シャードは上書きしない）。
  k 個以上のドナーから ACK が来てからページ表を切り替える（コミット）。古い世代のスロットは、
  読み込み中の要求が使い終わるまで（操作タイムアウトの 2 倍）待ってから解放する。
- **書き込み**: 全シャードを rel チャネル（信頼性あり・順序なし）で送り、k 個の ACK が揃ったら残りを最大 1.5 秒
  （`BIGMEM2_WRITE_GRACE_MS`）待ってコミットする。webrtc-rs の SCTP は再送タイマーの最小値が 1 秒なので、それより長く待たないと
  パケット 1 個の損失でシャードが欠けたままコミットされる（5 % 損失の試験で実測。下記）。順序なしにしたのは、
  書き込みは互いに独立（世代ごとに別スロット）で、順序ありだと 1 個の損失が後続すべてを止めるため。
  k 個に届かなければ別のドナー組で 1 回やり直し、だめなら EIO。
- **読み込み（部分信頼性）**: lossy チャネル（順序なし・再送なし）で、生きているシャードのうち k+1 個に並行で要求し、
  先に返った k 個で復元する。要求か応答が落ちたら新しい id で再送する。再送までの時間はドナーごとに、初回要求の応答時間の
  平滑値 × 4（50 ms〜2 s、`BIGMEM2_LOSSY_RTO_MIN_MS` / `_MAX_MS`）。混雑で応答が遅れても再送の嵐にならない。
  シャードが失敗するか 300 ms（`BIGMEM2_HEDGE_MS`）経っても k 個揃わなければ残りのシャードにも要求する（ヘッジ）。
  操作タイムアウト（5 s）までに k 個集まらなければ EIO（間違ったデータは返さない）。
- **切断と猶予**: ピア接続が切れた（disconnected / failed / closed）ドナーは 60 秒（`BIGMEM2_GRACE_SECS`）猶予中になる。
  同じページが新しいピア接続で戻れば（同じ token）、メモリはそのままなので再開するだけで修復はいらない。
  Stop やタブを閉じた場合（rel で bye）は猶予なしで即座に失ったとみなす。
- **修復の優先順位**: 毎秒ページ表を走査し、余裕（生きているシャード数 − k）が小さい順に修復する。
  失ったシャードがあるページは修復。猶予中のシャードしか欠けていないページは、もう 1 台失えば読めなくなる場合だけ修復。
  ドナーが増えて最適な形が変わったページは最低優先度で作り直す（例: 1 台目で書いた 1+0 を 4+4 に）。
  空きが 4+4 の小さいスロットに細切れになっていて最適な形が入らないときは、k=4 の形（例: 7 台なら 4+3）に退避する。
  修復は「読んで、新しい世代として書き直す」。その間にページが書き換わっていたら捨てる。
- **帯域と空き容量の上限**: ドナーごとの同時要求は 256 まで。修復は毎秒 500 ページ（`BIGMEM2_REPAIR_PPS`）・同時 8 ページまで。
  通常の書き込みは各ドナーの 10%（`BIGMEM2_RESERVE`）を空けておき、修復だけがそこを使える。配置は空きの多いドナー順。
- **スロット割り当て**: コーディネーターが各ドナーの配列を 256 バイト刻みのサイズクラスで管理する。ブラウザは
  「オフセットに書く・読む」だけの単純な配列。
- **NBD**: fixed newstyle、単純応答。READ/WRITE/FLUSH/TRIM/WRITE_ZEROES。1 接続の要求を並行に処理する。
  WRITE はコミット後に応答するので FLUSH はすぐ返す。デバイスは 1 GiB（`BIGMEM2_DEVICE_MIB`、シンプロビジョニング）。

フレーム（DataChannel バイナリ, ビッグエンディアン）: `op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload`。
READ=1 / WRITE=2、応答は op|0x80 で、要求が来たチャネルに返す。シグナリングは
`POST offer {token, mib, label, offer}` → answer（JSON の RTCSessionDescription）。
token はページを開くたびに新しく作る（再読み込みは別ドナー扱い）。

## 設定（環境変数）

| 変数 | 既定 | 意味 |
|---|---|---|
| `BIGMEM2_HTTP` | 127.0.0.1:8793 | ページ・シグナリング・状態（`/bigmem2/`）。リバースプロキシの下に置ける |
| `BIGMEM2_NBD` | 127.0.0.1:10810 | NBD。ループバック以外にしないこと |
| `BIGMEM2_ICE_SERVERS` | `[]` | RTCIceServer の JSON 配列。ページにも同じものが埋め込まれる（STUN/TURN） |
| `BIGMEM2_RTC_UDP` | 0.0.0.0:0 | WebRTC の UDP 待ち受け。`IP:PORT` か `IP:LO-HI`（ピアごとに空きポート） |
| `BIGMEM2_RTC_PUBLIC_IP` | なし | host 候補として広告する IP（1:1 NAT・クラウド VM・ポート転送） |
| `ACCESS_ISSUER` / `ACCESS_AUD` / `ALLOWED_ORIGINS` | 必須 | Cloudflare Access の JWT 検証と Origin 検査。`BIGMEM2_NOAUTH=1` でローカル試験のみ無効化 |
| `BIGMEM2_DEVICE_MIB` ほか | 1024 | デバイス容量、猶予、タイムアウト、再送、修復速度（`src/main.rs` の `env(...)` 参照） |

## 外部で動かすための条件

ドナーとコーディネーターの間に UDP が通ること。どこで動かすかは自由で、aispace は開発環境にすぎない。

- **公開 IP を持つホスト**（クラウド VM など）: `BIGMEM2_RTC_UDP=0.0.0.0:40000-40100` などとし、その UDP 範囲を
  ファイアウォールで開ける。1:1 NAT なら `BIGMEM2_RTC_PUBLIC_IP` に公開 IP。STUN/TURN なしで直接つながる。
- **NAT 内のホスト**: `BIGMEM2_ICE_SERVERS` に STUN を入れて server-reflexive 候補を出す。2026-12-04 に aispace から
  測定したところ、1 つのローカル UDP ポートが Google STUN と Cloudflare STUN の両方に同じ公開アドレス・ポートで見えた
  （エンドポイント非依存マッピング）。この種の NAT は穴あけが効く。ドナー側が対称型 NAT（一部の携帯回線の CGNAT）だと
  STUN だけでは通らないので TURN が要る。
- **TURN**: 既存の TURN サーバーはこの環境にない。必要なら coturn を公開ホストに置くか、マネージド TURN
  （Cloudflare Realtime TURN など、API キーが必要）を使い、資格情報を `BIGMEM2_ICE_SERVERS` に入れる。
- **シグナリング経路**: ページと `POST offer` が届けば何でもよい（ここでは Cloudflare Tunnel + Access + nginx）。
  データは載らないので帯域は不要。

## aispace での常駐（開発用の公開経路）

- URL: **https://aipages.k789.me/bigmem2/** （Cloudflare Access のログインが必要）。サイズを選んで Start。
  画面の「WebRTC 経路」に選ばれた候補の種類（host / srflx / prflx / relay）と RTT が出る。コーディネーターのログにも残る。
- systemd ユーザーサービス `bigmem2.service`（linger 有効）。ユニット: `deploy/bigmem2.service` → `~/.config/systemd/user/`。
  設定: `~/.config/bigmem2/bigmem2.env`（0600。ACCESS_ISSUER / ACCESS_AUD / ALLOWED_ORIGINS）。
- nginx: `deploy/nginx-bigmem2.conf` の `location ^~ /bigmem2/` を `/etc/nginx/sites-available/aipages` に追加
  （元ファイルは `aipages.bak-20261204-bigmem2`）。HTTP だけが通る。サービス側でも JWT と Origin を検証する。
- NBD は 127.0.0.1:10810 だけ。外には出さない。

```sh
cd ~/src/webrtc-nbd-demo/bigmem2
cargo build --release && systemctl --user restart bigmem2   # 更新
journalctl --user -u bigmem2 -f                              # 接続・経路（"path"）・修復のログ
systemctl --user disable --now bigmem2                       # 止める
python3 scripts/check.py nbd://127.0.0.1:10810 write 7 0 8192    # 32 MiB 書く（ホストでは swap にしない）
python3 scripts/check.py nbd://127.0.0.1:10810 verify 7 0 8192   # 読んで照合
```

aispace ホストでは swap を有効にしないこと。swap の実験は使い捨てゲストの中で、コーディネーターと NBD クライアントを同じゲストに置いて行う。

## 実験

```sh
cd ~/src/webrtc-nbd-demo/bigmem2
cargo test --release            # codec: 全形・最悪の欠損で往復
node scripts/run.mjs            # ヘッドレス Chrome 8 タブ × 64 MiB、ログは logs/<時刻>/result.txt
LOSS=5 node scripts/run.mjs     # 同じ試験を、ループバックが 5 % のパケットを落とす使い捨てネットワーク名前空間で
swaptest/build-initrd.sh && node swaptest/run.mjs   # 使い捨て KVM ゲストで swap（下記）
```

`LOSS` は `unshare -rn`（非特権のユーザー + ネットワーク名前空間）の中で `tc qdisc ... netem loss` を自分専用の lo に掛ける。
ホストのネットワーク設定には触れない。

`run.mjs` は別ポート（HTTP 28793 / NBD 28810、認証なし、ループバック）で自前のコーディネーターを起動するので、常駐サービスには触れない。
ページの種類は 4 種類の繰り返し（乱数 / 文章（圧縮が効く） / 同値埋め / 1 KiB 乱数 + ゼロ）。

RESULTS_WEBRTC
