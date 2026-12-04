# BIG MEMORY 2

ブラウザのタブが貸し出すメモリ（TypedArray）を集めて、1 つの NBD ブロックデバイスにするデモ。
データは消えてよい実験用のものだけを扱う（暗号化・チェックサムなし。耐久性も前進も保証しない。可用性を優先する）。

```
スマホ/PC のブラウザ（ドナー, Uint8Array 64/128/256/512 MiB）
   ⇅ WebSocket  wss://aipages.k789.me/bigmem2/ws  (Cloudflare Access → nginx → 127.0.0.1:8793)
bigmem2 コーディネーター（Rust, スター型）
   ⇅ NBD 127.0.0.1:10810（ループバックのみ。公開しない）
NBD クライアント（libnbd / nbdcopy / 使い捨てゲストの nbd-client）
```

親ディレクトリの webrtc-nbd-demo とは別クレートで、既存コードは変更していない。
WebRTC ではなく WebSocket にしたのは、VM が NAT 内にあり、外のスマホから UDP で届く経路（STUN/TURN）がないため。
WebSocket なら既存の公開 HTTPS 経路（Cloudflare Tunnel + Access）をそのまま通れる。

## しくみ

- **ページ**: 4 KiB 単位。全バイト同じページ（ゼロ含む）はメタデータだけで保持する（ドナーに送らない）。
  それ以外は LZ4 で圧縮し、1/16 以上縮まなければ無圧縮。
- **Reed-Solomon（ページごと）**: 圧縮後のバイト列を k 個のデータシャードに分け、m 個のパリティを足して、別々のドナーに 1 個ずつ置く。
  形は書いた時点で使えるドナー数 n で決める: 1→1+0, 2→1+1, 3→1+2, 4→2+2, 5→2+3, 6→3+3, 7→3+4, 8 以上→4+4。
  可用性優先なので m ≥ k。ブラウザ 1 台でも動く（1+0）。
- **世代**: ページを書くたびに新しい世代 ID を振り、新しいスロットに書く（既存シャードは上書きしない）。
  k 個以上のドナーから ACK が来てからページ表を切り替える（コミット）。古い世代のスロットは、
  読み込み中の要求が使い終わるまで（操作タイムアウトの 2 倍）待ってから解放する。
- **読み込み**: 生きているシャードのうち k+1 個に並行で要求し、先に返った k 個で復元する。
  失敗が出るか 300 ms 経っても揃わなければ残りにも要求する（ヘッジ）。k 個集まらなければ EIO（間違ったデータは返さない）。
- **切断と猶予**: WebSocket が切れたドナーは 60 秒（`BIGMEM2_GRACE_SECS`）猶予中になる。同じページが再接続すれば
  メモリはそのままなので再開するだけで修復はいらない。Stop やタブを閉じた場合（bye）は猶予なしで即座に失ったとみなす。
- **修復の優先順位**: 毎秒ページ表を走査し、余裕（生きているシャード数 − k）が小さい順に修復する。
  失ったシャードがあるページは修復。猶予中のシャードしか欠けていないページは、もう 1 台失えば読めなくなる場合だけ修復。
  ドナーが増えて最適な形が変わったページは最低優先度で作り直す（例: 1 台目で書いた 1+0 を 4+4 に）。
  修復は「読んで、新しい世代として書き直す」。その間にページが書き換わっていたら捨てる。
- **帯域と空き容量の上限**: ドナーごとの同時要求は 256 まで。修復は毎秒 500 ページ（`BIGMEM2_REPAIR_PPS`）・同時 8 ページまで。
  通常の書き込みは各ドナーの 10%（`BIGMEM2_RESERVE`）を空けておき、修復だけがそこを使える。配置は空きの多いドナー順。
- **スロット割り当て**: コーディネーターが各ドナーの配列を 256 バイト刻みのサイズクラスで管理する。ブラウザは
  「オフセットに書く・読む」だけの単純な配列。
- **NBD**: fixed newstyle、単純応答。READ/WRITE/FLUSH/TRIM/WRITE_ZEROES。1 接続の要求を並行に処理する。
  WRITE はコミット後に応答するので FLUSH はすぐ返す。デバイスは 1 GiB（`BIGMEM2_DEVICE_MIB`、シンプロビジョニング）。

フレーム（WebSocket バイナリ, ビッグエンディアン）: `op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload`。
READ=1 / WRITE=2、応答は op|0x80。最初のテキストメッセージで `{"type":"hello","token","mib","label"}` を送る。
token はページを開くたびに新しく作る（再読み込みは別ドナー扱い）。

## 公開デモ（常駐）

- URL: **https://aipages.k789.me/bigmem2/** （Cloudflare Access のログインが必要）。サイズを選んで Start。
- systemd ユーザーサービス `bigmem2.service`（linger 有効なのでセッションに依存しない）。
  ユニット: `deploy/bigmem2.service` → `~/.config/systemd/user/`。設定: `~/.config/bigmem2/bigmem2.env`（0600。
  ACCESS_ISSUER / ACCESS_AUD / ALLOWED_ORIGINS。atlas と同じ Access アプリの値）。値がなければ起動しない。
- nginx: `deploy/nginx-bigmem2.conf` の `location ^~ /bigmem2/` を `/etc/nginx/sites-available/aipages` に追加済み
  （元ファイルは `aipages.bak-20261204-bigmem2`）。サービス側でも JWT（署名・iss・aud・期限・email）と Origin を検証する。
- NBD は 127.0.0.1:10810 だけ。外には出さない。

```sh
cd ~/src/webrtc-nbd-demo/bigmem2
cargo build --release && systemctl --user restart bigmem2   # 更新
systemctl --user status bigmem2; journalctl --user -u bigmem2 -f
systemctl --user disable --now bigmem2                       # 止める
# 動いているデモに書き込んで、スマホの画面で使用量が増えるのを見る（ホストでは swap にしない）
python3 scripts/check.py nbd://127.0.0.1:10810 write 7 0 8192    # 32 MiB 書く
python3 scripts/check.py nbd://127.0.0.1:10810 verify 7 0 8192   # 読んで照合
curl -s http://127.0.0.1:8793/bigmem2/api/status   # 401（JWT 必須）。状態はページで見る
```

aispace ホストでは swap を有効にしないこと。swap の実験は使い捨てゲストの中で、コーディネーターと NBD クライアントを同じゲストに置いて行う。

## 実験

```sh
cd ~/src/webrtc-nbd-demo/bigmem2
cargo test --release            # codec: 全形・最悪の欠損で往復
node scripts/run.mjs            # ヘッドレス Chrome 8 タブ × 64 MiB、ログは logs/<時刻>/result.txt
```

`run.mjs` は別ポート（HTTP 28793 / NBD 28810、認証なし、ループバック）で自前のコーディネーターを起動するので、常駐サービスには触れない。
ページの種類は 4 種類の繰り返し（乱数 / 文章（圧縮が効く） / 同値埋め / 1 KiB 乱数 + ゼロ）。

## 計測結果（WebSocket 転送版、2026-12-04、aispace、ループバック）

`scripts/run.mjs`（logs/2026-12-04T12-23-48-767Z, RUN OK, 全段 PASS）: ヘッドレス Chrome 8 タブ × 64 MiB、猶予 8 秒。

- 1 台: 8 MiB 書き 92 MiB/s・読み 142 MiB/s（1+0）。符号化 1536 / 同値埋め 512 ページ、保存 2.8 MiB（圧縮）
- 7 台追加: 5.0 秒で全ページ 4+4 に作り直し、内容一致
- 64 MiB 混合（8 台, 4+4）: 書き 24.9 MiB/s、読み 37.5 MiB/s。保存/論理 0.88（符号化ページだけなら 1.17）
- WebSocket 切断→同じページが再接続: 1.0 秒で再開、修復 0 件、内容一致
- 1 台ネット断（猶予）+ 1 台タブ閉じ: 読み込みはそのまま一致。猶予切れ後 40 秒で 13824 ページを 3+3 に修復
- さらに 3 台同時ネット断（= m）: 即座に読み込み一致。修復後 1+2
- 残り 1 台: 全ページ読める（1+2 = 3 複製のため）。新規書き込みは 1+0
- 最後の 1 台も断: 読み込みは EIO、書き込みは EIO。誤ったデータは返さない

`swaptest/run.mjs`（使い捨て KVM ゲスト内でコーディネーター + nbd-client + swap、ホストは Chrome タブだけ）:
512 MiB の swap、cgroup 64 MiB で 192 MiB を書いて 2 回検証（pswpin 98316 / pswpout 49164, 38 秒）。
swap アウト中にドナー 1 台を落としても検証一致、修復は 3 秒で完了。ホストの swap・ブロックデバイスは不変。
修正前は、4+4 の 1 KiB スロットで埋まった空きに 3+4 の 1.5 KiB シャードが入らず修復が止まった（k=4 への退避で解消）。
