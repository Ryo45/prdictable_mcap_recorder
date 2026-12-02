# 可逆圧縮を使った4 GB/s入力の検証

2026-12-02、基点 `1d63ea8`。同じext4／KIOXIA EXCERIA PLUS G3で、1920×1080 RGB8の8系統×90 fpsを計測した。入力は約4.479 GB/s。各Sourceの予定件数を固定し、提示と最終確定の両方に4.0 GB/sの下限を設定した。確定帯域は、全件の復元と同一性を確認したうえで、確定フレームの元Payloadバイト数を入力開始から最終データ同期とJournal確定までの時間で割る。SSDに保存したMCAPの帯域は別列に示す。

## 結果

各行1試行。すべて既存Zstd level 1、Overlap、CPU 0–15。負荷中の画像バイトの再生成と入力ファイル読込みはゼロ。RAWカラーバーは8枚の人工画像をファイルから事前配置した。本物のカメラやDDSの入力は測定していない。

| 入力 | Writerと出力Pool | 入力窓 s | 確定 / 欠損 | RSS MiB | 元Payloadの確定 GB/s | MCAPの確定 MB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 一様値 | Sync、8枠/Source | 3 | 2,160 / 0 | 767 | 4.471 | 0.216 |
| RAWカラーバー | Sync、8枠/Source | 5 | 3,600 / 0 | 767 | 4.467 | 9.161 |
| 先頭1/16が乱数 | Sync、12枠/Source | 3 | 1,472 / 688 | 959 | 2.658 | 166.401 |
| 先頭1/16が乱数 | io_uring、24枠/Source | 3 | 1,999 / 161 | 1,531 | 2.932 | 183.543 |
| 先頭1/16が乱数 | io_uring、512 KiB×128枠/Source | 3 | 2,160 / 0 | 903 | 2.903 | 181.717 |

RAWカラーバーは元データ22.39 GBを45.93 MBのMCAPに保存した。このデータで4 GB/sの合格条件を満たした。乱数を含む3試行は同じシードを使用し、提示は各2,160件。欠損は全件Pool枯渇で、全行とも予定時刻抜け、Unknown、Identityコピー、CopyOutはゼロだった。

最後の2試行は、同じWriter、深さ16、96 MiBまたは350 msの同期条件で、出力枠の大きさと枠数、Queue上限、RAM上限を変えた。最終行はRSSを約41%減らしながら、約16分の1になるデータを欠損なく全件確定した。MCAPは841 MB。そのうち同期を終えるまで入力終了後に1.63秒かかり、4 GB/sの確定条件には不合格だった。約16分の1に圧縮できる入力で4 GB/sを持続させるには、約0.25 GB/sの圧縮済みデータに加え、MCAPとJournalを同期できるストレージ経路が必要になる。一般の画像や無圧縮入力での4 GB/sは未達。 [SSDの対照試験](receiver-storage-followup.md)

## バッファの契約

`max_transformed_bytes` はZstd出力の任意のバイト上限。Envelope用領域を加えてPoolを確保し、変換結果はそのLeaseへ直接書く。圧縮前のフルフレームを別の作業バッファへコピーする段階は設けない。上限を指定しない設定では、Zstdの最大出力に対応できる既存の枠サイズを使う。指定された枠より大きい出力は `transform_failure` としてLoss Ledgerに記録し、フレームを確定しない。実データへの適用では、まれに大きくなるフレームも含めて枠の上限を決める必要がある。

固定件数のZstd試験では、圧縮後の記録全体に実行時のMCAP出力上限を適用する。乱数データで16 MiBの上限に達する負の試験は、確定済み15件と `output_limit` 1件を照合し、予定20件に対して意図どおり不合格になった。変換枠を超えた試験も、Verifierで既知欠損として照合した。CRC、Commit Journal、MCAP形式は既存経路を利用する。

## 再現

```sh
./tools/bench_images.sh --mode copy --transform zstd --pattern random-prefix \
  --max-transformed-bytes 524288 --writer io-uring --width 1920 --height 1080 \
  --cameras 8 --fps 90 --seconds 4 --frames-per-source 270 --images 8 \
  --buffers 128 --memory-mib 1152 --output-mib 896 --queue 1024 --cpus 16 --depth 16 \
  --commit-mib 96 --commit-ms 350 --pending-mib 512 --sample-ms 20 --large \
  --min-offered-bps 4000000000 --min-durable-bps 4000000000 \
  --out target/receiver-compression-local
```

実画像サンプルを使う場合は、`--pattern random-prefix` を `--raw-images /path/to/frames.rgb` に置き換える。上の寸法では1枚6,220,800 bytesで、8枚を行パディングやヘッダーなしで連結した入力ファイルが必要。各Sourceは同じファイルの画像を独立に事前配置する。入力ファイルのSHA-256は測定Manifestに記録する。

fmt、Clippy、Rust回帰72件が合格。全高帯域試行でCRC・Journal・Loss Ledger・復元後の画像照合・全Lease返却を確認した。 [試行別・Source別のJSON](receiver-compression-results.json)
