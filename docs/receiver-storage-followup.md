# 3.94 GB/s入力に向けたWriterとストレージの切り分け

基点は `2d35a14`。KIOXIA EXCERIA PLUS G3、PCIe 4.0 ×2、ext4上で2026-12-02に測定した。帯域は10進のGB/s。

## ペイロードを読み直さずにCRCを更新

Direct MemoryのBorrow画像は、Pool初期化時にImage Envelopeを含むスロット全体のCRC32を計算する。WriterはMCAP Message Headerを通常どおりハッシュし、その後にスロットのCRCとサイズを合成する。MCAP DataEndとCommit JournalのPrefix CRCは、バイト列を連続走査した場合と同じ値になる。元のLeaseはI/O完了まで保持し、CRC再利用のためのペイロードコピーは発生しない。

CRCはスロットの全バイトを使う場合にだけ利用する。スロットが可変参照を渡した時点で無効化する。通常のカメラ・ネットワーク入力と可変のMockバッファは、Writerでペイロードをハッシュする。

| Direct Memory Borrow | Writer CPU中央値 ms | Recorder CPU中央値 ms | 最終同期込み GB/s 中央値 ［範囲］ | 確定、欠損、Unknown / 試行 |
| --- | ---: | ---: | ---: | ---: |
| 変更前 | 86.93 | 465.29 | 0.210 ［0.166–0.229］ | 96、0、0 |
| 変更後 | 8.15 | 340.91 | 0.403 ［0.178–0.490］ | 96、0、0 |

1920×1080 RGB8の乱数データ8系統×80 fps、各12フレーム、実提示約3.98 GB/s、入力窓0.15秒。全件確定時にWriterが走査を省けたのはPayloadとEnvelopeを合わせて約597 MB。io_uring深さ16・Overlap、512 MiBまたは250 msでコミット、CPU 0–11。実行順は前→後、後→前、前→後。全6試行でCRC、Journal、Loss Ledger、Lease返却、ペイロード照合に合格した。Recorder CPUは入力開始以降、Writer CPUはWriterスレッドの測定値。CRCキャッシュの準備で、8系統の画像セット事前配置時間の合計中央値は168 msから192 msになった。最終同期込み帯域の差には、SSD待ち時間の変動も含まれる。

## Recorderを外した対照試験

新規ファイルへ4 MiBずつ直列書込みし、64 MiBごとに `fdatasync`。最大256 MiBまたは5秒、温度上限65 ℃。4条件を順番を変えて3回ずつ実行し、全件が256 MiBまで完走した。結果ファイルでは長さと3箇所のバイト列を照合した。

| カーネルI/O | 先行確保 | 最終同期込み GB/s 中央値 ［範囲］ | 各試行の最長同期 ms の範囲 |
| --- | --- | ---: | ---: |
| Buffered | なし | 0.170 ［0.151–0.506］ | 114–470 |
| Buffered | あり | 0.201 ［0.174–0.415］ | 185–417 |
| `O_DIRECT` | なし | 0.463 ［0.264–0.603］ | 6–9 |
| `O_DIRECT` | あり | 0.625 ［0.147–0.778］ | 5–9 |

`O_DIRECT` はページ境界に整列した匿名メモリを用い、事前確保は計時前にファイル長を変えずに行った。Direct I/Oでも最終同期込みで集計した。事前確保の効果は試行によって異なり、Buffered Writerへ取り込む根拠は得られなかった。対照試験は小容量の直列I/Oで、高並列時やSSDキャッシュ枯渇後の定常帯域は未測定。 [LinuxのO_DIRECT](https://man7.org/linux/man-pages/man2/open.2.html#NOTES) · [fallocateのKEEP_SIZE](https://man7.org/linux/man-pages/man2/fallocate.2.html)

KIOXIAの製品資料でこのSSDのPCIe 4.0 ×4構成における公称最大順次書込みは3.90 GB/s。現在の録画先で3.94 GB/sの無圧縮持続確定を合格にするには、別のストレージ経路が必要。将来Direct I/OをRecorderに追加する場合、可変長MCAPの整列とLeaseの寿命を併せて検証する必要がある。 [KIOXIAの製品資料](https://www.kioxia.com/content/dam/kioxia/ja-jp/personal/support/download/ssd/asset/productbrief/KIOXIA-Exceria-PLUS-G3-SSD-Product-Brief-JP.pdf#page=2)

## 再現

```sh
python3 -B tools/bench_bounded_ssd.py --mib 256 --seconds 5 \
  --direct --preallocate --out target/ssd-direct-preallocated

./tools/bench_images.sh --mode borrow --writer io-uring --width 1920 --height 1080 \
  --cameras 8 --fps 80 --frames-per-source 12 --min-offered-bps 3940000000 \
  --images 16 --memory-mib 960 --output-mib 608 --queue 128 --cpus 12 \
  --depth 16 --commit-mib 512 --commit-ms 250 --pending-mib 1024 \
  --sample-ms 20 --large --out target/borrow-crc-local
```

fmt、Clippy、Rust回帰72件が合格。 [各試行のJSON](receiver-storage-followup-results.json) · [前回の0.5秒受理試験](receiver-capacity.md) · [Direct I/OのQD試験とRecorderの新規ファイル比較](receiver-storage-ceiling.md)
