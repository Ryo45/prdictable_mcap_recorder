# 録画先の帯域上限とRecorderの追試

2026-12-02、基点 `234dd3a`。KIOXIA EXCERIA PLUS G3とext4。計測開始時のファイルシステム使用率は98%、空きは約19 GiB。帯域は10進のGB/sで、最終同期を含む。

SSDのエンドポイント `0000:83:00.0` は最大×4に対応する。実際の接続は16 GT/s・×2で、直上のPCIeポート `0000:80:1d.0` も最大×2と報告した。この接続の符号化後上限は `16e9 × 2 × (128 / 130) / 8 = 3.93846e9 bytes/s`。PCIeトランザクションとNVMeのオーバーヘッドはこの上限に含まれる。KIOXIAの公称最大順次書込みは3.90 GB/s。 [PCI-SIGのリンク速度表](https://pcisig.com/sites/default/files/files/PCIe_Specification_Webinar_Rev%206_FINAL_0.pdf#page=4) · [KIOXIA製品資料](https://www.kioxia.com/content/dam/kioxia/ja-jp/personal/support/download/ssd/asset/productbrief/KIOXIA-Exceria-PLUS-G3-SSD-Product-Brief-JP.pdf#page=2)

## Direct I/Oの短時間試験

Linux AIOと `O_DIRECT` で、1 MiBの要求を最大1、8、32件同時に発行した。試験用の256 MiBファイルを1本作り、以降はこの実験で作った書込み済み範囲を上書きした。各試行で `fdatasync` が成功し、計時後に全バイトを読み戻して照合した。各条件は3回。QDはアプリケーションが保持する未回収要求数の上限で、NVMe内部で同時に処理された数は未確認。

| 同期粒度 | QD | 中央値 GB/s | 範囲 GB/s |
| --- | ---: | ---: | ---: |
| 最後の1回 | 1 | 0.339 | 0.150–2.977 |
| 最後の1回 | 8 | 0.387 | 0.170–0.520 |
| 最後の1回 | 32 | 0.660 | 0.178–3.213 |
| 64 MiBごと | 32 | 0.380 | 0.143–0.513 |

3.213 GB/sの試行は256 MiBの書込みに82.9 ms、最終データ同期に0.6 msを要した。ホストのブロック統計でも256 MiB分の書込み差分が出た。QD1でも2.977 GB/sの試行があり、QDの違いだけでは試行間の変動を説明できない。前回の直列試験で得た最高0.778 GB/sはその試験条件での観測値。SSDキャッシュ枯渇後の定常帯域は未測定。

## 新規ファイルでの比較

同じ出力先とCPU 0–11で、実行順を入れ替えながら3組を測定した。Direct I/Oは新規ファイルに256 MiBを事前確保し、QD32、4回の64 MiBごとのデータ同期を実行した。Recorderは事前確保なしの新規MCAPで、8系統×82 fps、1920×1080 RGB8の乱数を5フレームずつBorrowで記録した。io_uring深さ32、Overlap、64 MiBまたは1,000 msでコミットし、各試行は4グループだった。帯域の分母はDirect I/Oでは最初の書込み開始から最終データ同期まで、Recorderでは入力開始から最終データ同期とCommit Journal確定まで。分子はそれぞれ256 MiBと元画像248,832,000 bytes。

| 経路 | 試行1 GB/s | 試行2 GB/s | 試行3 GB/s | 中央値 GB/s |
| --- | ---: | ---: | ---: | ---: |
| Direct I/O | 0.704 | 3.083 | 3.109 | **3.083** |
| Recorder | 1.836 | 2.169 | 0.173 | **1.836** |

Recorderへの提示は約4.077 GB/s。全3試行で40件を欠損・Unknownゼロで確定し、Verifier、最終同期、Commit Journal、全Lease返却を確認した。最長データ同期は試行順に28.8、27.3、433.4 ms。温度は27.85–28.85 ℃だった。

このSSDで短時間に3 GB/s以上を書込み・同期できることを確認した。Recorderの実測との差には、Buffered I/O、ファイルの事前確保、Commit Journal、I/O開始までの経路、ストレージ側の変動が含まれる。それぞれの寄与は未分離。現リンク上の3.94 GB/s持続は物理上限を超える。Recorderで2.17 GB/sより上を狙う余地は残っている。

## 再現

以下はDirect I/OとRecorderを各1回実行する。書込みは合計512 MiB未満。計測時は空き容量とNVMe温度を確認した。QD比較では試行の前後、新規ファイル比較では試行前に温度が0–65 ℃の範囲にあることを確認した。Linux AIOの校正プログラムは各試行256 MiBの通常ファイルだけを対象にする。

```sh
mkdir -p target
root=$(mktemp -d target/receiver-queue.XXXXXX)
cc -O2 -Wall -Wextra -Werror docs/control-evidence/receiver-queue/calibration.c \
  -o "$root/calibration"
taskset -c 0-11 "$root/calibration" "$root/direct.bin" 32 64 200 new

./tools/bench_images.sh --layer direct --mode borrow --writer io-uring \
  --width 1920 --height 1080 --cameras 8 --fps 82 --frames-per-source 5 \
  --images 8 --memory-mib 544 --output-mib 256 --queue 64 --cpus 12 \
  --depth 32 --commit-mib 64 --commit-ms 1000 --pending-mib 128 \
  --out "$root/recorder"
```

上書きでのQD比較を再現する場合は、上の手順で作った `"$root/direct.bin"` に対してのみ、校正プログラムの最後の引数を `overwrite` にする。第2引数はQD、第3引数は同期単位（MiB）、第4引数は乱数シード。末尾で1回同期する試行は同期単位256を指定する。

[試行順と生データ](control-evidence/receiver-queue/results.json) · [前回の直列I/O試験](receiver-storage-followup.md)
