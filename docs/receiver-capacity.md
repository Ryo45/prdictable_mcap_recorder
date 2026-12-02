# Recorderの3.94 GB/s入力試験

2026-12-02。基点は `a76d406`。帯域はすべて10進のGB/s。3.94 GB/s以上の入力を受理できる長さと、受理したデータをJournal確定まで保存する速度を測った。

## 受信時のコピー削減

ROS 2、UDP、SocketCANのIdentity経路では、受信先として書込み用Leaseを確保する。ROS 2 BridgeのCDRはそのままLeaseに読み込む。UDP/CANは同じLeaseの先頭に従来のEnvelope用領域を予約し、受信後にメタデータだけを書き込む。ROS 2のpipeでペイロードが複数回の読み出しに分かれた場合は、レコード全体を読み終えるまで受信先を保持する。Writerは引き続き元のI/O完了時にLeaseを返す。

Pool枯渇時は既存の有限scratchで受信を完了して、受信連番と切詰めを記録できるようにする。途中でLeaseが戻った場合、scratchから1回コピーしてそのフレームを受理できる。それでもLeaseが得られない場合はPool枯渇として記録する。Zstdはscratchと出力Leaseを使用する。DDS、Bridge間pipe、Buffered I/Oのカーネル内部のコピーは今回の測定範囲外。MCAPのバイナリ形式、CRC、Commit Journal、Writerの同期処理は従来と同じ。

Jazzy Fast DDS、Python Bridge、Sync Writerで720p RGB8を2系統×30 fps、各1秒、変更前後に1回ずつ測った。両方ともPublish成功、観測、確定は60件で、保存した全CDRを送信元と照合した。

| ROS 2実入力 | Identityコピー bytes | Recorderの受信スレッド合計CPU ms | Queue最大 | 最終同期込み GB/s |
| --- | ---: | ---: | ---: | ---: |
| 変更前 | 165,891,600 | 43.0 | 4 | 0.125 |
| 変更後 | 0 | 32.3 | 1 | 0.130 |

全ペイロードのユーザー空間コピー1回の削減を確認した。CPUはこの1組で約25%減った。CPUと帯域の効果量の推定には反復が必要。

## 有限バッファでの高帯域受理

Direct Memoryの乱数RGB8は1枚6,220,800 bytes。8系統×80 fpsで、目標提示帯域は3.981312 GB/s。CPU 0–11、Overlap、Borrow、Identityで実行した。0.30秒の試行は各28バッファ、0.50秒と1秒は各40バッファ。出力上限はそれぞれ1,216、2,048、3,840 MiB。事前に出力先の空き容量、利用可能メモリとNVMe温度を検査した。高帯域試行前には30 GiB以上の空きがあり、温度上限65 ℃以内だった。

| Writerと同期条件 | 入力窓 s | 提示 GB/s | 予定 / 提示 / 確定 | 提示前の予定抜け | Recorder欠損 | Queue最大 | 最終同期込みの元Payload GB/s |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| Sync、64 MiB / 100 ms | 0.30 | 3.981 | 192 / 192 / 192 | 0 | 0 | 160 | 0.249 |
| io_uring、64 MiB / 100 ms、深さ4 | 0.30 | 3.981 | 192 / 192 / 192 | 0 | 0 | 139 | 0.302 |
| io_uring、512 MiB / 250 ms、深さ16 | 0.30 | 3.981 | 192 / 192 / 192 | 0 | 0 | 86 | 0.323 |
| io_uring、512 MiB / 250 ms、深さ16 | 0.50 | 3.981 | 320 / 320 / 320 | 0 | 0 | 253 | 0.221 |
| io_uring、512 MiB / 250 ms、深さ16 | 1.00 | 2.806 | 640 / 451 / 443 | 189 | 8 | 305 | 0.230 |

0.50秒の試行ではRecorderが1.991 GBを受け切った。RSSピークは約1,904 MiB、入力終了から最終同期までは約8.50秒だった。1秒の試行では8件すべてがPool枯渇で、Queue最大は設定上限384未満だった。生成側で予定時刻を逃した189件はRecorderのPool枯渇とは別集計にした。全試行でUnknown、Identityコピー、CopyOutは0件または0 bytes。Loss Ledger、CRC、全確定フレームのCommit証拠とペイロード、Lease返却は検証を通過した。1秒の試行は入力と欠損の合格条件に不合格。

0.50秒と1秒ではデータ同期に最長2.88秒と3.01秒を要した。同じ出力先でWriterを通さない512 MiBの対照試験も、64 MiBごとに `fdatasync` すると0.206 GB/s、最長同期452 msだった。この構成では同期完了を含むストレージ経路が受理速度より大幅に遅い。ドライブ内部、ファイルシステム、同時I/Oの個別寄与は未分離で、同期設定の優劣も各条件1試行のため未確定。

出力先はKIOXIA EXCERIA PLUS G3／ext4で、実際のPCIeリンクは16 GT/sの2レーン。符号化込みで `16e9 × 2 × (128 / 130) / 8` は3.938 GB/sで、PCIeトランザクションとNVMeのオーバーヘッドがこの内側に入る。非圧縮の3.94 GB/s持続確定には、3.94 GB/s以上を実測できる別の書込み経路が必要。バッファ増量で延ばせるのは有限時間の受理窓。現在のSSDの長時間持続性能、3.94 GB/sでの実DDS経路、物理CANと実DMAは未検証。 [PCI-SIGの符号化とリンク速度表](https://pcisig.com/sites/default/files/files/PCIe_Specification_Webinar_Rev%206_FINAL_0.pdf#page=4)

## 再現と合格条件

```sh
./tools/bench_images.sh --layer direct --mode borrow --writer io-uring \
  --width 1920 --height 1080 --cameras 8 --fps 80 --frames-per-source 40 \
  --min-offered-bps 3940000000 --images 40 --queue 384 --cpus 12 --depth 16 \
  --commit-mib 512 --commit-ms 250 --pending-mib 1024 \
  --large --memory-mib 2224 --output-mib 2048 --sample-ms 20 \
  --out target/receiver-capacity-local
```

`--frames-per-source` は各Sourceの予定件数を固定する。実行時間と出力バイト上限は安全上限として機能し、予定した負荷全体がバイト上限内であることを起動前に検査する。提示帯域は予定入力窓を分母とし、最後の実提示が遅れた場合はその分を延長する。速度条件のほか、各Sourceの提示・受理・確定件数が予定と一致し、スケジュール抜け、欠損、Unknownがゼロであることを確認する。確定帯域の分母は入力開始から最終データ同期とJournal確定まで。上記に `--min-durable-bps 3940000000` を加えると確定帯域も合格条件になり、この録画先では不合格となる。

fmt、Clippy、Rust回帰71件が合格。ホストの既存JazzyとvcanでUDP、CAN、ROS 2、3系統混在の実入力E2Eが合格し、UDPの意図的な切詰めも照合した。io_uringはホストで実行した。試行ディレクトリには既存スクリプトが設定、入力条件、RecorderとVerifierの結果、Source別CSVを保存する。 [計測JSON](receiver-capacity-results.json) · [Source別CSV](receiver-capacity-sources.csv) · [WriterのCRCとSSDの追試](receiver-storage-followup.md) · [可逆圧縮を使った4 GB/s入力](receiver-compression.md)
