# 高帯域画像入力の計測結果

2026-12-01、基点 `95c2e60`。Intel Core Ultra 7 265KF、L3 30 MiB、CPU 0–7、Linux 7.0.0-30-generic、KIOXIA EXCERIA PLUS G3／ext4。ROS 2は既存のJazzyコンテナとFast DDS `rmw_fastrtps_cpp`、reliable QoS（depth 10）を使用。Directのio_uringは通常のホストで実行した。代表入力は1920×1080 RGB8、1枚6,220,800 byte、Sourceごと16枚、乱数データ。2カメラで画像セットは約199 MB。このホストのLLCより大きい。各高負荷入力は最長1秒、1試行の最大出力は1,600 MiB。上限に到達した試行はその時点で提示を停止した。

## 帯域と計測区間

単位は十進GB/s（1 GB/s＝10⁹ byte/s）。メモリと設定の出力上限はMiB（2²⁰ byte）。

| フィールド | 分子 | 開始点から計った区間 |
| --- | --- | --- |
| `offered_Bps` | Directで実際に提示した元画像、ROSでPublish成功した画像の画素、補助入力の送信成功バイト | 入力終了まで |
| `received_Bps` | Recorderまたは診断受信先の観測バイト。固定のROS画像は画素換算 | 入力終了または観測終了までの長い方 |
| `accepted_Bps` | Ingressが受理した変換前のバイト | 入力終了または受理終了までの長い方 |
| `writer_submit_Bps`／`written_Bps` | 投入済み／元のI/O完了済みのMCAP Message.data | 入力終了または対応する最終処理時刻までの長い方 |
| `durable_Bps` | 確定済みのMCAP Message.data | 最終データ同期とCommit Journal確定まで |
| `mcap_durable_Bps` | MCAPファイル全体 | 同上 |

Directの開始点は準備済みプールから投入を開始する時刻。ROSはC++ Publisherが共有する単調時刻。ROSの最終同期込み帯域には reliable送信のACK待ち、DDSとpipeの末尾を受け取るためのベンチの150 ms待機、RecorderのDrainが含まれる。JSONには入力期間、受信・受理・I/O期間、入力後のCapture稼働時間、実際のRecorder Drainを個別に保存する。ROSの画素換算が成立しないトランケーションなどでは元のCDRバイト数を使って別表示する。Zstdの入力／出力バイトは個別集計。

## Direct Memoryの結果

| 条件 | モード／Writer | 提示 | 受理 | 最終同期込み | 確定／観測 | 内部欠損 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2×30 | Copy／Sync | 0.370 | 0.370 | 0.368 | 60／60 | 0 |
| 2×30 | Borrow／Sync | 0.373 | 0.373 | 0.372 | 60／60 | 0 |
| 2×30 | Copy／io_uring | 0.371 | 0.371 | 0.370 | 60／60 | 0 |
| 2×30 | Borrow／io_uring | 0.373 | 0.373 | 0.364 | 60／60 | 0 |
| 4×30 | Copy／io_uring | 0.732 | 0.720 | 0.221 | 118／120 | 2 |
| 4×30 | Borrow／io_uring | 0.745 | 0.745 | 0.730 | 120／120 | 0 |
| 4×60 | Copy／io_uring・2試行 | 1.463–1.469 | 1.194–1.463 | 0.317–0.353 | 195–240／240 | 0–45 |
| 4×60 | Borrow／io_uring・2試行 | 1.481–1.490 | 0.726–0.981 | 0.304–0.790 | 117–159／240 | 81–123 |
| 8×60、768 MiB上限 | Borrow／io_uring | 2.986 | 1.351 | 0.824 | 129／285 | 156 |
| 8×90、768 MiB上限 | Borrow／io_uring | **4.462** | **4.428** | **2.619** | 129／130 | 1 |
| 2×Unpaced、512 MiB上限 | Copy／io_uring | 3.951 | 3.906 | 2.417 | 86／87 | 1 |
| 2×Unpaced、512 MiB上限 | Borrow／io_uring | 3.982 | 3.936 | 2.186 | 86／87 | 1 |

最高試行の実入力期間は181 ms、最終同期まで306 ms、完成MCAPは約802 MB。欠損1件は上限到達時の `output_limit`。2点のUnpaced試行も最後の1件は出力上限。8×60では出力上限の1件に加えPool枯渇64件、QueueFull 91件を記録した。出力上限付き試行の値は短時間の実効値。

2×30ではCopyが373 MBのIdentityコピーを行い、Borrowの同項目は0。Sourceスレッドの合計CPUはSyncで34.6→2.8 ms、io_uringで35.7→2.8 ms。RecorderのピークRSSは約385→195 MiB。WriterのスレッドCPUはCopyでSync 202.9 ms／io_uring 21.9 ms、Borrowで172.2 ms／26.0 ms。全構成が入力ペースを維持した。io_uringに移ったカーネル側のCPUはWriterスレッドの値に含まれない。

4×60は順序を入れ替えた2回でも、BorrowがCopyより多くPool枯渇を起こした。Borrowの同じ画像Slotは返却まで再利用制約があり、Copyは空いているOwned Slotを使える。同期時間の大きなばらつきも観測された。4×30 BorrowのBarrierは0.730 GB/s、Overlapは0.730 GB/s、各120件確定。これは両方とも入力ペースに追従した1回ずつの比較。

2×30 Syncで373 MBの画像をZstdに通すと、乱数画像の圧縮結果はほぼ同じサイズで、変換経過時間のSource合計は約79 ms。Constantは変換に約113 ms、圧縮後の本文は12,660 byte、MCAP全体は20,392 byte。Constantの入力帯域0.370 GB/sは保存帯域に換算しない。

## DDS・Bridge・録画

| 経路 | カメラ×FPS | 提示 GB/s | 観測 GB/s | 最終同期 GB/s | Publish成功→観測→確定 |
| --- | ---: | ---: | ---: | ---: | --- |
| DDS→C++受信 | 4×30 | 0.746 | 0.746 | — | 120→120→— |
| DDS→Python Bridge→pipe読捨て | 4×30 | 0.746 | 0.743 | — | 120→120→— |
| DDS→Python Bridge→Recorder | 2×15 | 0.187 | 0.187 | 0.144 | 30→30→30 |
| DDS→Python Bridge→Recorder | 2×30 | 0.373 | 0.373 | 0.290 | 60→60→60 |
| DDS→Python Bridge→Recorder | 4×30 | 0.746 | 0.742 | 0.574 | 120→120→120 |
| DDS→C++受信 | 4×60 | 1.498 | **1.481** | — | 240→240→— |
| DDS→Python Bridge→pipe読捨て | 4×60 | 1.497 | **1.450** | — | 240→237→— |
| DDS→Python Bridge→Recorder・試行1 | 4×60 | 1.497 | 1.354 | 0.180 | 240→220→74 |
| DDS→Python Bridge→Recorder・試行2 | 4×60 | 1.481 | 1.251 | 0.817 | 240→219→191 |

同じ4×60でC++受信のプロセスCPUは約0.45秒、Bridge 4プロセスの合計は約3.41秒。Bridge計測には起動時CPUとDDSライブラリの処理が含まれ、pipe読取り側のCPUも別に記録した。PublisherのCPUは各約0.43秒、0.46秒。結果はPythonを含む経路のCPU負荷と3件の観測差を示す。Recorderを接続したときの追加の観測差20–21件をDDS、rclpy、pipeの個別箇所へ帰属させる計測は残っている。内部では146／28件のPool枯渇を確認した。

2×30のDirect Copy／Syncは最終同期まで約1.01秒、ROS 2／Syncは約1.29秒。双方60件を保持した。ROS試験の後処理には上記の150 ms待機等が入るため、0.368→0.290 GB/sの差には計測定義上の待機も含まれる。4×60ではWriterの最終同期までの差を入力ペースで説明できず、同期最大131–588 msとPool枯渇が同時に観測された。

UnpacedのPublisher単体は購読なしのAPI診断で約22 GB/s、約21 msで上限に到達。Native DDS購読付きではPublish APIへの提示7.17 GB/s／66 ms、観測0.826 GB/s／301 ms、76件の送信成功に対し40件を受信した。送信受付と受信実効帯域の差が現れた。Jazzyのローカル同居条件の結果で、別マシンへのネットワーク性能は未計測。

## UDP・CANへの影響

| ROS画像負荷 | UDP送信→確定 | CAN送信→確定 | 画像送信→観測→確定 | 画像以外のRecorder内欠損 |
| --- | ---: | ---: | ---: | ---: |
| 640×480・2×30、UDPのみ | 1,000→1,000 | — | 60→60→60 | 0 |
| 640×480・2×30、混在 | 1,000→999 | 202→202 | 60→60→60 | UDP 1 |
| 1080p・4×30、混在 | 999→931 | 202→202 | 120→120→120 | UDP 68 |
| 1080p・4×60、混在 | 997→258 | 200→82 | 240→229→93 | UDP 739、CAN 118 |

高負荷のUDP・CANは送信成功した全件をRecorderが観測した。欠損857件は各SourceのOwned Pool枯渇として記録された。画像側の内部欠損136件と、Recorderまで届かなかった11件も区別した。画像・補助入力の確定分はすべて内容照合に合格。高負荷時は低帯域Sourceの処理にも影響が出る。

## ストレージと次の検証

- Direct 4×30 CopyではQueue最大64、Durability待機約2.59秒、1回のデータ同期最大約1.18秒。対応するBorrowの同期最大は約29 ms。4×60の再試行でもCopyのDurability待機は約2.97秒、Borrowは約0.88秒だった。同期の長い試行でWriterを止める時間が直接観測された。ファイルシステムの書戻し、I/Oの競合、SSD内部の挙動の内訳は未特定。
- バッファ上限付きの単独NVMe対照は、512 MiBを64 MiB単位で同期して0.567 GB/s。最長fdatasyncは451 ms。別の時点のBuffered I/O試験で、入力内容と同期タイミングがLive試験と異なる。最速のDirect試行ではデバイス側書込み約805 MBを観測した。デバイスカウンターには同じSSDの他プロセスの書込みも含まれる。温度は試験中65℃未満。SSDを長時間飽和させる実験は未実施。
- 先に、同じ入力で長い同期の再現性を確認し、カーネル書戻し・NVMeキュー・ユーザー空間待機を時系列で突き合わせる。そのうえで、低帯域SourceのPool維持とPython Bridgeをネイティブ購読へ置き換えた場合の差を、同じRMW・QoS・Writerで検証する。Bridge段のCPU差はこの比較の根拠になるが、現時点でネイティブ化後の録画性能は未計測。
- 未実施は、SSDの長時間持続、別ホストDDS、ROS録画のnative io_uring、異種RMW比較、メモリコントローラーの帯域、実画像ファイルセット。GPU、実カメラ、SHMのチューニング、Direct I/Oは対象外。

## 再現と証跡

```sh
./tools/bench_images.sh --width 1920 --height 1080 --cameras 2 --fps 30 \
  --mode borrow --writer io-uring --large --memory-mib 1536 --output-mib 512
./tools/bench_images.sh --width 1920 --height 1080 --cameras 8 --fps 90 \
  --mode borrow --writer io-uring --large --memory-mib 1536 --output-mib 768
source /opt/ros/jazzy/setup.bash
ROS_AUTOMATIC_DISCOVERY_RANGE=LOCALHOST ROS_DOMAIN_ID=59 \
  ./tools/bench_images.sh --layer mixed --width 1920 --height 1080 \
  --cameras 4 --fps 60 --large --memory-mib 1536 --output-mib 1600
```

Rust Formatter、Clippy、Rust 71件が合格。Direct Copy/ZstdとBorrowの統合テスト、通常のUDP・SocketCAN・ROS 2単独と混在E2E、Jazzy実SDKでのC++ビルド、高容量記録のストリーミングCRC・Journal・Loss Ledger検証も通過した。性能試行のPASSは測定と保存内容の照合の合格を意味する。欠損件数はゼロ判定と別に読む。

[試行とSource別のJSON](high-bandwidth-results.json) · [Source別のCSV](high-bandwidth-results.csv) · [Generatorの実装と設定](high-bandwidth-generator.md)

[同期待ちの時系列とC++購読での追試](high-bandwidth-followup.md)

[3.94 GB/s入力の受理試験と実入力のコピー削減](receiver-capacity.md)
