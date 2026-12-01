# 画像負荷の同期待ちとROS 2購読の比較

2026-12-02。同じRecorder、reliable QoS depth 10、Jazzy Fast DDS、CPU 0–7、KIOXIA EXCERIA PLUS G3／ext4で測定した。共通入力は1920×1080 RGB8、4系統×60 fps、各1秒、Sourceごと16枚の乱数データ。ROS 2の比較ではSync Writer、Source別8バッファ、64 MiBまたは100 msでコミット、Overlap、上限1,600 MiBをそろえた。PythonとC++の実行順はPython/C++、C++/Python、Python/C++。混在は一組を追加した。

## 計測方法

Recorderは `--measure` で、コミットグループごとにSeal時刻、データ同期呼出しの前後、Journalから戻った時刻、ファイル境界、成功状態を最大256件保持する。同期待ちの既存ヒストグラムも残す。通常録画での同期・データ形式・Lease返却の処理順は従来のまま。

`--sample-ms 20` は `/proc/meminfo`、`/proc/vmstat`、出力NVMeのブロック統計を単調時計でサンプリングする。既存のQueue・Source計測も同じ間隔にする。別スレッドに最大8,192サンプルを保持し、測定後にCSVへ出す。`tools/analyze_image_timeline.py` はRecorderの基準時刻を使って区間を重ねる。ディスク書込量、busy time、weighted I/O、flushは同期開始直前のサンプルから同期終了直後のサンプルまでの差分。区間の外にはみ出した時間も出力する。統計にはデバイス全体の他のI/Oが含まれる。瞬間のin-flightサンプルと累積I/Oカウンターに個別の読み方がある。[Linuxのブロック統計](https://docs.kernel.org/admin-guide/iostats.html)

C++購読は既存Bridgeと同じImage Schema、CDR、送信タイムスタンプ、上限、pipeフレーミングを使う。Image専用の実験構成で、Schemaは既存の取得関数、購読は `rclcpp::GenericSubscription`。両経路ともSourceごとに1プロセス。C++もpipeを経由するので、pipeを通らない方式の試算は別に扱う。

## PythonとC++の録画比較

| 試行 | 購読 | Publish成功 | Recorder観測 | 確定 | 到達前の未観測 | 内部欠損 | 購読プロセス合計CPU s | 最終同期込み GB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Python | 240 | 236 | 150 | 4 | 86 | 3.90 | 0.446 |
| 1 | C++ | 240 | 240 | 95 | 0 | 145 | 2.18 | 0.267 |
| 2 | Python | 240 | 215 | 116 | 25 | 99 | 3.49 | 0.285 |
| 2 | C++ | 240 | 236 | 74 | 4 | 162 | 2.45 | 0.266 |
| 3 | Python | 233 | 207 | 135 | 26 | 72 | 3.06 | 0.399 |
| 3 | C++ | 240 | 239 | 89 | 1 | 150 | 1.95 | 0.265 |

購読プロセス合計CPUの中央値は **3.49→2.18秒**（約38%減）。プロセスの起動処理とDDSライブラリのCPUも含む。Recorder到達前の未観測は各組で減り、内部欠損は各組で増えた。内部欠損は全件SourceのPool枯渇。最終同期込み帯域の中央値は **0.399→0.266 GB/s**。到着量と同期時間にも差があり、Recorder内欠損の増加を購読言語だけに帰属させることはできない。

混在の一組では最終同期込み帯域がPython 0.332、C++ 0.377 GB/s。UDPはPythonで996件中435件、C++で986件中240件を確定。CANは202件中111件、198件中78件。確定した全Sourceの内容、CRC、Commit Journal、Loss Ledger、SIGINT後のDrain、全Lease返却はVerifierで確認した。C++購読の既定採用は保留。

## 同期待ちの再現

Directの同じ4×60入力でio_uringを使用。Copyの2試行では最大データ同期が **506 ms・610 ms**、WriterのDurability待機合計は **3.27秒・2.14秒**。Borrowの1試行は最大276 ms、待機合計1.09秒。Copyの610 ms区間ではQueueが最大64に達し、前後のSource統計で受理前欠損が73件増えた。約65 MiBの書戻しを同じ区間で観測した。実提示は各240件。Copyの試行1では最後の提示から全Captureスレッドのjoinまで331 msあったため、集計JSONの実提示帯域の分母にもその時間が入っている。

610 msの区間を挟むサンプルで、デバイスの書込みは約65 MiB、累積active timeは608 ms進んだ。10 ms採取の再試行でも606 msの同期があり、区間前後の差分は約90 MiBのデバイス書込み、active time 610 ms、flush 4件・累積12 msだった。606 msの同期後にJournalから戻るまで約6.7 msかかった。瞬間のin-flightはそれぞれ30点・61点とも0で、短周期のI/Oや個別リクエストの滞留は復元できなかった。Recorderの同期待ちと書戻し・ブロック層の進行が同時に起きたことを確認した。ファイルシステム、ホストI/Oの競合、デバイス内部の寄与は未分離。この環境ではトレースポイント一覧を読み取れず、OSの設定はそのまま測定した。

## 再現

```sh
./tools/bench_images.sh --layer ros --receiver native --sample-ms 20 \
  --width 1920 --height 1080 --cameras 4 --fps 60 \
  --large --memory-mib 1536 --output-mib 1600 --out target/followup-native
./tools/bench_images.sh --layer ros --receiver python --sample-ms 20 \
  --width 1920 --height 1080 --cameras 4 --fps 60 \
  --large --memory-mib 1536 --output-mib 1600 --out target/followup-python
python3 -B tools/analyze_image_timeline.py target/followup-native target/followup-python
```

次は、同じ受信・同期条件で出力先を分離するかタスク単位のI/Oトレースを使い、同期待ちのうちファイルシステムとデバイスに費やされた時間を分離する。購読側は一定の到着分布で比較し、低帯域SourceのPool枯渇が増えないことを採用条件にする。SSDの長時間持続、実NVMe実装の内部キュー、ホスト間DDSは未測定。

Rust 71件、JazzyでのC++ビルド、既存の実入力4ケースが合格。追試13件・同期区間162件を保存した。Recorderと独立Verifierが全追試に合格した。4×60の性能試行には申告済み欠損を含む。

[試行と同期区間のJSON](high-bandwidth-followup-results.json) · [試行集計CSV](high-bandwidth-followup-results.csv)
