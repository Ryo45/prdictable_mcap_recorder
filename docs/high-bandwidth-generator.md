# 高帯域画像入力の試験基盤

`record-images` は、事前生成した画像を既存のLive Ingressへ渡す試験用コマンド。通常の `record-live` に画像Sourceを設定すると起動前に失敗する。両コマンドはQueue、Writer、BufferLease、Durability Coordinator、MCAP、Commit Journal、Loss Ledger、Verifierを共有する。ROS 2 SDKを使うのはC++試験パッケージだけ。

## Direct Memory

Sourceごとに画像セット、Pool、連番、MCAP Channelを作る。RGB8、Mono8、任意サイズのバイト列を設定できる。RGB8は行パディングなしの `width × height × 3` byte。Randomは固定seedのSplitMix64、Constantはセット内の各画像を定数で埋める。データの確保、ページ初期化、生成、ハッシュは計測開始前に完了する。

| モード | 試験中の処理 | メモリ |
| --- | --- | --- |
| Copy／Identity | 事前生成した画像からOwned Leaseへ一度コピー | 各Sourceのセット＋Owned Pool |
| Copy／Zstd | 事前生成した画像をOwned Leaseへ直接圧縮 | 各Sourceのセット＋圧縮上限で確保したOwned Pool |
| Borrow／Identity | 事前充填済みのPool Slotを既存のBorrowed LeaseでWriterへ渡す | 各Sourceの事前充填Pool |

Borrowは `buffers = image.frames` を要求する。画像インデックスは観測連番をセット枚数で割った余り。対象Slotが使用中なら別の画像にすり替えず、Pacedでは枯渇をLoss Ledgerに記録し、Unpacedでは短時間待機して次の投入を試みる。Poolのgenerationと状態遷移は既存型を使う。Writerによる元のI/O CompletionでLeaseを返却する。異常時の返却方針も従来のI/O Backendに従う。実デバイス、DMA転送、fence、キャッシュコヒーレンシーはこの負荷源では再現しない。

画像は従来どおり非チャンクMCAPに格納する。試験用の `recorder-image-v1` は、56 byteのエンベロープに変換ID、展開サイズ、セット内のインデックスを記録する。Channelに形式・寸法・各画像のCRC32を添付する。`verify-live` は画像のインデックス、展開後のサイズとCRC、MCAPのCRC、Commit Journal、Loss Ledger、正常終了を逐次照合する。CRCは意図しないデータ破損の検出に使う。予約領域はゼロ。UDP・SocketCAN・標準CDRの保存形式は従来どおり。

## C++ Publisherと受信側の段階

Jazzy用の独立CMakeパッケージは、`rclcpp::Serialization<sensor_msgs::msg::Image>` で画像ごとのCDRを事前生成する。送信中は8 byteの `Image.header.stamp` に試験連番を書き、生成済みの `rclcpp::SerializedMessage` を `publish` に渡す。スタンプはこの試験内の識別子で、送信時刻は別途単調時計とDDSのサンプル時刻から取得する。送信ループは画像の再生成、型付きメッセージの再シリアライズ、画像全体のコピーを行わない。JazzyのFast DDS RMWではシリアライズ済みバッファがRMWからDDSへ渡される際にDDS用のペイロードにコピーされる経路がある。DDSやPython Bridgeを含むゼロコピーは前提にしない。[Jazzy Publisher](https://github.com/ros2/rclcpp/blob/jazzy/rclcpp/include/rclcpp/publisher.hpp) · [Fast DDS RMWの送信](https://github.com/ros2/rmw_fastrtps/blob/jazzy/rmw_fastrtps_shared_cpp/src/rmw_publish.cpp) · [DDS用バッファの構築](https://github.com/ros2/rmw_fastrtps/blob/jazzy/rmw_fastrtps_shared_cpp/src/TypeSupport_impl.cpp)

`publisher` は購読なしの診断。 `dds` は独立プロセスのC++ Generic Subscription、`bridge` は既存のrclpy Raw Bridgeを同じプロトコルで読み捨てる診断。 `ros`、`udp`、`mixed` は、原本となるMCAPを既存Recorderで作る。後二者は既存のE2Eと同じ小Datagram／CANフレーム生成関数を使う。UDP目標は1,000 Hz、CANは約100 HzでClassicalとFD各1件。ROS画像の送信予定時刻を共有して補助入力を開始する。

独立DecoderでCDRのカプセル化ヘッダー、試験連番、CDR長、送信前に記録した残りのCDR全体のCRC32を確認する。各Topicの送信成功・Recorderの観測・Commit件数を比較する。DDS側に留まりRecorderが観測しなかったデータは `upstream_gap`、Recorderが観測して欠損したものはLoss Ledgerとして扱う。DDSの送信API成功やACKから録画を推定しない。

## 実行

デフォルトは小容量のDirect Copy。出力先は毎回新規の `target/image-bench.*/run`。借用、非同期Writer、Unpaced、任意サイズはそれぞれ明示できる。

```sh
./tools/bench_images.sh
./tools/bench_images.sh --mode borrow --writer io-uring
./tools/bench_images.sh --mode borrow --fps 0 --output-mib 64
./tools/bench_images.sh --format bytes --frame-bytes 65536 --pattern constant --transform zstd
```

既存TOMLを使って個別に試すこともできる。

```sh
mkdir -p target/image-config-test
target/release/recorder record-images --config configs/image-bench-smoke.toml \
  --duration-sec 1 --output target/image-config-test/run.mcap
target/release/recorder verify-live --input target/image-config-test/run.mcap
```

Jazzyを読み込んだホストでは `--layer ros` などを追加すると同じスクリプトがC++ PublisherをCMakeでビルドする。ビルド済みの実行ファイルは `--publisher` で指定できる。ホストにJazzy環境がない場合は既存の `mcap-player-dev:rust-1.91.1-jazzy` イメージでも動作する。コンテナの `mixed` だけホストネットワークを使い、試験用の `vcan0`（MTU 72）を参照する。[vcanの準備](real-source-e2e.md)

```sh
source /opt/ros/jazzy/setup.bash
ROS_AUTOMATIC_DISCOVERY_RANGE=LOCALHOST ROS_DOMAIN_ID=59 \
  ./tools/bench_images.sh --layer mixed
```

標準のPacedは単調時計の絶対時刻に画像周期を配置する。遅れた場合は最新の送信窓まで飛ばし、未提示件数と遅延を記録する。`--catch-up` は追いつき送信を明示する。`--fps 0` はUnpaced。画像数、形式、メモリ、CPU affinity、時間、出力容量を設定できる。容量は1試行8 GiB以下、入力時間は30秒以下、CPUは最大16個のaffinityに制限する。既定の256 MiBまたは2秒を超える場合は `--large` を要求する。温度65℃未満、出力上限の2倍以上の空き容量、十分なメモリを確認する。`--large` は出力先のNVMeと温度センサーを観測できるときだけ実行できる。既存結果は新規出力に上書きしない。

[計測の定義と実測](high-bandwidth-benchmark.md)
