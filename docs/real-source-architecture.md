# 実入力 Recorder

本節は実入力対応と検証基盤の構成を記述する。実入力は `record-live`、検証は `verify-live`、バッファと出力の見積りは `plan-live`。固定周期の Mock と live は別の入力経路を使い、Writer、Queue、Owned Lease、Durability Coordinator、CRC、Commit Journal、Loss Ledger は共有する。1つの live config に UDP・ROS 2・SocketCAN を並べると、1つの非チャンク・非圧縮 MCAP に出力する。live と Mock の同一ファイルへの混在は今回の構成に含まれない。

## 責務と所有権

- `live/network.rs` と `live/ros.rs` は OS/Middleware の受信と正規化を担当する。Source ごとのスレッドが非ブロッキング受信し、入力がないときは fd の readiness を待つ。最大読取り待ち10 msで停止条件を再確認する。
- 共通 Ingress は観測連番と受信時刻を付与する。受信済み bytes をスレッド専用 scratch から Source 別の事前確保済み Owned Lease に格納する。Identity の UDP/CAN は scratch→Lease へ一度格納する。Zstd では Lease へ直接圧縮する。ROS 2 は Middleware と pipe でコピーが生じるが、CDR のデシリアライズ・再生成・JSON変換は行わない。
- `transform.rs` は入力と出力の slice と再利用可能なコンテキストを扱う。1入力→1出力。変換結果の長さを Codec が記録し、変換失敗では成功レコードを生成せずロス台帳に記録する。`codec.rs` はエンベロープ、Encoding、解釈を担当する。余分な変換は単一の設定段で拒否する。ROS 2 の `cdr` は identity のみ。
- 変換は同一 Source の受信スレッド内で行い、Source 内順序を維持する。バッファ数、scratch サイズ、Queue サイズ、Groupメタデータ、MCAP 最大出力量を制限する。Queue が満杯のときは `queue_full`、空き Owned Lease がないときは既存の `dma_pool_exhausted` 理由を再利用する。同期・コピーの別スレッドを待つ第2の Transform Queue は導入していない。
- 入力スレッドを停止して処理中の変換を完了し、Queue を閉じる。ROS 2ブリッジを独立のプロセスグループで起動することで、端末のCtrl-CはRecorderの停止処理を起動し、Ingress側がブリッジを終了・回収できる。Writer が元の I/O Completion まで Lease を保持し、Coordinator が最終データと Journal を同期、Monitor が Loss Ledger を同期してから Summary を確定する。入力側 socket や DDS に残っていて Recorder がまだ観測していないメッセージは drain の保証範囲外。

## 時刻・連番・上流欠損

`sequence` は Source ごとに0から始まる Recorder 観測連番。観測後に切詰め・変換失敗・QueueFull があれば台帳上の穴になる。MCAP の32 bit連番を周回させず、枯渇時は入力エラーにする。Source 間の順序は Writer の実際の並べ方で、全体を時刻ソートしない。

`log_time` は開始時点の Unix ns に `Instant` の経過を加えた受信時刻。これは Recorder が受信を処理した時刻で、Kernel の物理受信精度や NTP 同期精度は保証しない。ROS 2 Middleware が正の送信時刻を渡した場合は `publish_time` に使い、送信側時計の精度は未確定。取得できない場合は `log_time` を代用し、Channel の `publish_time_origin` に出所を記録する。UDP/CAN には送信時計を推定しない。

UDP の `SO_RXQ_OVFL` は、カーネルが後続の受信に付与したソケット累積値だけを別カウンタに集計する。未取得分の sequence は作らない。付与が観測できなければ値は null。実受信API/Bridge のエラーは `receive_error` として記録し、正常終了として扱わない。既存 Writer の書込み失敗・同期失敗は Unknown。入力が有限の到着包絡線を持つという前提を置かず、`plan-live` の判定は Unknown。Mock の fps や予定件数を設定する必要はない。

## Encoding v1

MCAP プロファイルは `predictable-recorder-live-v1`。ROS 2 Channel は `cdr` と `ros2msg` Schema を持ち、本文がそのまま CDR となる。ROS Bridge は静的に指定した Topic 型を解決し、インストールされた `.msg` と依存型を収集してから起動確認を返す。型や定義が不足する場合は MCAP ファイルを作成しない。QoS は `sensor-data`（ROS既定の sensor data）または `reliable`（keep-last 10）。ネイティブ SDK を Rust のビルド条件から分離するため、別プロセスの [rclpy raw subscription](https://raw.githubusercontent.com/ros2/rclpy/jazzy/rclpy/rclpy/node.py) を採用した。型定義とフレームは上限付き pipe を通り、フレーム先頭の12 byteは little endian の長さ u32 と [Middleware の送信時刻 u64](https://raw.githubusercontent.com/ros2/rclpy/jazzy/rclpy/src/rclpy/subscription.cpp)。ROS bag 用 profile は付与しない。[MCAP Encoding Registry](https://mcap.dev/spec/registry#ros2msg)

UDP は `recorder-udp-v1`、CAN は `recorder-socketcan-v1`。本文は**固定56 byteヘッダー＋可変長本文**。数値は little endian。未使用 byte は0。Transform は0=identity、1=Zstd level 1。MCAP Channel にも方式、バージョン、最大入力サイズを記録する。Schema の Encoding は `recorder-binary-layout-json-v1`。Schema Data に codec 名、版、ヘッダー内の各フィールドの位置・長さ・型、数値のエンディアン、ビット定義、予約領域、本文の復元方法を JSON で埋め込む。旧 `recorder-binary-v1` の UDP/CAN Schema も同じ v1 ワイヤー形式で検証できる。埋め込み仕様は [UDP](../src/v2/live/schemas/recorder-udp-v1.json) と [SocketCAN](../src/v2/live/schemas/recorder-socketcan-v1.json)。独立 Decoder では `--schemas` で取り出せる。

| Offset | 長さ | 共通・UDP | CAN |
|---|---:|---|---|
| 0 | 1 | Codec バージョン 1 | 同左 |
| 1 | 1 | Transform ID | 同左 |
| 2–3 | 2 | 送信元・宛先 family。4=IPv4、6=IPv6、宛先0は未取得 | 2 は0=Classical、1=FD。3 は Linux FD Flags（BRS、ESI 等） |
| 4 | 4 | 変換前の実 Payload 長 | 同左 |
| 8 | 4 | 受信 Interface index。0は未取得 | Interface index |
| 12–15 | 4 | 送信元・宛先 Port（u16×2） | Linux raw CAN ID（EFF/RTR/ERRを含む） |
| 16–19 | 4 | IPv6送信元 scope ID | 16は Classical DLC（len8_dlc が有効なら保持）。FD の生 DLC 未取得は255 |
| 24–39 | 16 | 送信元 IP octets。IPv4 は先頭4 byte | 予約 |
| 40–55 | 16 | 宛先 IP octets。IPv4 は先頭4 byte | 予約 |
| 56〜 | 可変 | Datagram本文（0 byteも可）または Zstd frame | データ本文。RTR の要求長はDLCに保存 |

UDP は `recvmsg` の pktinfo と `MSG_TRUNC` を使う。CAN は Linux CAN_RAW、FD とエラーフレームの受信は設定で選択し、Interface名を Channel に保存する。独立の `tools/decode_live.py` は Rust の Codec を使わず、Payload とメタデータを復元する。CAN の表示では ERR、RTR、BRS/ESI、Classical CANの拡張DLCを反映する。[SocketCAN ABI](https://docs.kernel.org/networking/can.html) · [can-utilsの表示仕様](https://github.com/linux-can/can-utils/blob/master/lib.c)

## Transform の拡張境界

Source Backend は変換を知らず、受信 scratch と受信メタデータを Ingress に渡す。Ingress は生の受信 bytes とメタデータを1件の入力として扱う。Codec が元サイズ・版・Transform ID 付きの Envelope と出力スライスを決め、Transform がその本文領域へ直接書き込む。Encoder 側の実装は byte slice と出力容量だけを受け取る。ROS 2 の identity では CDR 本文全体が出力領域。出力 Lease は変換と Envelope の準備が完了してから Writer Queue に移り、元の I/O Completion で返却される。

将来非同期化する場合は、この Ingress 内の処理境界を有界の投入／完了経路へ置き換える。受信 scratch は次の受信で上書きされるため、非同期処理へ移す時は入力用の Owned Buffer を確保し、最後の参照が完了するまで保持する。完了メタデータで結果の形式・バージョン・元サイズを返し、Source 内の順序を確定してから Codec と Writer Queue に進める。停止時は新規投入を閉じ、変換を drain し、成功・失敗を台帳へ集計してから Writer を閉じる。現在の変換は受信スレッド内の有界な同期処理。

## 永続化とストリーミング検証

`verify-live` は MCAP の CRC を逐次計算し、ファイル上の実レコード境界を現在の Commit Group と照合する。区切りごとの Prefix CRC、確定フレーム集合、全体の Data Section/尾部、最終同期のサマリーを検査する。旧 Fixture Verifier と Commit Journal の読み取りを共有する。生 CDR と identity は読み取ったレコード内で検証し、Zstd は元サイズを上限に1件ずつ復元する。メッセージの全件一覧を保持しない。

Loss Ledger は Source 内でも順不同になり得る。最初に行単位で読み、欠損を Source 別ビット領域へ登録する。同一ビットの二重登録や、MCAP の連番が欠損ビットと交わる場合を拒否する。録画された連番の昇順、観測範囲内の値、合計件数を突き合わせることで、申告されていない穴も検出する。ビット領域は匿名の疎な一時ファイルに置き、欠損があるときだけ作る。`TMPDIR` が利用できて一時領域に余裕があることが必要。論理上の領域は観測連番8件あたり1 byteにページ丸めを加えたサイズ。ディスクの実使用量は欠損が触れたページとファイルシステムに依存する。録画 Source ごとの読取りキャッシュは4 KiB。

検証のメモリ上限は、登録済み Schema、最大レコードと展開サイズ、Source 数、現在の Commit Group（最大65,536件）に依存する。MCAP 総サイズやメッセージ総数の128 MiB／262,144件制限は `verify-live` から外した。Recovery は破損・途中終了ファイルに対する別の機能で、従来の **128 MiB・262,144メッセージ**の上限を適用する。

[実行と検証結果](real-source-e2e.md)
