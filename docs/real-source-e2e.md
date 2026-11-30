# 実入力の実行・検証

## 実行コマンド

Rust ビルドに ROS 2 SDK は不要。ROS 2 を使うときは ROS の環境を読み込み、Python の `rclpy`・`ament_index_python`・`rosidl_runtime_py`・対象メッセージを利用できる状態で起動する。独立 Python Decoder の Zstd 復元は Linux の `libzstd.so.1` を使用する。

```sh
cargo build --release --locked
mkdir -p target
target/release/recorder plan-live --config configs/live-udp.toml
target/release/recorder record-live --config configs/live-udp.toml \
  --duration-sec 10 --output target/live-udp.mcap
target/release/recorder verify-live --input target/live-udp.mcap
target/release/recorder recover --input target/live-udp.mcap --dry-run
python3 -B tools/decode_live.py target/live-udp.mcap
```

上の手動録画の UDP 宛先は localhost の2368・2369。次の試験プログラムは送信側も起動し、100 Hz、空 Datagramを含む可変長データ、意図的な切詰め、宛先・Interface、identity/Zstd 復元を照合する。出力先は毎回新規パスとする。

```sh
python3 -B tools/test_real_sources.py --mode udp --out target/udp-test --seconds 3
python3 -B tools/test_real_sources.py --mode udp --out target/udp-ring --seconds 3 --writer io-uring
python3 -B tools/test_real_sources.py --mode udp --out target/udp-stop --seconds 3 --stop-early
```

## 実 CAN / ROS 2 の再現

管理者が準備した未使用 vcan Interface を用いる。新規作成の例（実 CAN バスへは送信しない）。

```sh
sudo modprobe vcan
sudo ip link add dev vcan0 type vcan
sudo ip link set dev vcan0 mtu 72
sudo ip link set dev vcan0 up
python3 -B tools/test_real_sources.py --mode can --interface vcan0 --out target/can-test
python3 -B tools/decode_live.py target/can-test/run.mcap --candump
```

ROS 2の環境 setup を読み込んだシェルで実行する。試験はテスト Topic に String と Image を配信し、別プロセスで生 CDR を受信する。送信側で生成した CDR と Record Payload を比較する。混在版では UDP・CANも同時に送り、1ファイルの各 Channel・Payload・観測連番・CRC・Journal・最終同期を照合する。

```sh
python3 -B tools/test_real_sources.py --mode ros --out target/ros-test --seconds 10
python3 -B tools/test_real_sources.py --mode mixed --interface vcan0 \
  --out target/mixed-test --seconds 12
target/release/recorder record-live --config configs/live-mixed.toml \
  --duration-sec 12 --output target/live-mixed.mcap
```

## ホストで一括検証

専用 `vcan0` を起動し、CAN FD用にMTUを72に設定してから、引数なしで実行する。

```sh
./tools/test_live.sh
```

スクリプトはリリースビルドの後にUDP・CAN・ROS 2単独と3系統混在を実行する。シェルで読み込み済みのROS 2環境を優先する。ホストにROS 2がなければ、既存の `mcap-player-dev:rust-1.91.1-jazzy` をホストネットワークで起動して `vcan0` を参照する。ROS 2の探査範囲はlocalhost、テスト用ドメインは57。結果は毎回新規の `target/live-e2e.*/run/` に保存し、SKIPまたはFAILがあれば非ゼロで終了する。管理者による `vcan0` の準備手順は前節を参照。

直接Runnerを使う場合、実行可能なモードを実行して環境不足を `SKIP` とする。`--require-all` は混在を含む全試験の成功を要求する。

```sh
cargo build --release --locked
python3 -B tools/run_real_source_validation.py --interface vcan0 \
  --out target/live-real-qualification --require-all
```

UDP は identity/Zstd の100 Hz送信と空 Datagram、過大 Datagram を照合する。Loss Ledgerでは各UDP Sourceの連番0が `datagram_truncated` として記録されたことも照合する。CAN は Classical の len8 DLC、RTR、ERR、CAN FD の EFF/BRS/ESI と Payload を確認する。ROS 2 は String と小さい Image に加え、1、2、4 MiB の Image を送り、生 CDR、Schema と依存型、QoS を照合する。Topic名に試行のPIDを含め、Recorderの実行上限にDDS探査用の20秒を加える。混在試験は単一MCAPの全Channelを照合し、Source内の連番・時刻・内容をそれぞれ確認する。独立のRecorderプロセスグループにSIGINTを送り、最終データ同期、Journal同期、Loss Ledger同期と全Owned Buffer返却を確認する。`--writer io-uring` で利用可能な io_uring を選べる。

出力先に `results.json` と `results.csv` を保存する。JSON には Source 別件数、CSV には試験ごとの PASS・FAIL・SKIP、環境理由、確定件数、既知欠損が入る。`--require-all` で SKIP があった場合も両形式を保存して終了コード1を返す。

### ROS 2を既存のJazzyコンテナで試験する

ホストにROS 2をインストールしていなくても、ローカルに `mcap-player-dev:rust-1.91.1-jazzy` があれば、次のコマンドで実Publisherと実Subscriptionを同じコンテナ内で動かせる。`--mode ros` はROS 2単独、`--mode udp-ros` はUDPを同時に録画する。送信側ではCDRへシリアライズしたStringとImageを、実Publisherのraw送信APIへ渡す。そのバイト列をMCAP内のCDRと照合する。Jazzyの試験環境では型付き送信と別途シリアライズした参照データでアラインメント用のバイトが異なったため、4バイト境界に揃った試験データをraw送信する。

```sh
cargo build --release --locked
out=$(mktemp -d target/live-jazzy.XXXXXX)
docker run --rm --pull=never --network none --user "$(id -u):$(id -g)" \
  --env HOME=/tmp --env ROS_AUTOMATIC_DISCOVERY_RANGE=LOCALHOST --env ROS_DOMAIN_ID=57 \
  --mount "type=bind,source=$PWD,target=/workspace,readonly" \
  --mount "type=bind,source=$PWD/$out,target=/results" \
  --workdir /workspace --entrypoint /bin/bash mcap-player-dev:rust-1.91.1-jazzy -lc \
  'source /opt/ros/jazzy/setup.bash && python3 -B tools/test_real_sources.py --mode udp-ros --seconds 12 --stop-early --out /results/udp-ros'
```

この構成はループバックのみを使う。vcanを含む試験には、試験プロセスからアクセスできる専用vcanインターフェースが必要になる。

## ストリーミング Verifier と Schema

```sh
python3 -B tools/test_streaming_live.py --out target/live-streaming-qualification
python3 -B tools/decode_live.py target/live-real-qualification/udp/run.mcap --schemas
```

Fixture スイートは、旧／新 UDP と CAN の同一 Payload 復元、CANの表示内容、CRCとPayloadの破損、宣言された Transform と本文の不一致、Schema改変、Journal の CRC改変／メンバー欠損、重複連番・申告なしの穴・不整合な欠損、順不同の正しい欠損を検査する。Source間で `log_time` が前後する一方で各Sourceの順序が正しい録画も受理する。Footer CRCの検査はRust Verifierと独立Decoderの両方で実行する。8 MiB と272 MiB に近い2ファイルはメッセージサイズをともに1 MiBとしてピーク RSS を比較する。`/usr/bin/time` を利用する。ケース名、ファイルサイズ、ピーク RSS は `results.json` と `results.csv` に保存する。Fixture はディスク上に独立に生成した試験データで、DDS や NVMe の耐障害性は評価対象外。

## 2026-11-30の検証結果

### vcan設定後の一括試験

ホストの `vcan0`（MTU 72）と既存Jazzyイメージを使い、`2516dcd` の `./tools/test_live.sh` をSync Writerで実行した。UDP、CAN、ROS 2の単独試験は順に400件、402件、40件を確定し、4試験すべてPASSした。

3系統混在は約10.8秒で5 Channel、4,202件を単一MCAPに確定した。内訳はUDP IdentityとZstdが各1,000件、SocketCANが2,002件、ROS 2 StringとImageが各100件。1・2・4 MiBの画素データを含むCDR、Classical CAN／CAN FD、全Sourceの連番とPayloadを独立Decoderで照合した。全Channelの取得時刻は約9.88秒重複した。Source内の時刻順を維持し、Source間では4件の時刻の逆転を観測した。

既知欠損は意図的なUDP切詰め2件のみ。SIGINT後の最終データ同期、Commit JournalとLoss Ledgerの同期、全Owned Bufferの返却を確認した。独立Verifierの再実行も合格した。[一括結果JSON](real-source-evidence/qualification-2026-11-30/vcan-all.json) · [一括結果CSV](real-source-evidence/qualification-2026-11-30/vcan-all.csv)

### vcan設定前の検証

GitHubの `master` は `f753d7d`。Linux 7.0.0-30-generic、Rust 1.91.1、Python 3.12.3で、`cargo fmt --check`、Clippy、Rust **69テスト**が通過した。ROS 2 SDKなしでビルドした。グループSIGINTのROS Bridge Fixtureは同じテストを基点で実行するとブリッジ分離の検査に失敗し、変更後は最終同期・全Lease返却・独立Verifierまで通過した。

| 試験 | 結果 |
|---|---|
| ホスト実UDP Sync・io_uring | 各PASS。Identity 200件とZstd 200件、意図した切詰め2件の理由・連番、全Channel、グループSIGINT、最終同期と全バッファ返却を確認 |
| 旧Schemaの実UDP録画 | PASS。基点のRecorderが出力した400件を変更後のVerifierと独立Decoderで照合。新Schemaの実UDP録画を基点のVerifierでも検証 |
| SocketCAN ABI、ROS Bridge Fixture | PASS。Classical/FDのABI、4 MiBのCDR、グループSIGINT、最終同期、Recoveryを確認 |
| ストリーミングFixture | 20ケースPASS。8,389,207 byteで5,388 KiB、285,221,455 byteで5,412 KiBのピークRSS。入力が約34倍、RSS差は24 KiB |
| サンドボックスのネイティブ試験 | SKIP。UDP・CANのソケットおよびio_uringは `EPERM`、ROS 2 Pythonモジュールなし |
| ホスト実CAN・実ROS 2・3系統の実混在 | SKIP。`vcan0` がなく、`rclpy` が未導入。分離したテスト用ネットワーク名前空間の作成も権限不足 |

ホスト本体とは別に、既存Jazzyイメージを追加権限なしで起動して実ROS 2を検証した。ROS 2単独はString 80件＋Image 80件、UDP同時録画はIdentity 1,000件＋Zstd 1,000件＋String 100件＋Image 100件でPASS。Imageは4 byte、1・2・4 MiBの画素データを含むCDRを送信バイトと照合した。UDPの意図的な切詰め2件、グループSIGINT、最後の各同期、全バッファ返却と独立Verifierも確認した。[JazzyのJSON](real-source-evidence/qualification-2026-11-30/docker-jazzy.json) · [JazzyのCSV](real-source-evidence/qualification-2026-11-30/docker-jazzy.csv)

Mockは同じNVMe／ext4、CPU 0–7、2系統×1 MiBで、基点と変更後を交互に各3回測定した。通常ペースでは最終同期込みの中央値が1.0145→1.0156 GB/s、観測最大Queueが12→13枠。短時間高ペースでは1.4163→1.4345 GB/s、最大Queueが64→57枠。基点の短時間高ペース1試行に申告済み欠損が1件あり、変更後は0件。全12試行でVerifier合格、Unknown・破損・期限超過は0。全走行は0.09～0.18秒の入力で、差の原因と持続帯域は未確定。[検証とMock比較のJSON・CSV](real-source-evidence/qualification-2026-11-30)

## 先行検証の結果

基点は GitHub master `f753d7d`。Linux 7.0.0-30-generic。サンドボックスでは UDP ソケット、CAN ソケット、io_uring に権限制限がある。ホストで必要な許可を得て既存設定のまま実行した。フォーマット、Clippy、Rust **68テスト**が通過。

| 試験 | ステータス | 根拠 |
|---|---|---|
| 実 UDP・Sync | PASS | 200＋200件、空／可変長／元 Payload、送受信メタデータと意図した2件の切詰めを照合。SIGINT、最終同期、独立 Reader/Verifier、Recovery 合格 |
| 実 UDP・io_uring | PASS | 同じ400件と切詰め2件を照合。SIGINT と全 Lease の返却を確認 |
| SocketCAN ABI Fixture | PASS | Classical DLC、RTR と ERR、FD 長とフラグの正規化 |
| ROS Bridge Fixture | PASS | CDR と時刻、4 MiBの pipe フレーム、壊れた Payload の拒否、Schema handshake 障害、Recovery |
| ストリーミング Fixture | PASS | 17ケース。前回取得した旧形式の UDP 実録画も互換性確認 |
| vcan 実入力 | SKIP | ホストに `vcan0` がない |
| 実 ROS 2 String / Image | SKIP | ホストに `rclpy` がない |
| 3系統の実混在 | SKIP | vcan と ROS 2 が両方必要 |

272 MiB相当（285,221,448 byte、1 MiB × 272件）の Verifier ピーク RSS は **5,420 KiB**。8 MiB相当（8,389,200 byte）は **5,620 KiB**。アドレス空間割当やOS差があるため、200 KiBの逆転自体に意味を持たせていない。この比較で入力ファイル総容量に比例した RSS 増加は観測しなかった。

成果コミット `4229f59` の再検証でも Rust 68テストと Fixture 17ケースが通過した。ピーク RSS は8 MiB相当で5,436 KiB、272 MiB相当で5,364 KiB。ホスト上の Sync と io_uring は各400件を確定し、意図的な切詰め2件、SIGINT、最終同期、独立照合を確認した。サンドボックスのネイティブ試験はすべてSKIPで、厳格モードは結果を保存して終了コード1を返した。ホストの実CAN・実ROS 2・実混在も上表と同じ理由でSKIP。[再検証の JSON と CSV](real-source-evidence/practical/recheck)

### 既存 Mock の軽量比較

同一 NVMe、CPU 0–7、2系統×1 MiB、各3反復。録画帯域は最終同期までの中央値。

| 入力 | 基点 → 変更後 GB/s | 最大 Queue | 既知欠損 / Unknown |
|---|---:|---:|---:|
| 通常ペース | 1.0157 → 1.0156 | 12 → 12 | 0 / 0 |
| 0.09秒の高ペース | 1.4561 → 1.3958 | 57 → 61 | 0 / 0 |

高ペース中央値は約4.1%低く、短時間の3反復から原因を特定していない。全12試行が独立 Verifier に合格。SSD の持続性能とバーストの無退行は未確認。

```sh
python3 -B tools/bench_durability.py --before /path/to/f753d7d/recorder \
  --recorder target/release/recorder --out target/mock-live-regression
```

[入力と形式の仕様](real-source-architecture.md) · [今回の実測結果](real-source-evidence/practical) · [過去の実測結果](real-source-evidence)
