# MygramDB

[![CI](https://img.shields.io/github/actions/workflow/status/libraz/mygram-db/ci.yml?branch=main&label=CI)](https://github.com/libraz/mygram-db/actions)
[![Version](https://img.shields.io/github/v/release/libraz/mygram-db?label=version)](https://github.com/libraz/mygram-db/releases)
[![codecov](https://codecov.io/gh/libraz/mygram-db/branch/main/graph/badge.svg)](https://codecov.io/gh/libraz/mygram-db)
[![License](https://img.shields.io/badge/license-MIT-blue)](https://github.com/libraz/mygram-db/blob/main/LICENSE)
[![C++17](https://img.shields.io/badge/C%2B%2B-17-blue?logo=c%2B%2B)](https://en.cppreference.com/w/cpp/17)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-lightgrey)](https://github.com/libraz/mygram-db)
[![Docs](https://img.shields.io/badge/docs-mygramdb.libraz.net-2563eb)](https://mygramdb.libraz.net/ja/)
[![Docker](https://img.shields.io/badge/docker-ghcr.io-blue?logo=docker)](https://github.com/libraz/mygram-db/pkgs/container/mygram-db)
[![MySQL](https://img.shields.io/badge/MySQL-8.4%20%7C%209.7%20%7C%2026.x-blue?logo=mysql)](https://dev.mysql.com/)
[![MariaDB](https://img.shields.io/badge/MariaDB-10.11%20%7C%2011.x%20%7C%2012.x-blue?logo=mariadb)](https://mariadb.org/)

**MygramDB は、GTID binlog レプリケーションで MySQL/MariaDB と同期し続けるインメモリ全文検索エンジンです。** MySQL/MariaDB を正本のまま書き込みをすべて任せ、検索トラフィックだけを TCP または HTTP で MygramDB に送ります。アプリケーションの書き込み経路は変わりません。

📖 **[ドキュメント](https://mygramdb.libraz.net/ja/)** &nbsp;·&nbsp; **[はじめに](https://mygramdb.libraz.net/ja/docs/getting-started)** &nbsp;·&nbsp; **[Docker デプロイ](https://mygramdb.libraz.net/ja/docs/docker-deployment)**

## できること

- **n-gram 全文検索** — boolean・フレーズ検索、filter、ソート、BM25 ランキング、highlight、fuzzy、FACET、同義語展開をすべてメモリ上で実行します。[クエリ構文](https://mygramdb.libraz.net/ja/docs/query-syntax) · [クエリ](https://mygramdb.libraz.net/ja/docs/queries)
- **GTID binlog レプリケーション** — MySQL 8.4/9.7/26.x（タグ付き GTID を含む）と MariaDB 10.11+/11.x/12.x から INSERT / UPDATE / DELETE と対応する DDL を取り込みます。[MySQL レプリケーション](https://mygramdb.libraz.net/ja/docs/replication)
- **スナップショットと再開** — `SYNC` でテーブルから初期 index を構築し、`DUMP SAVE`/`DUMP LOAD` で保存した状態から記録済みの GTID 位置へ復帰します。[スナップショット](https://mygramdb.libraz.net/ja/docs/snapshot)
- **TCP と HTTP** — 検索と管理コマンドを扱うテキストプロトコルと、検索・ドキュメント取得・ヘルスチェック・メトリクスを扱う HTTP API を提供します。[プロトコル](https://mygramdb.libraz.net/ja/docs/protocol) · [HTTP API](https://mygramdb.libraz.net/ja/docs/http-api)
- **多言語テキスト** — ICU の NFKC 正規化により、CJK などの文字体系も一貫して index・照合します。[仕組み](https://mygramdb.libraz.net/ja/docs/how-it-works)
- **クライアントライブラリ** — C/C++ はこのリポジトリに同梱し、Go・Node.js・Python は別リポジトリで提供しています。[go-mygram-client](https://github.com/libraz/go-mygram-client) · [node-mygramdb-client](https://github.com/libraz/node-mygramdb-client) · [python-mygramdb-client](https://github.com/libraz/python-mygramdb-client)
- **binlog 関連ライブラリ** — binlog のワイヤーフォーマットは libmybinlog がデコードし、不正な入力は推測で読まずに拒否します。mysql-event-stream は同じデコード処理を土台にした MySQL/MariaDB 向けの独立した CDC エンジンで、Node.js と Python のバインディングを備えています。[libmybinlog](https://github.com/libraz/libmybinlog) · [mysql-event-stream](https://github.com/libraz/mysql-event-stream)

ソースサーバーには `log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`、`binlog_row_metadata=FULL`、`binlog_checksum=CRC32` が必要です。MySQL ではさらに `gtid_mode=ON` と `binlog_transaction_compression=OFF` を設定し、`binlog_row_value_options` から `PARTIAL_JSON` を外します。MariaDB では `log_bin_compress=OFF` にし、`binlog_storage_engine` は設定しません。ソース自身がレプリカの場合は `log_replica_updates=ON`（MariaDB は `log_slave_updates=ON`）も必要です。MygramDB は起動時にすべて検査し、満たさない項目があれば起動しません。

## インストール

各 [GitHub リリース](https://github.com/libraz/mygram-db/releases/latest) に、x86_64 と arm64 向けの RPM（EL9/EL10）と DEB（Ubuntu 22.04/24.04）パッケージを添付しています。

```bash
# RHEL / AlmaLinux / Rocky Linux 9 (クライアントライブラリは MySQL のリポジトリから入ります)
sudo dnf install https://dev.mysql.com/get/mysql84-community-release-el9-1.noarch.rpm
sudo dnf module disable -y mysql
sudo dnf install ./mygramdb-*.el9.x86_64.rpm

# RHEL / AlmaLinux / Rocky Linux 10 (クライアントライブラリは AppStream から入ります)
sudo dnf install ./mygramdb-*.el10.x86_64.rpm

# Ubuntu
sudo apt install ./mygramdb_*_amd64.deb
```

コンテナイメージは `ghcr.io/libraz/mygram-db`（`linux/amd64`・`linux/arm64`）です。

```bash
docker pull ghcr.io/libraz/mygram-db:latest
```

## はじめに

設定例をコピーして MySQL の接続先、index するテーブル、`network.allow_cidrs` を設定し、サービスを起動して既存の行を読み込みます。

```bash
sudo cp /etc/mygramdb/config.yaml.example /etc/mygramdb/config.yaml
sudoedit /etc/mygramdb/config.yaml
sudo systemctl enable --now mygramdb
mygram-cli -h 127.0.0.1 -p 11016
```

```text
127.0.0.1:11016> SYNC articles
SYNC STARTED table=mydb.articles
127.0.0.1:11016> SEARCH articles hello world
(3 results, showing 3)
1) 387
2) 205
3) 101
```

`SYNC STATUS` が `COMPLETED` を返した後は、binlog レプリケーションが index を最新に保ちます。設定の詳細は [はじめに](https://mygramdb.libraz.net/ja/docs/getting-started) を、MySQL 同梱の Docker Compose 構成は [Docker デプロイ](https://mygramdb.libraz.net/ja/docs/docker-deployment) を参照してください。

## 環境変数からの資格情報

MygramDB は次の変数を自身で読み取り、対応する設定キーより優先します。

| 変数 | 上書きするキー |
| --- | --- |
| `MYGRAM_MYSQL_HOST` / `MYGRAM_MYSQL_PORT` | `mysql.host` / `mysql.port` |
| `MYGRAM_MYSQL_USER` / `MYGRAM_MYSQL_PASSWORD` | `mysql.user` / `mysql.password` |
| `MYGRAM_MYSQL_DATABASE` | `mysql.database` |
| `MYGRAM_API_ADMIN_TOKEN` | `api.admin_token` |

空文字列を設定した変数は未設定として扱います。`.env` の `API_ADMIN_TOKEN` は別物で、Docker の entrypoint が生成する `config.yaml` に書き込む値です。同梱の compose では `API_ADMIN_TOKEN` を、バイナリを直接動かす場合は `MYGRAM_API_ADMIN_TOKEN` を使ってください。`CONFIG VERIFY` はこれらの上書きを適用せずにファイル単体を検査するため、上書きに依存した構成はサーバーが起動できる場合でも不足として報告されます。

MySQL の接続先は起動時に確定します。`mysql.host` や `mysql.port` の変更には再起動が必要で、自動再接続が別の接続先へ移ることはなく、ソースサーバーの UUID が変わった場合は拒否します。

## ネットワークの安全性

同梱の Docker 環境では、サーバーはコンテナ内の全インターフェースで待ち受けますが、ホスト側に公開するポートは localhost に限っています。TCP か、有効にした HTTP API のどちらかをループバック以外に bind するには `api.admin_token` が必須で、未設定なら設定を拒否します。推測されにくい十分に長い値にしてください。この環境のように `api.admin_token` を設定した場合、TCP 接続では管理コマンド（`SET`、`SHOW VARIABLES`、`DUMP`、`SYNC`、`REPLICATION`、`OPTIMIZE`、`CACHE`、`CONFIG`、`DEBUG`）の前に同一接続で `AUTH <token>` を送る必要があります。HTTP の `POST /optimize`、`GET /config`、`GET /replication/status` は同じトークンを `Authorization: Bearer <token>` として受け取ります。トークンを設定していなければ、接続を許可されたクライアントは誰でもこれらを実行できます。`GET /info`、`/health/ready`、`/health/detail`、`/metrics` はトークンなしでも応答しますが、レプリケーションの項目は省かれます。`.env` のパスワードやトークンがプレースホルダーのままだと、MygramDB のコンテナは該当する変数名をエラーに出して終了します。

TCP ポートは限定した `NETWORK_ALLOW_CIDRS` と、プライベートまたは暗号化されたネットワークの内側に置いてください。プロトコルは `AUTH` トークンを暗号化せず、IPv4/IPv6 の全許可リストと public bind の組み合わせは拒否します。Docker ではサーバーから見えるアドレスがクライアントのホストではなく bridge gateway になるため、同梱の compose は bridge のレンジを許可し、公開範囲は loopback への ports マッピングで絞っています。[ネットワークセキュリティ](https://mygramdb.libraz.net/ja/docs/configuration#ネットワークセキュリティ)

## ソースからビルド

```bash
make build        # build/ に configure してビルド
make test         # SLOW と LOAD を除く高速ティア
make e2e-test     # Docker 上の MySQL に対する E2E スイート
make install      # バイナリとファイルをインストール
```

ビルドの前提条件と CMake オプションは [開発ガイド](https://mygramdb.libraz.net/ja/docs/development) にまとめています。

## ドキュメント

ドキュメントは [mygramdb.libraz.net](https://mygramdb.libraz.net/ja/) に日本語と英語で公開しています。

- **学ぶ** — [はじめに](https://mygramdb.libraz.net/ja/docs/getting-started) · [仕組み](https://mygramdb.libraz.net/ja/docs/how-it-works) · [アーキテクチャ](https://mygramdb.libraz.net/ja/docs/architecture)
- **ガイド** — [インストール](https://mygramdb.libraz.net/ja/docs/installation) · [Docker デプロイ](https://mygramdb.libraz.net/ja/docs/docker-deployment) · [運用](https://mygramdb.libraz.net/ja/docs/operations) · [v1.12 へのアップグレード](https://mygramdb.libraz.net/ja/docs/upgrade-v1.12)
- **リファレンス** — [設定](https://mygramdb.libraz.net/ja/docs/configuration) · [プロトコル](https://mygramdb.libraz.net/ja/docs/protocol) · [HTTP API](https://mygramdb.libraz.net/ja/docs/http-api) · [クライアントライブラリ](https://mygramdb.libraz.net/ja/docs/client-library) · [リリースノート](docs/releases/README.md)

## ライセンス

[MIT](LICENSE)
