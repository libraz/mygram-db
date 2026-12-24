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

ソースサーバーには `log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`、`binlog_row_metadata=FULL`、`binlog_checksum=CRC32` が必要です。MySQL ではさらに `gtid_mode=ON` と `binlog_transaction_compression=OFF` を設定し、`binlog_row_value_options` から `PARTIAL_JSON` を外します。MariaDB では `log_bin_compress=OFF` にし、`binlog_storage_engine` は設定しません。ソース自身がレプリカの場合は `log_replica_updates=ON`（MariaDB は `log_slave_updates=ON`）も必要です。MygramDB は起動時にこれらの設定を検査し、満たさない項目があれば起動しません。接続に使うアカウントには、index するテーブルへの `SELECT` と、`REPLICATION SLAVE`、`REPLICATION CLIENT` の権限が必要です。[ソースの要件](https://mygramdb.libraz.net/ja/docs/replication#mysql-%E3%82%B5%E3%83%BC%E3%83%8F%E3%82%99%E3%83%BC%E8%A6%81%E4%BB%B6)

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

設定例をコピーして、MySQL の接続先、index するテーブル、他と重複しない `replication.server_id`、`network.allow_cidrs` を設定し、サービスを起動して既存の行を読み込みます。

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

資格情報をファイルに書きたくない場合は、サーバーの環境変数 `MYGRAM_MYSQL_USER`、`MYGRAM_MYSQL_PASSWORD`、`MYGRAM_API_ADMIN_TOKEN` で渡せます。環境変数はファイルの値より優先されます。同梱の compose では、代わりに `.env.example` にある変数名を使います。[変数の一覧](https://mygramdb.libraz.net/ja/docs/configuration#mysql-mariadb-接続)

## ソースからビルド

```bash
make build        # build/ に configure してビルド
make test         # SLOW と LOAD を除く高速ティア
make e2e-test     # Docker 上の MySQL に対する E2E スイート
make install      # バイナリとファイルをインストール
```

ビルドの前提条件と CMake オプションは [開発ガイド](https://mygramdb.libraz.net/ja/docs/development) にまとめています。

## ネットワークの安全性

デフォルトでは、サーバーはループバックだけで待ち受け、`network.allow_cidrs` にないクライアントをすべて拒否します。TCP か HTTP をそれ以外のアドレスに bind するには `api.admin_token` が必要で、`0.0.0.0/0` や `::/0` との組み合わせは拒否します。トークンを設定すると、TCP 接続では管理コマンドの前に `AUTH <token>` を送る必要があります。設定しなければ、接続を許可されたクライアントは誰でも管理コマンドを実行できます。

サーバーは TLS に対応していないため、トークン、クエリ、検索結果は暗号化されずに流れます。ポートはプライベートまたは暗号化されたネットワークの内側に置いてください。同梱の compose は、ポートを localhost だけに公開します。コンテナのヘルスチェックは `127.0.0.1` から接続するので、`NETWORK_ALLOW_CIDRS` には `127.0.0.1/32` を残してください。[ネットワークセキュリティ](https://mygramdb.libraz.net/ja/docs/configuration#ネットワークセキュリティ) · [管理操作の認証](https://mygramdb.libraz.net/ja/docs/configuration#管理操作の認証)

## ドキュメント

ドキュメントは [mygramdb.libraz.net](https://mygramdb.libraz.net/ja/) に日本語と英語で公開しています。

- **学ぶ** — [はじめに](https://mygramdb.libraz.net/ja/docs/getting-started) · [仕組み](https://mygramdb.libraz.net/ja/docs/how-it-works) · [アーキテクチャ](https://mygramdb.libraz.net/ja/docs/architecture)
- **ガイド** — [インストール](https://mygramdb.libraz.net/ja/docs/installation) · [Docker デプロイ](https://mygramdb.libraz.net/ja/docs/docker-deployment) · [運用](https://mygramdb.libraz.net/ja/docs/operations) · [v1.15 へのアップグレード](docs/releases/v1.15.0.md#upgrade-actions-required)
- **リファレンス** — [設定](https://mygramdb.libraz.net/ja/docs/configuration) · [プロトコル](https://mygramdb.libraz.net/ja/docs/protocol) · [HTTP API](https://mygramdb.libraz.net/ja/docs/http-api) · [クライアントライブラリ](https://mygramdb.libraz.net/ja/docs/client-library) · [リリースノート](docs/releases/README.md)

## ライセンス

[MIT](LICENSE)
