# ReelFS (`reel`)

Cloudflare R2 / S3 互換ストレージ上の動画・音声・画像ファイルをローカルファイルのように扱える、メディアストリーミング特化型の FUSE 仮想ファイルシステムです。

## 主な特徴

- **省ディスク**: ファイル全体をローカルに保存せず、容量上限付き RAM キャッシュ（`moka`）でストリーミング再生
- **高速な再生開始**: MP4 の先頭 + `moov` atom、WAV/MKV/FLAC/PNG 等の先頭ヘッダをピン留めしてオープン時の RTT を最小化
- **プリフェッチ & シークキャンセル**: シーケンシャル再生を検知して最大 6 チャンクを並列先読みし、シーク時は古い通信を即時キャンセル
- **可逆圧縮**: 非圧縮 PCM（`wav` / `aiff`）や非圧縮画像（`bmp` / `tga` / `ppm`）を `zstd` で圧縮して保存
- **ロックフリー & 安全な上書き・削除**:
  - 4 MiB 不変チャンク構造
  - `cp` 上書き時のアトミック置換（新 `.meta` 確定後に旧 `file_id` を `trash/` へ移動）
  - 手動 GC（`reel gc`）による `trash/`・孤立チャンクの回収
- **OS ゴミファイル除外**: `.DS_Store` / `._*` / `Thumbs.db` / `desktop.ini` 等の書き込みを拒否

## 対応フォーマット

| カテゴリ | 拡張子 | 扱い |
|---|---|---|
| 動画 (ISO BMFF) | `mp4`, `m4v`, `mov`, `m4a`, `3gp`, `3g2` | 先頭 16 KiB + `moov` ピン留め（10 MiB 超は `chunks/<id>/header` に外部保存）、無圧縮 |
| 動画 (コンテナ) | `mkv`, `webm`, `mka`, `avi`, `flv`, `ts`, `m2ts` | 先頭 64 KiB ピン留め、無圧縮 |
| 音声 (非圧縮) | `wav`, `wave`, `aiff`, `aif` | ヘッダピン留め + `zstd` 圧縮 |
| 音声 (圧縮/ロスレス) | `flac`, `mp3`, `aac`, `ogg`, `opus`, `wma` | 先頭 16 KiB ピン留め、無圧縮 |
| 画像 (圧縮) | `jpg`, `jpeg`, `png`, `webp`, `gif`, `avif`, `heic`, `heif`, `tiff`, `tif`, `svg` | 先頭 16 KiB ピン留め、無圧縮 |
| 画像 (非圧縮) | `bmp`, `tga`, `ppm` | 先頭 16 KiB ピン留め + `zstd` 圧縮 |
| その他通常ファイル | `.srt` 等の任意拡張子 | 通常ファイルとして保存・読み出し（無圧縮） |

## 前提条件・ビルド

- Rust ツールチェイン（`cargo`）
- **macOS**: [FUSE-T](https://www.fuse-t.org/)（推奨）または macFUSE + `pkgconf`
  ```bash
  brew install pkgconf
  brew install --cask fuse-t
  PKG_CONFIG_PATH="/usr/local/lib/pkgconfig:/opt/homebrew/lib/pkgconfig" cargo build --bin reel --release
  ```
- **Linux**: `/dev/fuse` および `fusermount3`（`fuse3` パッケージ）
  ```bash
  cargo build --bin reel --release
  ```
- **Windows**: CLI / テストビルド対応済み（WinFSP マウントは Phase 4 で実装予定）

## 使い方

### 1. 認証情報の保存（`~/.reel/credentials.toml`）

```bash
reel auth \
  --bucket <BUCKET_NAME> \
  --endpoint https://<ACCOUNT_ID>.r2.cloudflarestorage.com \
  --access-key-id <ACCESS_KEY_ID> \
  --secret-access-key <SECRET_ACCESS_KEY>
```

ローカルの MinIO（HTTP）を使う場合は `--allow-http` を付けます。

### 2. フォアグラウンドでマウント

```bash
mkdir -p ~/reelfs-mnt
reel mount ~/reelfs-mnt
```

S3 なしでローカルディレクトリをバックエンドにして試す場合:

```bash
mkdir -p /tmp/reelfs-store ~/reelfs-mnt
reel mount --local-store /tmp/reelfs-store ~/reelfs-mnt
```

終了時は `Ctrl+C` でアンマウントされます。

### 3. バックグラウンドサービスとして常駐（macOS / Linux / Windows）

```bash
# 登録＆即時起動（ログイン時に自動マウント）
reel service install ~/reelfs-mnt

# 状態確認・停止・起動・アンインストール
reel service status
reel service stop
reel service start
reel service uninstall
```

### 4. 手動ガベージコレクション（GC）

```bash
reel gc --dry-run
reel gc
```

## バケット内構造

```text
<bucket>/
├── meta/
│   ├── <dir>/.dir           # ディレクトリマーカー（0バイト）
│   └── <path>.meta          # FileMeta（CBOR）
├── chunks/
│   └── <uuid_v7>/
│       ├── 00000000         # 固定サイズ（デフォルト 4 MiB）チャンク
│       └── header           # 10 MiB 超の moov atom（該当する場合のみ）
└── trash/
    └── <uuid_v7>            # 削除・上書き時の猶予期間マーカー
```

## `vendor/fuser` パッチについて

macOS の [FUSE-T](https://www.fuse-t.org/) 環境での動作互換性を確保するため、[Cargo.toml](Cargo.toml) の `[patch.crates-io]` 経由で [vendor/fuser](vendor/fuser)（`fuser 0.19.0` ベース）に以下のパッチを適用しています（関連 Issue: [cberner/fuser#761](https://github.com/cberner/fuser/issues/761)）。

1. **FUSE-T の検出（`vendor/fuser/build.rs`）**: macOS で `fuse`（macFUSE）が見つからない場合に `pkg-config` で `fuse-t` をフォールバック検出。
2. **ストリームソケット I/O 対応（`vendor/fuser/src/channel.rs`）**: FUSE-T が `/dev/fuse` ではなく `SOCK_STREAM` ソケットを使うため、`is_socket` 判定・ヘッダ長に基づくフレーミング読み書き・送受信ロックを追加。
3. **`FUSE_INIT` / `FUSE_RENAME` レイアウト互換（`vendor/fuser/src/ll/request.rs`）**: ネゴシエーション後のマイナーバージョンに応じた `fuse_init_out` サイズ返却、および FUSE-T（8 バイト）と macFUSE（16 バイト）双方の `fuse_rename_in` に対応。
