set shell := ["bash", "-cu"]

dist := "dist"

[private]
default:
    @just --list

# Skia 的 release 构建：产物改名 vvr.exe
skia:
    cargo build --release
    mkdir -p {{dist}}
    cp target/release/vvr.exe {{dist}}/vvr.exe
    echo "-> {{dist}}/vvr.exe"

# 把某个版本的更新日志固化成 docs/releases/<版本>.md（默认 = Cargo.toml 里的版本）。
notes ver="":
    ver="{{ver}}"; \
    if [ -z "$ver" ]; then ver=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1); fi; \
    cargo run --quiet --manifest-path tools/notes/Cargo.toml -- "$ver" "docs/releases/$ver.md"; \
    echo "写入 docs/releases/$ver.md（$(grep -c '^- ' docs/releases/$ver.md) 条）"
