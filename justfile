set shell := ["sh", "-cu"]
set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

dist := "dist"

[private]
default:
    @just --list

# Skia 的 release 构建：产物改名 vvr.exe
skia:
    cargo build --release
    New-Item -ItemType Directory -Force -Path {{dist}} | Out-Null
    Copy-Item target/release/vvr.exe {{dist}}/vvr.exe -Force
    Write-Host "-> {{dist}}/vvr.exe"

# 把某个版本的更新日志固化成 docs/releases/<版本>.md（默认 = Cargo.toml 里的版本）。
notes ver="":
    cargo run --quiet --manifest-path tools/notes/Cargo.toml -- "{{ver}}"

# Windows 内存基准与预算检查：just membench --pid 1234
membench *args:
    cargo run --quiet --manifest-path tools/membench/Cargo.toml -- {{args}}
