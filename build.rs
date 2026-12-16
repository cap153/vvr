fn main() {
    println!("cargo:rerun-if-changed=app.manifest");
    println!("cargo:rerun-if-changed=assets/icon.svg");
    println!("cargo:rerun-if-changed=assets/icon.ico");
    println!("cargo:rerun-if-changed=assets/icon-256.png");
    println!("cargo:rerun-if-changed=assets/tray.rgba");

    release_notes::run_as_build_script();

    let config = slint_build::CompilerConfiguration::new()
        .with_debug_info(cfg!(debug_assertions));
    slint_build::compile_with_config("ui/main.slint", config).expect("slint build failed");

    println!("cargo:rerun-if-env-changed=VVR_NOTES_VERSION");
    println!("cargo:rerun-if-env-changed=VVR_NOTES_OUT");
    let version = std::env::var("VVR_NOTES_VERSION")
        .unwrap_or_else(|_| std::env::var("CARGO_PKG_VERSION").unwrap_or_default());
    let notes = release_notes::generate(&version);
    if let Err(err) = notes.write_to_out_dir() {
        println!("cargo:warning=release notes: {err}");
    }
    if let Ok(path) = std::env::var("VVR_NOTES_OUT") {
        let text = notes.current_text();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        match std::fs::write(&path, text) {
            Ok(()) => println!("cargo:warning=release notes written to {path}"),
            Err(err) => println!("cargo:warning=release notes: {path}: {err}"),
        }
    }

    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        res.set_manifest_file("app.manifest");
        res.set_icon("assets/icon.ico");
        res.set("ProductName", "VVR");
        res.set("FileDescription", "VVR");
        let core = version.split('-').next().unwrap_or(&version);
        let mut parts = [0u16; 4];
        for (slot, text) in parts.iter_mut().zip(core.split('.').take(4)) {
            *slot = text.parse().unwrap_or(0);
        }
        let packed = ((parts[0] as u64) << 48)
            | ((parts[1] as u64) << 32)
            | ((parts[2] as u64) << 16)
            | parts[3] as u64;
        res.set_version_info(winresource::VersionInfo::FILEVERSION, packed);
        res.set_version_info(winresource::VersionInfo::PRODUCTVERSION, packed);
        if let Err(err) = res.compile() {
            println!("cargo:warning=failed to embed windows resource: {err}");
        }
    }
}

#[path = "src/release_notes.rs"]
mod release_notes;
