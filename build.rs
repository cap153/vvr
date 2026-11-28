fn main() {
    println!("cargo:rerun-if-changed=app.manifest");
    slint_build::compile("ui/main.slint").expect("slint build failed");

    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        res.set_manifest_file("app.manifest");
        res.set("ProductName", "vvr");
        res.set("FileDescription", "vvr — VaM 包管理器");
        if let Err(err) = res.compile() {
            println!("cargo:warning=failed to embed windows resource: {err}");
        }
    }
}
