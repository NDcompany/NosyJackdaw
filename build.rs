fn main() {
    #[cfg(feature = "gui")]
    {
        println!("cargo:rerun-if-changed=assets/logo/logo.ico");
        if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
            let mut res = winresource::WindowsResource::new();
            res.set_icon("assets/logo/logo.ico");
            res.set("ProductName", "NosyJackdaw");
            res.set("CompanyName", "N&D Co.");
            res.set("FileDescription", "Research engine for website studies");
            if let Err(err) = res.compile() {
                println!("cargo:warning=winresource skipped: {err}");
            }
        }
    }
}
