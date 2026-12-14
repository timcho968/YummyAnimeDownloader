fn main() {
    // A missing dist folder would make the embedded-assets derive fail on a
    // fresh clone before the frontend has been built once.
    let dist = std::path::Path::new("../web/dist");
    if !dist.exists() {
        let _ = std::fs::create_dir_all(dist);
    }
    println!("cargo:rerun-if-changed=../web/dist");
}
