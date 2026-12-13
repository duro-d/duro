// Snapshot only deno_core's pristine runtime. No Duro operations, application
// code, KV or process state are present until the fresh isolate is created.
use deno_core::JsRuntimeForSnapshot;
use std::{env, fs, path::PathBuf};

fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-check-cfg=cfg(duro_snapshot)");
    if env::var_os("HOST") != env::var_os("TARGET") {
        // V8 snapshots are specific to the target architecture.
        return Ok(());
    }
    let dir = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let runtime = JsRuntimeForSnapshot::new(Default::default());
    fs::write(dir.join("startup.bin"), runtime.snapshot())?;
    println!("cargo:rustc-cfg=duro_snapshot");
    Ok(())
}
