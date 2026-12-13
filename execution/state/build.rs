fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = "../../api/proto";
    println!("cargo:rerun-if-changed={dir}/duro/v1");
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.btree_map([".duro.v1.ReadObjectResponse.kv"]);
    tonic_prost_build::configure().compile_with_config(
        config,
        &[
            "../../api/proto/duro/v1/worker.proto",
            "../../api/proto/duro/v1/execution_state.proto",
        ],
        &[dir],
    )?;
    Ok(())
}
