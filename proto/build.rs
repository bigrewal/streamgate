use tonic_prost_build::{Config, configure};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut prost = Config::new();
    prost.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    configure().compile_with_config(prost, &["completion.proto"], &["."])?;

    Ok(())
}
