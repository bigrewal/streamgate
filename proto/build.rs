use tonic_prost_build::configure;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    configure().compile_protos(&["completion.proto"], &["proto"])?;

    Ok(())
}
