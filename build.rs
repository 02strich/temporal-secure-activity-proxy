fn main() -> std::io::Result<()> {
    tonic_prost_build::configure()
        .build_server(false)
        .bytes(".")
        .compile_protos(&["proto/openshell.proto"], &["proto"])
}
