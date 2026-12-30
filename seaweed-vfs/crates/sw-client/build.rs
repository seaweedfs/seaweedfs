use std::path::PathBuf;

fn main() {
    // The filer's own proto; build.rs runs in this crate's directory.
    let proto_root = PathBuf::from("../../../weed/pb");
    let proto_file = proto_root.join("filer.proto");

    tonic_build::configure()
        .build_server(false) // we are a client only
        .build_client(true)
        .compile_protos(
            &[proto_file.to_str().unwrap()],
            &[proto_root.to_str().unwrap()],
        )
        .expect("failed to compile filer.proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());
}
