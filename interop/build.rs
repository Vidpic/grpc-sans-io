use std::path::PathBuf;

fn main() {
    // tonic client and server for the test service.
    tonic_prost_build::configure()
        .compile_protos(&["proto/test.proto"], &["proto"])
        .unwrap();
    // grpc-sans-io code for the test service, in its own directory (the
    // file names would collide).
    let out = PathBuf::from(std::env::var("OUT_DIR").unwrap()).join("sansio");
    std::fs::create_dir_all(&out).unwrap();
    grpc_sans_io_build::configure()
        .out_dir(&out)
        .compile_protos(&["proto/test.proto"], &["proto"])
        .unwrap();
}
