//! Checks that the checked-in code in `tests/generated/` (prost) and
//! `tests/buffa/generated/` (buffa) matches `proto/echo.proto`. Set
//! `UPDATE_GENERATED=1` to write new files.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::path::{Path, PathBuf};

use buffa::Message as _;
use buffa_descriptor::generated::descriptor::FileDescriptorSet;
use prost::Message as _;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn generate(out: &Path) {
    let fds = protox::compile(["echo.proto"], [root().join("proto")]).expect("compile proto");
    std::fs::write(out.join("echo_descriptor.bin"), fds.encode_to_vec()).expect("write fds");
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .build_transport(false)
        .emit_rerun_if_changed(false)
        .out_dir(out)
        .compile_fds(fds)
        .expect("generate code");
}

/// The buffa code: the descriptor set, messages from `buffa-codegen`, and
/// tonic stubs that use `BuffaCodec` (`tests/buffa/codec.rs`). The README
/// shows this function for a `build.rs`.
fn generate_buffa(protos: &Path, out: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let files = ["echo.proto"];
    let mut compiler = protox::Compiler::new([protos])?;
    compiler.include_imports(true).include_source_info(true);
    compiler.open_files(files)?;
    let encoded = compiler.encode_file_descriptor_set();
    // For reflection and exact metric labels.
    std::fs::write(out.join("echo_descriptor.bin"), &encoded)?;
    let set = FileDescriptorSet::decode_from_slice(&encoded)?;

    // Messages: one file for each proto package.
    let mut config = buffa_codegen::CodeGenConfig::default();
    config.file_per_package = true;
    let requested = files.map(String::from);
    for file in buffa_codegen::generate(&set.file, &requested, &config)? {
        std::fs::write(out.join(&file.name), file.content)?;
    }

    // Services: tonic stubs with the buffa codec.
    let mut services = Vec::new();
    for file in &set.file {
        let package = file.package.clone().unwrap_or_default();
        for service in &file.service {
            let mut stub = tonic_build::manual::Service::builder()
                .name(service.name.clone().unwrap_or_default())
                .package(&package);
            for method in &service.method {
                let route = method.name.clone().unwrap_or_default();
                let mut m = tonic_build::manual::Method::builder()
                    .name(snake_case(&route))
                    .route_name(&route)
                    .input_type(rust_type(method.input_type.as_deref()))
                    .output_type(rust_type(method.output_type.as_deref()))
                    .codec_path("crate::codec::BuffaCodec");
                if method.client_streaming == Some(true) {
                    m = m.client_streaming();
                }
                if method.server_streaming == Some(true) {
                    m = m.server_streaming();
                }
                stub = stub.method(m.build());
            }
            services.push(stub.build());
        }
    }
    tonic_build::manual::Builder::new()
        .build_transport(false)
        .out_dir(out)
        .compile(&services);
    Ok(())
}

/// `.autumn.echo.v1.SayRequest` -> `super::SayRequest`. The stubs go in the
/// module of the messages. This simple map needs one package.
fn rust_type(proto: Option<&str>) -> String {
    let name = proto
        .unwrap_or_default()
        .rsplit('.')
        .next()
        .unwrap_or_default();
    format!("super::{name}")
}

/// `SayHello` -> `say_hello`.
fn snake_case(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

/// Compares the files that `write` makes in a scratch directory with the
/// checked-in files in `dir`. With `UPDATE_GENERATED=1`, writes to `dir`.
fn check_fresh(dir: &str, files: &[&str], write: impl Fn(&Path)) {
    let checked_in = root().join(dir);
    if std::env::var_os("UPDATE_GENERATED").is_some() {
        std::fs::create_dir_all(&checked_in).unwrap();
        write(&checked_in);
        return;
    }
    let scratch = std::env::temp_dir().join(format!(
        "autumn-grpc-codegen-{}-{}",
        std::process::id(),
        dir.replace('/', "-")
    ));
    std::fs::create_dir_all(&scratch).unwrap();
    write(&scratch);
    for file in files {
        let fresh = std::fs::read(scratch.join(file)).unwrap();
        let stored = std::fs::read(checked_in.join(file))
            .unwrap_or_else(|_| panic!("missing {dir}/{file}; run with UPDATE_GENERATED=1"));
        assert!(
            fresh == stored,
            "{dir}/{file} is stale; run with UPDATE_GENERATED=1"
        );
    }
    let _ = std::fs::remove_dir_all(&scratch);
}

#[test]
fn generated_code_is_fresh() {
    check_fresh(
        "tests/generated",
        &["autumn.echo.v1.rs", "echo_descriptor.bin"],
        generate,
    );
}

#[test]
fn buffa_code_is_fresh() {
    check_fresh(
        "tests/buffa/generated",
        &[
            "autumn.echo.v1.rs",
            "autumn.echo.v1.Echo.rs",
            "echo_descriptor.bin",
        ],
        |out| generate_buffa(&root().join("proto"), out).expect("generate buffa code"),
    );
}

#[test]
fn both_paths_make_the_same_descriptor_set() {
    if std::env::var_os("UPDATE_GENERATED").is_some() {
        return; // The other tests write the files now.
    }
    let prost = std::fs::read(root().join("tests/generated/echo_descriptor.bin")).unwrap();
    let buffa = std::fs::read(root().join("tests/buffa/generated/echo_descriptor.bin")).unwrap();
    assert_eq!(prost, buffa, "the two descriptor sets differ");
}

#[test]
fn names_map_to_rust() {
    assert_eq!(snake_case("Say"), "say");
    assert_eq!(snake_case("SayHello"), "say_hello");
    assert_eq!(rust_type(Some(".autumn.echo.v1.Tick")), "super::Tick");
}
