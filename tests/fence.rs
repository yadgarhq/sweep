//! The crate names no module table and builds no gRPC client: it depends on no
//! `yadgar-*` crate but `yadgar-store` and `yadgar-telemetry`, and on no `tonic`
//! runtime crate (ADR-1619; plan BC, criterion 15). `yadgar-telemetry` (yaadgaar
//! 910) emits the one KIND_JOB event per pass; its build script pulls the
//! build-time crates `tonic-build` and `tonic-prost-build`, which generate types
//! and link no client.

use std::path::Path;

/// Build-script crates that generate types. Neither links a gRPC client.
const BUILD_ONLY_TONIC: [&str; 2] = ["tonic-build", "tonic-prost-build"];

fn sources(dir: &Path, out: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(dir).expect("read src") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            sources(&path, out);
        } else {
            let text = std::fs::read_to_string(&path).expect("read file");
            out.push((path.display().to_string(), text));
        }
    }
}

#[test]
fn src_names_no_module_table() {
    let mut files = Vec::new();
    sources(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    assert!(!files.is_empty());
    let tables = ["task", "project", "memory"]
        .map(|m| format!("{m}_write"))
        .into_iter()
        .chain(["audit_event".to_string()]);
    for table in tables {
        for (path, text) in &files {
            assert!(!text.contains(&table), "{path} names the table {table}");
        }
    }
}

#[test]
fn the_lock_file_has_no_tonic_and_no_other_yadgar_crate() {
    let lock = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.lock"))
        .expect("Cargo.lock");
    let names: Vec<&str> = lock
        .lines()
        .filter_map(|l| l.strip_prefix("name = \""))
        .filter_map(|l| l.strip_suffix('"'))
        .collect();
    assert!(names.contains(&"yadgar-store"));
    for name in names {
        assert!(
            !name.starts_with("tonic") || BUILD_ONLY_TONIC.contains(&name),
            "Cargo.lock holds {name}"
        );
        assert!(
            !name.starts_with("yadgar-")
                || ["yadgar-store", "yadgar-sweep", "yadgar-telemetry"].contains(&name),
            "Cargo.lock holds {name}"
        );
    }
}
