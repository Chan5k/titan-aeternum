#!/usr/bin/env python3
"""Run the allocator + WAL probe against the unmodified pre-V4 engine library.

Use the e61b9149 checkout as --prior; copy only its Cargo files and src into
an isolated temporary build. Adapt only the benchmark driver, never the engine.
"""
from pathlib import Path
import argparse
import hashlib
import json
import shutil
import subprocess
import tempfile


def identity(root):
    sha = hashlib.sha256()
    for path in sorted([root/"Cargo.toml", root/"Cargo.lock", *(root/"src").rglob("*.rs")]):
        sha.update(path.relative_to(root).as_posix().encode() + b"\0")
        sha.update(hashlib.sha256(path.read_bytes()).digest())
    return sha.hexdigest()


def prior_driver():
    driver = (Path(__file__).resolve().parents[1]/"examples/velocity_metadata.rs").read_text()
    shared, main = driver.split("fn main() {")
    # Keep identical counting scope and independent WAL decoder. The prior
    # library has no V4 API or new telemetry fields, so check absence instead.
    edits = {
        "db.migrate_metadata().unwrap()": 'panic!("prior engine supports V3 only")',
        'assert_eq!(stats["incremental_metadata"], v4);':
            'assert!(stats.get("incremental_metadata").is_none());',
        'assert_eq!(profile["metadata_value_bytes"], values);':
            'assert!(profile.get("metadata_value_bytes").is_none());',
        'assert_eq!(profile["metadata_key_bytes"], keys);':
            'assert!(profile.get("metadata_key_bytes").is_none());',
    }
    for old, new in edits.items():
        if shared.count(old) != 1:
            raise RuntimeError("benchmark interface changed")
        shared = shared.replace(old, new)
    return shared + """
fn main() {
    let parent = std::env::args_os().nth(1).expect("work parent directory");
    let a = tempfile::tempdir_in(&parent).unwrap();
    let mut old = setup(a.path(), false);
    for i in 131..=194 {
        sample(a.path(), &mut old, false, i);
        old.export_snapshot().unwrap();
    }
    let bytes = old.export_snapshot().unwrap();
    drop(old);
    assert!(Engine::open(a.path()).unwrap().export_snapshot().unwrap() == bytes);
    println!("{}",json!({"prior_steps":64,"final_canonical_sha256":format!("{:x}",Sha256::digest(&bytes))}));
}
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prior", type=Path, required=True)
    parser.add_argument("--work-parent", type=Path, required=True)
    args = parser.parse_args()
    prior = args.prior.resolve(strict=True)
    data = args.work_parent.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="titan-prior-") as tmp:
        path = Path(tmp)
        for file in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(prior/file, path/file)
        shutil.copytree(prior/"src", path/"src")
        src = identity(path)
        if src != '449a2264780057c29466c0d65ea6d7532b61810e362d1bf5be54de1eec2dccee':
            raise RuntimeError(f"prior Rust input differs from e61b9149: {src}")
        dest = path/"examples/velocity_metadata.rs"
        dest.parent.mkdir()
        dest.write_text(prior_driver())
        subprocess.run(["cargo","build","--locked","--release","--example","velocity_metadata",
                        "--target-dir",str(path/"target"),"--jobs","1"], cwd=path, check=True)
        executable = path/"target/release/examples/velocity_metadata"
        if identity(path) != src:
            raise RuntimeError("prior source changed")
        print(json.dumps({"prior_inputs":src,"probe":hashlib.sha256(dest.read_bytes()).hexdigest(),
                          "binary":hashlib.sha256(executable.read_bytes()).hexdigest()}),flush=True)
        subprocess.run([executable,data],cwd=path,check=True)


if __name__=="__main__":
    main()
