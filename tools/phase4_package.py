"""Package tracked source/evidence and optionally the checked Linux release."""
from argparse import ArgumentParser
from hashlib import sha256
from pathlib import Path, PurePosixPath
import os
import subprocess
import re
from zipfile import ZipFile, ZIP_DEFLATED

ROOT=Path(__file__).resolve().parents[1]
CACHE=ROOT/".titan-local"
PRIVATE_NAMES={".env",".git","id_rsa","id_ed25519","credentials.json","AGENTS.md"}
PRIVATE_EXTS={".pem",".key",".pfx",".p12",".sqlite",".sqlite3",".db"}


def main():
    parser=ArgumentParser(description=__doc__)
    parser.add_argument("--with-release",action="store_true")
    parser.add_argument("--name",default="TITAN-Phase-IV-source-and-evidence.zip")
    a=parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,80}\.zip",a.name):
        parser.error("Use a ZIP basename only.")
    git=subprocess.check_output(["git","ls-files","-z"],cwd=ROOT)
    files={}
    for token in git.decode("utf-8").rstrip("\x00").split("\x00"):
        if not token:continue
        rel=PurePosixPath(token)
        if rel.is_absolute() or ".." in rel.parts or set(rel.parts)&PRIVATE_NAMES or rel.suffix.lower() in PRIVATE_EXTS:
            raise ValueError(f"Refusing to package unexpected path: {rel}")
        src=ROOT.joinpath(*rel.parts)
        if src.is_symlink() or not src.is_file() or not src.resolve().is_relative_to(ROOT):
            raise ValueError(f"Refusing to package missing/nonregular project path: {rel}")
        files[rel.as_posix()]=src
    CACHE.mkdir(exist_ok=True)
    if a.with_release:
        for name in ("titan-phase4-linux","titan-phase4-record-bench-linux","titan-phase4-migrate-linux","titan-phase4-record-console-linux"):
            file=CACHE/name
            checksum=file.with_suffix(".sha256")
            if sha256(file.read_bytes()).hexdigest()!=checksum.read_text().strip().lower():
                raise ValueError(f"Release checksum mismatch: {name}")
            files[file.relative_to(ROOT).as_posix()]=file
            files[checksum.relative_to(ROOT).as_posix()]=checksum
    out=CACHE/a.name
    stage=out.with_suffix(".tmp")
    if stage.exists() or stage.is_symlink():raise FileExistsError(stage)
    try:
        index={}
        with ZipFile(stage,"x",compression=ZIP_DEFLATED,compresslevel=5) as z:
            for name,src in sorted(files.items()):
                b=src.read_bytes()
                index[name]=sha256(b).hexdigest()
                z.writestr(name,b)
            z.writestr("MANIFEST.sha256","".join(f"{h}  {n}\n" for n,h in index.items()))
        with ZipFile(stage) as z:
            if z.testzip() is not None:raise ValueError("ZIP CRC validation failed")
            for n,h in index.items():
                if sha256(z.read(n)).hexdigest()!=h:raise ValueError(f"ZIP digest mismatch: {n}")
        os.replace(stage,out)
    finally:
        stage.unlink(missing_ok=True)
    print(f"{out.name}: {len(index)} checked files, {out.stat().st_size} bytes, SHA-256 {sha256(out.read_bytes()).hexdigest()}")


if __name__=="__main__":
    main()
