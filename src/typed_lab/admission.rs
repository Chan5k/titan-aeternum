//! Linux-only custody and explicit admission. Trusted threat boundary is the
//! effective Unix owner (or Linux root); hostile same-UID mutation of this
//! intentionally private directory is out of scope.
use crate::storage::LabProbe;
use rustix::fs::{self, Mode, OFlags, RenameFlags, ResolveFlags, CWD};
use rustix::process::geteuid;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Component, Path, PathBuf};

const PROFILE: &str = "titan/typed-one-voter/v1:uuid+numeric38x12:journal3:engine1:command1:no-snapshot";
const READY: &str = "typed.ready";
const STAMP: &str = "typed.scope";
const LOCK: &str = "node.lock";
const EXT4: i64 = 0xef53;
const STAMP_LIMIT: u64 = 8192;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct Adopted {
    profile: &'static str,
    cluster: String,
    volume: String,
    artifact: String,
    slot: String,
    voter: u64,
}

fn lower_hex(b: u8) -> bool { b.is_ascii_digit() || (b'a'..=b'f').contains(&b) }

fn v4(s: &str) -> bool {
    let b=s.as_bytes();
    b.len()==36 && b[14]==b'4' && (b'8'..=b'b').contains(&b[19]) &&
        b.iter().enumerate().all(|(i, b)| {
            if matches!(i,8|13|18|23) { *b==b'-' } else { lower_hex(*b) }
        })
}

impl Adopted {
    pub(super) fn checked(slot: String, cluster: String, volume: String, artifact: String) -> io::Result<Self> {
        let s=slot.as_bytes();
        if s.len()<3 || s.len()>24 || !s[0].is_ascii_lowercase() ||
            !s.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c==b'-') ||
            !v4(&cluster) || !v4(&volume) || cluster==volume || artifact.len()!=64 ||
            !artifact.bytes().all(lower_hex)
        {
            return Err(invalid("invalid slot, v4 cluster/volume, or artifact fingerprint"));
        }
        Ok(Self { profile:PROFILE, cluster, volume, artifact, slot, voter:1 })
    }

    pub(super) fn verify_running_binary(&self) -> io::Result<()> {
        // Linux resolves /proc/self/exe to the executing image even if a path
        // was renamed after process launch. Hash the held fd, not argv[0].
        let mut f=File::open("/proc/self/exe")?;
        if f.metadata()?.len()>128*1024*1024 {
            return Err(invalid("typed lab artifact exceeds fingerprint size bound"));
        }
        let mut sha=Sha256::new();
        let mut bytes=[0u8;64*1024];
        loop {
            let n=f.read(&mut bytes)?;
            if n==0 {break}
            sha.update(&bytes[..n]);
        }
        if format!("{:x}",sha.finalize())!=self.artifact {
            return Err(invalid("running typed lab artifact does not match adopted fingerprint"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
struct Inode { dev: u64, ino: u64 }

fn inode(f:&File) -> io::Result<Inode> {
    let m=f.metadata()?;
    Ok(Inode {dev:m.dev(), ino:m.ino()})
}

#[derive(Serialize)]
struct Identity {
    uid: u32,
    vault: Inode,
    slot: Inode,
    lock: Inode,
    journal: Inode,
    engine: Inode,
    run: Inode,
}

fn fd_path(f:&File) -> PathBuf { PathBuf::from(format!("/proc/self/fd/{}",f.as_raw_fd())) }

fn owner_dir(f:&File, uid:u32) -> io::Result<()> {
    let m=f.metadata()?;
    if !m.is_dir() || m.uid()!=uid || m.mode() & 0o7777 != 0o700 ||
        fs::fstatfs(f)?.f_type as i64 != EXT4
    {
        return Err(invalid("typed lab requires an owned mode-0700 Linux ext-family directory"));
    }
    Ok(())
}

fn owner_file(f:&File, uid:u32) -> io::Result<()> {
    let m=f.metadata()?;
    if !m.is_file() || m.uid()!=uid || m.mode() & 0o7777 != 0o600 || m.nlink()!=1 {
        return Err(invalid("typed lab requires a singly linked owned mode-0600 file"));
    }
    Ok(())
}

fn open_vault(path:&Path, uid:u32) -> io::Result<File> {
    if path.to_str().is_none() || !path.is_absolute() ||
        path.components().any(|c| matches!(c,Component::ParentDir)) || uid==0
    {
        return Err(invalid("vault requires a non-root owner and an absolute UTF-8 path without parent traversal"));
    }
    let mut held=File::from(fs::openat2(CWD,"/",OFlags::RDONLY|OFlags::DIRECTORY|OFlags::CLOEXEC,
        Mode::empty(),ResolveFlags::NO_SYMLINKS|ResolveFlags::NO_MAGICLINKS)?);
    let only_trusted_ancestor=|f: &File| -> io::Result<()> {
        let m=f.metadata()?;
        if !m.is_dir() || (m.uid()!=uid && m.uid()!=0) || m.mode() & 0o022 != 0 {
            return Err(invalid("typed lab vault ancestor must be trusted and non-writable by other users"));
        }
        Ok(())
    };
    only_trusted_ancestor(&held)?;
    for item in path.components() {
        if let Component::Normal(name) = item {
            held=File::from(fs::openat2(&held,name,OFlags::RDONLY|OFlags::DIRECTORY|OFlags::CLOEXEC,
                Mode::empty(),ResolveFlags::BENEATH|ResolveFlags::NO_SYMLINKS|ResolveFlags::NO_MAGICLINKS)?);
            only_trusted_ancestor(&held)?;
        }
    }
    owner_dir(&held,uid)?;
    Ok(held)
}

fn named(dir:&File,name:&str,flags:OFlags,mode:Mode) -> io::Result<File> {
    Ok(File::from(fs::openat2(dir,name,flags|OFlags::CLOEXEC|OFlags::NOFOLLOW,mode,
        ResolveFlags::BENEATH|ResolveFlags::NO_SYMLINKS|ResolveFlags::NO_MAGICLINKS|ResolveFlags::NO_XDEV)?))
}

fn dir_at(dir:&File,name:&str,uid:u32) -> io::Result<File> {
    let f=named(dir,name,OFlags::RDONLY|OFlags::DIRECTORY,Mode::empty())?;
    owner_dir(&f,uid)?;
    Ok(f)
}

fn regular_at(dir:&File,name:&str,uid:u32,flags:OFlags) -> io::Result<File> {
    let f=named(dir,name,flags|OFlags::NONBLOCK,Mode::empty())?;
    owner_file(&f,uid)?;
    Ok(f)
}

fn create_file(dir:&File,name:&str) -> io::Result<File> {
    named(dir,name,OFlags::RDWR|OFlags::CREATE|OFlags::EXCL|OFlags::NONBLOCK,Mode::RUSR|Mode::WUSR)
}

fn put_new(dir:&File,name:&str,bytes:&[u8]) -> io::Result<()> {
    let mut f=create_file(dir,name)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    dir.sync_all()
}

fn equal(stamp_dir:&File,name:&str,uid:u32,expected:&[u8]) -> io::Result<()> {
    let f=regular_at(stamp_dir,name,uid,OFlags::RDONLY)?;
    if f.metadata()?.len() > STAMP_LIMIT {return Err(invalid("oversized typed lab admission record"))}
    let mut found=Vec::new();
    f.take(STAMP_LIMIT+1).read_to_end(&mut found)?;
    if found!=expected {
        return Err(invalid("typed lab admission record does not match expected profile and custody"));
    }
    Ok(())
}

#[derive(Serialize)]
struct Stamp<'a> {
    magic: &'static str,
    adopt: &'a Adopted,
    identity: &'a Identity,
    scope: &'a str,
}

pub(super) struct Locked {
    adopt: Adopted,
    identity: Identity,
    scope: String,
    vault: File,
    slot: File,
    journal: File,
    engine: File,
    run: File,
    display_run: PathBuf,
    // Last held field: release exclusive custody after subordinate handles.
    lock: File,
}

impl Locked {
    pub(super) fn enter(vault_path:&Path,adopt:Adopted,init:bool) -> io::Result<Self> {
        let uid=geteuid().as_raw();
        let vault=open_vault(vault_path,uid)?;
        let display_run=vault_path.join(&adopt.slot).join("run");
        if display_run.join("sock-0000000000000000.sock").as_os_str().as_bytes().len()>100 {
            return Err(invalid("typed lab Unix socket display path is too long"));
        }
        if init {
            // mkdirat succeeds exclusively; an existing slot (even empty or
            // incomplete) is never selected or silently initialized.
            fs::mkdirat(&vault,&adopt.slot,Mode::RUSR|Mode::WUSR|Mode::XUSR)?;
            vault.sync_all()?;
        }
        let slot=dir_at(&vault,&adopt.slot,uid)?;
        let lock=if init {create_file(&slot,LOCK)?} else {regular_at(&slot,LOCK,uid,OFlags::RDWR)?};
        owner_file(&lock,uid)?;
        lock.try_lock().map_err(|why| io::Error::other(format!("typed lab custody lock unavailable: {why}")))?;
        if init {
            for name in ["raft","engine","run"] {
                fs::mkdirat(&slot,name,Mode::RUSR|Mode::WUSR|Mode::XUSR)?;
            }
            slot.sync_all()?;
        }
        let journal=dir_at(&slot,"raft",uid)?;
        let engine=dir_at(&slot,"engine",uid)?;
        let run=dir_at(&slot,"run",uid)?;
        let identity=Identity {uid,vault:inode(&vault)?,slot:inode(&slot)?,lock:inode(&lock)?,
            journal:inode(&journal)?,engine:inode(&engine)?,run:inode(&run)?};
        let scope=format!("{:x}",Sha256::digest(serde_json::to_vec(&(&adopt,&identity))?));
        let volume=Self {adopt,identity,scope,vault,slot,journal,engine,run,display_run,lock};
        volume.verify_links()?;
        if init {
            put_new(&volume.journal,STAMP,&volume.stamp("typed-journal-directory-v1")?)?;
            put_new(&volume.engine,STAMP,&volume.stamp("typed-engine-directory-v1")?)?;
        } else {
            // Sidecar scope mismatch and missing READY refuse before opening
            // any Store. The service must still probe both actual WALs.
            volume.check_ready()?;
        }
        Ok(volume)
    }

    fn stamp(&self,magic:&'static str) -> io::Result<Vec<u8>> {
        Ok(serde_json::to_vec(&Stamp {magic,adopt:&self.adopt,identity:&self.identity,scope:&self.scope})?)
    }

    fn check_ready(&self) -> io::Result<()> {
        let uid=self.identity.uid;
        equal(&self.slot,READY,uid,&self.stamp("typed-ready-v1")?)?;
        equal(&self.journal,STAMP,uid,&self.stamp("typed-journal-directory-v1")?)?;
        equal(&self.engine,STAMP,uid,&self.stamp("typed-engine-directory-v1")?)?;
        names(&self.slot,&[LOCK,"raft","engine","run",READY])?;
        self.check_socket_inventory()
    }

    pub(super) fn verify_links(&self) -> io::Result<()> {
        let uid=self.identity.uid;
        let slot=dir_at(&self.vault,&self.adopt.slot,uid)?;
        if inode(&slot)?!=self.identity.slot || inode(&self.lock)?!=self.identity.lock ||
            inode(&regular_at(&slot,LOCK,uid,OFlags::RDONLY)?)?!=self.identity.lock
        {
            return Err(invalid("typed lab custody inode changed"));
        }
        for (name,id) in [("raft",self.identity.journal),("engine",self.identity.engine),("run",self.identity.run)] {
            if inode(&dir_at(&slot,name,uid)?)?!=id {
                return Err(invalid("typed lab child custody inode changed"));
            }
        }
        Ok(())
    }

    pub(super) fn publish_ready(&self) -> io::Result<()> {
        self.verify_links()?;
        names(&self.slot,&[LOCK,"raft","engine","run"])?;
        let q="typed.ready.next";
        put_new(&self.slot,q,&self.stamp("typed-ready-v1")?)?;
        fs::renameat_with(&self.slot,q,&self.slot,READY,RenameFlags::NOREPLACE)?;
        self.slot.sync_all()
    }

    pub(super) fn probe_stores(&self) -> io::Result<(LabProbe,LabProbe)> {
        self.verify_links()?;
        let read=|dir:&File| {
            names(dir,&[STAMP,"titan.meta","titan.wal"])?;
            let sequence=regular_at(dir,"titan.meta",self.identity.uid,OFlags::RDONLY)?;
            let wal=regular_at(dir,"titan.wal",self.identity.uid,OFlags::RDONLY)?;
            LabProbe::inspect(sequence,wal)
        };
        let result=(read(&self.journal)?,read(&self.engine)?);
        self.verify_links()?;
        Ok(result)
    }

    fn check_socket_inventory(&self) -> io::Result<()> {
        owner_dir(&self.run,self.identity.uid)?;
        for (i,e) in std::fs::read_dir(fd_path(&self.run))?.enumerate() {
            if i>=63 {return Err(invalid("typed lab stale socket inventory requires explicit cleanup"))}
            let e=e?;
            let name=e.file_name();
            let b=name.as_bytes();
            let m=std::fs::symlink_metadata(e.path())?;
            if b.len()!=26 || !b.starts_with(b"sock-") || !b.ends_with(b".sock") ||
                !b[5..21].iter().copied().all(lower_hex) || !m.file_type().is_socket() ||
                m.uid()!=self.identity.uid || !matches!(m.mode()&0o7777,0o600|0o700) || m.nlink()!=1
            {
                return Err(invalid("unknown or non-owned typed lab socket entry; nothing was adopted or removed"));
            }
        }
        Ok(())
    }

    pub(super) fn socket_paths(&self) -> io::Result<(PathBuf,PathBuf)> {
        self.verify_links()?;
        self.check_socket_inventory()?;
        // Never reuse, adopt, or remove a stale or unexpected endpoint.
        let name=format!("sock-{:016x}.sock",rand::random::<u64>());
        Ok((fd_path(&self.run).join(&name),self.display_run.join(&name)))
    }

    pub(super) fn scope(&self) -> &str {&self.scope}
    pub(super) fn journal_path(&self) -> PathBuf {fd_path(&self.journal)}
    pub(super) fn engine_path(&self) -> PathBuf {fd_path(&self.engine)}
    pub(super) fn uid(&self) -> u32 {self.identity.uid}
}

fn names(dir:&File, expected:&[&str]) -> io::Result<()> {
    let mut actual=Vec::new();
    for item in std::fs::read_dir(fd_path(dir))? {
        if actual.len()>=expected.len() {
            return Err(invalid("unknown item in private typed lab custody"));
        }
        actual.push(item?.file_name());
    }
    if expected.len()!=actual.len() ||
        !expected.iter().all(|key|actual.iter().any(|a| a.as_os_str().as_bytes()==key.as_bytes()))
    {
        return Err(invalid("typed lab physical directory layout does not match the WAL-only profile"));
    }
    Ok(())
}
