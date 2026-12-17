"""Small Linux environment record; don't serialize hostnames, env, or mount paths."""
from datetime import datetime, timezone
import os
from pathlib import Path
import platform
import re
import resource
import subprocess
import time

from measure import digest, require


def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def limits():
    # cgroup namespace paths are not portable. A root file observation is not
    # a claim about all higher-level quotas. Avoid exposing namespace names.
    root = Path('/sys/fs/cgroup')
    groups = read('/proc/self/cgroup') or ''
    member = next((v[3:] for v in groups.splitlines() if v.startswith('0::')), None)
    if member and '..' not in Path(member).parts:
        p = root / member.lstrip('/')
    else:
        p = root
    fields = ['cpu.max','cpuset.cpus.effective','memory.current','memory.max',
              'memory.high','memory.swap.max','pids.max']
    return dict(v2_membership=bool(member), files_visible=(p/'cgroup.controllers').exists(),
                visible_controls={k:read(p/k) for k in fields},
                process_soft_hard={k:list(resource.getrlimit(getattr(resource,'RLIMIT_'+k)))
                                   for k in ('AS','CPU','FSIZE','NOFILE','NPROC')})


def storage(path):
    path = path.resolve(strict=True)
    require(path.is_dir(), 'measurement path must be a directory')
    v = os.statvfs(path)
    fs = device = rotational = None
    try:
        mount = subprocess.check_output(['findmnt','-rn','-o','FSTYPE,SOURCE',
                                         '--target',str(path)],text=True,timeout=5).split()
        fs, src = mount[0], mount[1].split('[')[0]
        if re.fullmatch(r'/dev/(?:[vsh]d[a-z]+[0-9]*|nvme[0-9]+n[0-9]+(?:p[0-9]+)?|dm-[0-9]+)',src):
            device = src
            rotational = read('/sys/class/block/'+Path(device).name+'/queue/rotational')
    except (OSError,IndexError,subprocess.SubprocessError):
        pass
    return dict(fstype=fs, visible_device=device, guest_rotational_flag=rotational,
                statvfs_block_bytes=v.f_frsize, available_bytes=v.f_bavail*v.f_frsize,
                total_bytes=v.f_blocks*v.f_frsize, physical_medium=None)


def capture(path,binary,rustc):
    mem = {k:int(v.split()[0]) for k,v in (line.split(':',1) for line in
           Path('/proc/meminfo').read_text().splitlines()) if k in ('MemTotal','MemAvailable','SwapTotal')}
    cpu = Path('/proc/cpuinfo').read_text()
    model = re.search(r'(?m)^model name\s*:\s*(.+)$',cpu)
    release = platform.release()
    compiler = read(rustc) if rustc else None
    if rustc:
        require(compiler and re.fullmatch(r'rustc [0-9a-z.\-]+ \([0-9a-f]+ [0-9\-]+\)(?: \([A-Za-z0-9 ._\-]+\))?',compiler),
                'expected only a rustc --version record')
    wsl = 'microsoft' in release.lower()
    return dict(captured_utc=datetime.now(timezone.utc).isoformat(),
                os=platform.freedesktop_os_release().get('PRETTY_NAME'), arch=platform.machine(),
                kernel=release, wsl_marker=wsl,
                logical_cpu_count=os.cpu_count(), allowed_cpu_count=len(os.sched_getaffinity(0)),
                cpu_model=model[1] if model else None, guest_memory_kib=mem, limits=limits(),
                clock_tick_hz=os.sysconf('SC_CLK_TCK'),
                monotonic_resolution_seconds=time.get_clock_info('monotonic').resolution,
                database_parent=storage(path), executable_sha256=digest(binary),
                rustc_version_record=compiler, python=platform.python_version(),
                boundary=('WSL' if wsl else 'Linux')+'; loopback. Physical device and persistent flush behavior unknown.')
