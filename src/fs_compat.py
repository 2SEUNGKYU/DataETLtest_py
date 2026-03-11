from pathlib import Path
import shutil

def rm_local(path):
    p = Path(path)
    if p.exists():
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            p.unlink(missing_ok=True)

def mkdirs_local(path):
    Path(path).mkdir(parents=True, exist_ok=True)

def ls_local(path):
    p = Path(path)
    if not p.exists():
        return []
    return list(p.iterdir())
