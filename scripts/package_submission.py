#!/usr/bin/env python3
"""Package source + real Git history; omit build outputs, runtime data and logs."""
from pathlib import Path
import zipfile

root = Path(__file__).resolve().parents[1]
output = root.parent / (root.name + '-submission.zip')
with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as archive:
    for path in sorted(root.rglob('*')):
        relative = path.relative_to(root)
        if path.is_symlink() or not path.is_file():
            continue
        if any(part in {'target', 'data', '.idea', '__pycache__'} for part in relative.parts):
            continue
        if relative.parts[:2] in {('.git', 'logs'), ('.git', 'hooks')}:
            continue
        if path.suffix in {'.log', '.zip', '.iml'} or path.name in {'.DS_Store', 'COMMIT_EDITMSG'}:
            continue
        archive.write(path, Path(root.name) / relative)
print(output)
