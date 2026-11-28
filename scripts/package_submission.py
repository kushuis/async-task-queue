#!/usr/bin/env python3
"""打包源码和真实 Git 提交历史，排除编译产物、运行数据库和日志。"""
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
        # 提交对象和分支用于保留历史；本地 reflog 和钩子不属于交付所需内容。
        if relative.parts[:2] in {('.git', 'logs'), ('.git', 'hooks')}:
            continue
        if path.suffix in {'.log', '.zip', '.iml'} or path.name in {'.DS_Store', 'COMMIT_EDITMSG'}:
            continue
        archive.write(path, Path(root.name) / relative)
print(output)
