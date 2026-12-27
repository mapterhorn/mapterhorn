# /// script
# requires-python = ">=3.13"
# dependencies = [
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# 7zip = "*"
# ///

from glob import glob
import sys
import os
import subprocess

def un7z(filepath, source, suffix):
    # extracts only the images, without their folders
    subprocess.run(['7z', 'e', '-y', '-r', f'-osource-store/{source}/', filepath, f'*.{suffix}'], check=True, stdout=subprocess.DEVNULL)
    filepaths_to_remove = [filepath]
    if filepath.endswith('.7z.001'):
        filepaths_to_remove = glob(filepath.replace('.7z.001', '.7z.*'))
    for filepath_to_remove in filepaths_to_remove:
        os.remove(filepath_to_remove)

def main(source, suffix):
    filepaths = sorted(glob(f'source-store/{source}/*.7z') + glob(f'source-store/{source}/*.7z.001'))
    for j, filepath in enumerate(filepaths, 1):
        print(f'{j} / {len(filepaths)} {filepath}')
        un7z(filepath, source, suffix)

if __name__ == '__main__':
    if len(sys.argv) != 3:
        print('Not enough arguments. Usage: source_unzip.py {{source}} {{suffix}}')
        exit()
    print(f'unzipping {sys.argv[1]}...')
    main(sys.argv[1], sys.argv[2])
