# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# ///

import os
from glob import glob
import subprocess
from multiprocessing import Pool
import shutil

def run_command(command):
    p = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = p.communicate()
    return stdout.decode(), stderr.decode()

def edit_single(i, filepath):
    if i % 100 == 0:
        print(i)
    command = f'gdal_edit.py {filepath} '
    command += '-colorinterp_1 red '
    command += '-colorinterp_2 green '
    command += '-colorinterp_3 blue '
    command += '-colorinterp_4 alpha '
    command += '-oo IGNORE_COG_LAYOUT_BREAK=YES'
    run_command(command)

def main():
    filepaths = glob('combined/*.tif')
    print(len(filepaths))
    argument_tuples = []
    for i, filepath in enumerate(filepaths):
        argument_tuples.append((i, filepath))
    with Pool() as pool:
        pool.starmap(edit_single, argument_tuples, chunksize=1)

if __name__ == '__main__':
    main()