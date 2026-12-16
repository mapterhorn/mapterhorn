# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# rasterio = "*"
# numpy = "*"
# ///

import subprocess
import os
import time
from glob import glob
from multiprocessing import Pool
import shutil

from combine import combine


def run_command(command):
    p = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = p.communicate()
    return stdout.decode(), stderr.decode()


def download(url, out_filepath):
    command = f'wget -q -c {url} -O {out_filepath}'
    run_command(command)

def process_single(task, params):
    tic = time.time()

    os.makedirs(f'tmp/{task}', exist_ok=True)
    for band in ['B02', 'B03', 'B04']:
        url = f'https://download.mapterhorn.com/raw-sources/sentinel2/{task}-{band}.tif'
        out_filepath = f'tmp/{task}/{band}.tif'
        download(url, out_filepath)

    print(f'{task} downloaded {(time.time() - tic):.2f} s.')

    tic = time.time()
    os.makedirs('combined', exist_ok=True)

    b04_filepath = f'tmp/{task}/B04.tif'
    b03_filepath = f'tmp/{task}/B03.tif'
    b02_filepath = f'tmp/{task}/B02.tif'
    output_filepath = f'combined/{task}.tif'

    combine(b04_filepath, b03_filepath, b02_filepath, output_filepath, params)
    print(f'{task} combined {(time.time() - tic):.2f} s.')

    with open(f'tasks/{task}.done', 'w') as f:
        f.write('') 
    os.remove(f'tasks/{task}.todo')
    shutil.rmtree(f'tmp/{task}')


def process_all(params):
    filepaths = glob('tasks/*.todo')
    argument_tuples = []
    for filepath in filepaths:
        task = filepath.replace('tasks/', '').replace('.todo', '')
        argument_tuples.append((task, params))
    with Pool(64) as pool:
        pool.starmap(process_single, argument_tuples, chunksize=1)

if __name__ == '__main__':

    params = {}
    params['MAX_R'] = 3.0 # 3.0
    params['MID_R'] = 0.11 # 0.13
    params['SATURATION'] = 0.6 # 1.2
    params['GAMMA'] = 3 # 1.8
    params['GAMMA_OFFSET'] = 0.01 # 0.01
    params['BRIGHTNESS'] = 3 # 1.0

    # process_single('Sentinel-2_mosaic_2025_Q3_32TLR_0_0', params)
    process_all(params)