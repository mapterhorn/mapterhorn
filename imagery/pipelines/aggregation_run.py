# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "imagecodecs>=2023.3.16",
#   "mercantile>=1.2.1",
#   "numpy>=1.24.4",
#   "pmtiles>=3.4.1",
#   "rasterio>=1.3.11",
#   "scipy>=1.10.1",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# gdal = "==3.13.3"
# tifffile = "*"
# ///

from glob import glob
import shutil
import os
from multiprocessing import Pool
import time

import aggregation_reproject
import aggregation_merge
import aggregation_tile

def run(filepath):
    filename = filepath.split('/')[-1]
    item = filename.replace('-aggregation.csv', '')
    if os.path.isfile(f'{filepath}.done'):
        print(f'{item} already done, skipping...')
        return
    print(f'{item} start')
    queue_folder = 'tmp-store/queue'
    os.makedirs(queue_folder, exist_ok=True)
    shutil.copy(filepath, f'{queue_folder}/{filename}.tmp')
    os.rename(f'{queue_folder}/{filename}.tmp', f'{queue_folder}/{filename}')
    ready_folder = 'tmp-store/ready'
    os.makedirs(ready_folder, exist_ok=True)
    while not os.path.isfile(f'{ready_folder}/{filename}'):
        print(f'{item} waiting for download...')
        time.sleep(1)
    print(f'{item} download complete.')
    tmp_folder = f'tmp-store/{item}'
    os.makedirs(tmp_folder, exist_ok=True)
    tic = time.time()
    print(f'{item} start reproject...')
    aggregation_reproject.reproject(filepath, tmp_folder)
    print(f'{item} reproject done in {(time.time() - tic):.2f} s')
    
    tic = time.time()
    print(f'{item} start merge...')
    aggregation_merge.merge(filepath, tmp_folder)
    print(f'{item} merge done in {(time.time() - tic):.2f} s')

    tic = time.time()
    print(f'{item} start tile...')
    aggregation_tile.main(filepath, tmp_folder)
    print(f'{item} tile done in {(time.time() - tic):.2f} s')
    shutil.rmtree(tmp_folder)
    with open(f'{filepath}.done', 'w') as f:
        f.write('')
    if os.path.isfile(f'{filepath}.todo'):
        os.remove(f'{filepath}.todo')
    if os.path.isfile(f'{ready_folder}/{filename}'):
        os.remove(f'{ready_folder}/{filename}')
    print(f'{item} end')

def main():
    
    aggregation_ids = [folder.split('/')[-1] for folder in sorted(glob('aggregation-store/*'))]
    aggregation_id = aggregation_ids[-1]

    dirty_filepaths = [filepath.replace('.todo', '') for filepath in glob(f'aggregation-store/{aggregation_id}/*-aggregation.csv.todo')]
    if len(dirty_filepaths) == 0:
        print('nothing to do.')
    else:
        print(f'start aggregating {len(dirty_filepaths)} items...')

    dirty_filepaths.sort() # should be sorted by hilbert id of top left z12 tile of aggregation tile

    argument_tuples = [(dirty_filepath,) for dirty_filepath in dirty_filepaths]
    with Pool() as pool:
        pool.starmap(run, argument_tuples, chunksize=1)

if __name__ == '__main__':
    main()
