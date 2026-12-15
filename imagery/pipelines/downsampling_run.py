# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "imagecodecs>=2023.3.16",
#   "mercantile>=1.2.1",
#   "numpy>=1.24.4",
#   "pillow>=10.4.0",
#   "pmtiles>=3.4.1",
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
import io
from multiprocessing import Pool
import shutil
from datetime import datetime
import os
import time

import numpy as np
from PIL import Image
import imagecodecs
import mercantile
from pmtiles.reader import Reader, MmapSource
import rasterio

import utils

def create_tile(parent_x, parent_y, parent_z, tmp_folder, pmtiles_filenames):
    tile_to_pmtiles_filename = get_tile_to_pmtiles_filename(pmtiles_filenames)
    full_data = np.zeros((1024, 1024, 4), dtype=np.uint8)
    for row_offset in range(2):
        for col_offset in range(2):
            child_x = 2 * parent_x + col_offset
            child_y = 2 * parent_y + row_offset
            child_z = parent_z + 1
            child = mercantile.Tile(x=child_x, y=child_y, z=child_z)
            if child not in tile_to_pmtiles_filename:
                continue
            child_bytes = None
            filename = tile_to_pmtiles_filename[child]
            file_z, file_x, file_y, _ = [int(a) for a in filename.replace('.pmtiles', '').split('-')]
            pmtiles_folder = utils.get_pmtiles_folder(file_x, file_y, file_z)
            filepath = f'tmp-store/{pmtiles_folder.replace("-store", "")}/{filename}'

            # only as long as pmtiles python writer does not support empty file?
            if os.path.getsize(filepath) == 0:
                continue 
            with open(filepath, 'r+b') as f:
                reader = Reader(MmapSource(f))
                child_bytes = reader.get(child_z, child_x, child_y)
            if child_bytes is None:
                continue
            
            # only as long as we do not handle this in aggregation_tile.py
            if child_bytes.startswith(b'Lerc2 '):
                continue
            child_rgb = np.array(Image.open(io.BytesIO(child_bytes)).convert('RGBA'), dtype=np.uint8)

            row_start = 512 * row_offset
            row_end = 512 * (row_offset + 1)
            col_start = 512 * col_offset
            col_end = 512 * (col_offset + 1)
            # (red * 256 + green + blue / 256) - 32768
            # full_data[row_start:row_end, col_start:col_end] = child_rgb[:, :, 0] * 256.0 + child_rgb[:, :, 1] + child_rgb[:, :, 2] / 256.0 - 32768.0
            full_data[row_start:row_end, col_start:col_end] = child_rgb
    
    parent_data = Image.fromarray(full_data)
    parent_data = parent_data.resize((512, 512), Image.LANCZOS)
    parent_rgba = np.array(parent_data.convert('RGBA'), dtype=np.uint8)
    
    # parent_data = full_data.reshape((512, 2, 512, 2, 3)).mean(axis=(1, 3)) # downsample by 4x4 pixel averaging

    # parent_data = utils.get_rounded_elevation_data(parent_data, parent_z)

    # parent_data += 32768.0
    # parent_rgb = np.zeros((512, 512, 3), dtype=np.uint8)
    # parent_rgb[:, :, 0] = parent_data // 256
    # parent_rgb[:, :, 1] = np.floor(parent_data % 256)
    # parent_rgb[:, :, 2] = np.floor((parent_data - np.floor(parent_data)) * 256)

    parent_filepath = f'{tmp_folder}/{parent_z}-{parent_x}-{parent_y}.webp'

    parent_bytes = imagecodecs.webp_encode(parent_rgba, lossless=False, level=90)
    with open(parent_filepath, 'wb') as f:
        f.write(parent_bytes)

    # parent_data.save(
    #     parent_filepath,
    #     'WEBP',
    #     quality=90,
    #     method=6,
    #     lossless=False
    # )

def get_tile_to_pmtiles_filename(pmtiles_filenames):
    tile_to_pmtiles_filename = {}
    for pmtiles_filename in pmtiles_filenames:
        pmtiles_z, pmtiles_x, pmtiles_y, child_zoom = [int(a) for a in pmtiles_filename.replace('.pmtiles', '').split('-')]
        children = None
        if pmtiles_z == child_zoom:
            children = [mercantile.Tile(x=pmtiles_x, y=pmtiles_y, z=pmtiles_z)]
        else:
            children = list(mercantile.children(mercantile.Tile(x=pmtiles_x, y=pmtiles_y, z=pmtiles_z), zoom=child_zoom))
        for child in children:
            tile_to_pmtiles_filename[child] = pmtiles_filename
    return tile_to_pmtiles_filename

def downsample_single(filepath):
    _, __, filename = filepath.split('/')
    print(f'downsampling {filename}. {datetime.now()}')
    if os.path.isfile(f'{filepath}.done'):
        print('already done...')
        return
    
    queue_folder = 'tmp-store/queue'
    os.makedirs(queue_folder, exist_ok=True)
    shutil.copy(filepath, f'{queue_folder}/{filename}.tmp')
    os.rename(f'{queue_folder}/{filename}.tmp', f'{queue_folder}/{filename}')
    ready_folder = 'tmp-store/ready'
    os.makedirs(ready_folder, exist_ok=True)
    while not os.path.isfile(f'{ready_folder}/{filename}'):
        print('waiting for download...')
        time.sleep(1)
    print('download complete.')

    tic = time.time()

    parts = filename.split('-')
    extent_z, extent_x, extent_y, parent_zoom = [int(a) for a in parts[:4]]

    out_folder = utils.get_pmtiles_folder(extent_x, extent_y, extent_z)
    os.makedirs(out_folder, exist_ok=True)
    out_filepath = f'{out_folder}/{extent_z}-{extent_x}-{extent_y}-{parent_zoom}.pmtiles'

    extent = mercantile.Tile(x=extent_x, y=extent_y, z=extent_z)
    tmp_folder = f'tmp-store/{filename.replace("-downsampling.csv", "")}'
    os.makedirs(tmp_folder, exist_ok=True)

    pmtiles_filenames = None
    with open(filepath) as f:
        pmtiles_filenames = f.readlines()
        pmtiles_filenames = pmtiles_filenames[1:] # skip header
        pmtiles_filenames = [a.strip() for a in pmtiles_filenames]

    parents = None
    if extent_z == parent_zoom:
        parents = [extent]
    else:
        parents = list(mercantile.children(extent, zoom=parent_zoom))
    
    for parent in parents:
        create_tile(parent.x, parent.y, parent.z, tmp_folder, pmtiles_filenames)
    
    utils.create_archive(tmp_folder, out_filepath)

    shutil.rmtree(tmp_folder)
    with open(f'{filepath}.done', 'w') as f:
        f.write('')
    if os.path.isfile(f'{filepath}.todo'):
        os.remove(f'{filepath}.todo')
    if os.path.isfile(f'{ready_folder}/{filename}'):
        os.remove(f'{ready_folder}/{filename}')
    print(f'{filepath} done in {(time.time() - tic):.2f} s.')

def downsample_multiple(filepaths):
    argument_tuples = [(filepath,) for filepath in filepaths]
    with Pool() as pool:
        pool.starmap(downsample_single, argument_tuples, chunksize=1)

def get_child_zoom_to_filepaths():
    child_zoom_to_filepaths = {}
    aggregation_ids = [folder.split('/')[-1] for folder in sorted(glob('aggregation-store/*'))]
    aggregation_id = aggregation_ids[-1]
    for todo_filepath in sorted(glob(f'aggregation-store/{aggregation_id}/*-downsampling.csv.todo')):
        filename = todo_filepath.split('/')[-1]
        _, __, ___, child_zoom = [int(a) for a in filename.replace('-downsampling.csv.todo', '').split('-')]
        if child_zoom not in child_zoom_to_filepaths:
            child_zoom_to_filepaths[child_zoom] = []
        child_zoom_to_filepaths[child_zoom].append(todo_filepath.replace('.todo', ''))
    return child_zoom_to_filepaths

def main():
    child_zoom_to_filepaths = get_child_zoom_to_filepaths()
    child_zooms = list(reversed(sorted(list(child_zoom_to_filepaths.keys()))))
    for child_zoom in child_zooms:
        print(child_zoom)
        print(len(child_zoom_to_filepaths[child_zoom]))
        downsample_multiple(child_zoom_to_filepaths[child_zoom])

if __name__ == '__main__':
    # main()
    downsample_single('aggregation-store/01M9MQHCE4QFW049229ECZ0HQS/5-14-7-9-downsampling.csv')
    # downsample_single('aggregation-store/01M8VQV9NWZM4NSY02RAWS3368/11-646-629-12-downsampling.csv')
    # with open('file.bin', 'wb') as f:
    #     f.write(b'Lerc2 \x04\x00\x00\x00D20\x87\x00\x02\x00\x00\x00\x02\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x08\x00\x00\x00F\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xe0?\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00')