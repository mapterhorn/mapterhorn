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
import os
import io
from multiprocessing import Pool
import time
import shutil

from pmtiles.reader import Reader, MmapSource, MemorySource
import mercantile
import numpy as np
from PIL import Image
import imagecodecs
from pmtiles.tile import zxy_to_tileid

import utils

def start(tics, name):
    tics[name] = time.time()
    return tics

def stop(tics, durations, name):
    if name not in durations:
        durations[name] = 0
    durations[name] += time.time() - tics[name]
    return durations

def report(durations):
    for name in durations.keys():
        print(f'{name}: {durations[name]:.3f} s')

def get_basenames2(aggregation_id):
    filepaths = glob(f'aggregation-store/{aggregation_id}/*-mix.todo')
    basename_tuples = []
    sorting_z = 31
    filter_tile = mercantile.Tile(z=6, x=33, y=22)
    for filepath in filepaths:
        filename = filepath.split('/')[-1]
        basename = filename.replace('-mix.todo', '')
        z, x, y, child_z = [int(a) for a in basename.split('-')]
        sorting_x = x * 2 ** (sorting_z - z)
        sorting_y = y * 2 ** (sorting_z - z)

        filter_prefix = 1
        if z > filter_tile.z:
            if mercantile.parent(mercantile.Tile(z=z, y=y, x=x), zoom=filter_tile.z) == filter_tile:
                filter_prefix = 0

        basename_tuples.append((filter_prefix, child_z, zxy_to_tileid(sorting_z, sorting_x, sorting_y), basename))
    basename_tuples.sort()
    return [basename_tuple[3] for basename_tuple in basename_tuples]

def get_basenames(aggregation_id):
    filepaths = glob(f'aggregation-store/{aggregation_id}/*-mix.todo')
    basename_tuples = []
    sorting_z = 31
    for filepath in filepaths:
        filename = filepath.split('/')[-1]
        basename = filename.replace('-mix.todo', '')
        z, x, y, child_z = [int(a) for a in basename.split('-')]
        sorting_x = x * 2 ** (sorting_z - z)
        sorting_y = y * 2 ** (sorting_z - z)
        basename_tuples.append((child_z, zxy_to_tileid(sorting_z, sorting_x, sorting_y), basename))
    basename_tuples.sort()
    return [basename_tuple[2] for basename_tuple in basename_tuples]

def load_rgb(x, y, z, reader):
    tile_bytes = reader.get(z, x, y)
    if tile_bytes is None:
        return np.zeros((512, 512, 4))
    tile_rgb = np.array(Image.open(io.BytesIO(tile_bytes)).convert('RGBA'))
    return tile_rgb / 255.0

def process(filepath):
    tics = {}
    durations = {}
    tics = start(tics, 'total')
    basename = filepath.split('/')[-1].replace('-mix', '')
    print(f'{basename} start')
    z, x, y, child_z = [int(a) for a in basename.split('-')]
    pmtiles_folder = utils.get_pmtiles_folder(x, y, z)
    pmtiles_filepath = f'{pmtiles_folder}/{basename}.pmtiles'
    mix_folder = pmtiles_folder.replace('pmtiles-store', 'mix-store')
    os.makedirs(mix_folder, exist_ok=True)
    mix_filepath = f'{mix_folder}/{basename}.pmtiles'
    tmp_folder = f'tmp-store/mix/{basename}'
    os.makedirs(tmp_folder, exist_ok=True)

    with (
        open(pmtiles_filepath, 'r+b') as pmtiles_f,
        open('layer-store/hillshade.pmtiles', 'r+b') as hillshade_f,
        open('layer-store/sentinel2.pmtiles', 'r+b') as sentinel2_f,
        open('layer-store/bluemarble.pmtiles', 'r+b') as bluemarble_f,
    ):
        pmtiles_data_bytes = pmtiles_f.read()
        pmtiles_reader = Reader(MemorySource(pmtiles_data_bytes))
        hillshade_reader = Reader(MmapSource(hillshade_f))
        sentinel2_reader = Reader(MmapSource(sentinel2_f))
        bluemarble_reader = Reader(MmapSource(bluemarble_f))

        children = None
        parent = mercantile.Tile(x=x, y=y, z=z)
        if z == child_z:
            children = [parent]
        else:
            children = mercantile.children(parent, zoom=child_z)
        
        local_fraction = {
            13: 0.9,
            12: 0.75,
            11: 0.5,
            10: 0.25,
            9: 0.1,
            8: 0.0,
            7: 0.0,
        }

        for child in children:
            out_rgb = None
            if z <= 6:
                out_rgb = load_rgb(child.x, child.y, child.z, bluemarble_reader)
            else:
                tile_rgb = load_rgb(child.x, child.y, child.z, pmtiles_reader)
                hillshade_rgb = load_rgb(child.x, child.y, child.z, hillshade_reader)
                sentinel2_rgb = load_rgb(child.x, child.y, child.z, sentinel2_reader)
                sentinel2_hillshade_rgb = sentinel2_rgb[:, :, 0:3] * hillshade_rgb[:, :, 0:3] * hillshade_rgb[:, :, 3:4] + sentinel2_rgb[:, :, 0:3] * (1 - hillshade_rgb[:, :, 3:4])
                out_rgb = local_fraction[child_z] * tile_rgb[:, :, 0:3] + (1 - local_fraction[child_z]) * sentinel2_hillshade_rgb
            out_rgb = (out_rgb * 255).astype(np.uint8)
            out_bytes = imagecodecs.webp_encode(out_rgb, lossless=False, level=90)
            with open(f'{tmp_folder}/{child.z}-{child.x}-{child.y}.webp', 'wb') as f:
                f.write(out_bytes)

    utils.create_archive(tmp_folder, mix_filepath)

    with open(f'{filepath}.done', 'w') as f:
        f.write('')
    os.remove(f'{filepath}.todo')
    shutil.rmtree(tmp_folder)

    durations = stop(tics, durations, 'total')
    report(durations)

def main():
    aggregation_id = sorted(list(glob('aggregation-store/*')))[-1].split('/')[-1]
    basenames = get_basenames(aggregation_id)
    argument_tuples = [(f'aggregation-store/{aggregation_id}/{basename}-mix',) for basename in basenames]
    print(f'num basenames: {len(basenames)}')
    with Pool() as pool:
        pool.starmap(process, argument_tuples[1:], chunksize=1)

if __name__ == '__main__':
    # main()
    process('aggregation-store/01M9MQHCE4QFW049229ECZ0HQS/4-4-6-8-mix')
