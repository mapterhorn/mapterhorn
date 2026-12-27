# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# gdal = "==3.13.3"
# ///

from glob import glob
import math
import sys
import os
from multiprocessing import Pool
import subprocess

import rasterio

def run_command(command):
    p = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = p.communicate()
    if p.returncode != 0:
        raise Exception(f'command failed: {command}\n{stdout.decode()}\n{stderr.decode()}')
    return stdout.decode(), stderr.decode()

def make_tile(filepath, x, y, w, h):
    filepath_without_suffix = filepath.replace('.tif', '')
    out_filepath = f'{filepath_without_suffix}_tile_{x}_{y}.tif'

    with rasterio.open(filepath) as src:
        mask = src.read_masks(1, window=rasterio.windows.Window(x, y, w, h))
    if not mask.any():
        print('skipping empty tile', out_filepath)
        return

    # write to .tmp first so that an interrupted run leaves no broken tif
    run_command(f'GDAL_CACHEMAX=512 gdal_translate -of COG -srcwin {x} {y} {w} {h} -b 1 -b 2 -b 3 -b mask -co BLOCKSIZE=512 -co OVERVIEWS=NONE -co SPARSE_OK=YES -co ADD_ALPHA=YES -co BIGTIFF=YES -co COMPRESS=WEBP -co QUALITY=90 "{filepath}" "{out_filepath}.tmp"')
    os.rename(f'{out_filepath}.tmp', out_filepath)
    print('wrote tile', out_filepath)

def get_offsets(size, tile_size):
    count = math.ceil(size / tile_size)
    return [i * size // count for i in range(count + 1)]

def slice_tif(filepath, tile_size):
    argument_tuples = []
    with rasterio.open(filepath) as src:
        # equal slices, because a thin leftover would get a different maxzoom than its neighbours
        xs = get_offsets(src.width, tile_size)
        ys = get_offsets(src.height, tile_size)
        for x, x_end in zip(xs, xs[1:]):
            for y, y_end in zip(ys, ys[1:]):
                argument_tuples.append((filepath, x, y, x_end - x, y_end - y))

    with Pool() as pool:
        pool.starmap(make_tile, argument_tuples, chunksize=1)

def main(source, tile_size):
    filepaths = sorted(glob(f'source-store/{source}/*.tif'))
    # slices of an earlier, interrupted run
    filepaths = [filepath for filepath in filepaths if '_tile_' not in filepath]

    for filepath in filepaths:
        slice_tif(filepath, tile_size)
        os.remove(filepath)

if __name__ == '__main__':
    source = None
    tile_size = None
    if len(sys.argv) == 3:
        source = sys.argv[1]
        tile_size = int(sys.argv[2])
        print(f'slicing source {source} into tiles of size {tile_size}...')
    else:
        print('wrong number of arguments: source_slice.py {{source}} {{tile_size}}')
        exit()

    main(source, tile_size)
