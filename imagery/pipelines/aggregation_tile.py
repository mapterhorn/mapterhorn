# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "imagecodecs>=2023.3.16",
#   "mercantile>=1.2.1",
#   "numpy>=1.24.4",
#   "pmtiles>=3.4.1",
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# tifffile = "*"
# ///

from glob import glob
import math
import os
import json

import mercantile
import rasterio
import imagecodecs
import numpy as np
from tifffile import TiffFile

import utils

def create_tiles(tmp_folder, aggregation_tile, tiff_filepath, buffer_pixels):
    base_x = aggregation_tile.x
    base_y = aggregation_tile.y
    base_z = aggregation_tile.z

    child_z = None
    with rasterio.open(tiff_filepath) as src:
        assert len(src.block_shapes) >= 1
        assert src.block_shapes[0] == (512, 512)
        horizontal_block_count = (src.width - 2 * buffer_pixels) / 512
        assert math.floor(horizontal_block_count) == horizontal_block_count
        child_z = base_z + int(math.log2(horizontal_block_count))
    z = child_z
    x_min = base_x * 2 ** (z - base_z)
    y_min = base_y * 2 ** (z - base_z)
    for i, x in enumerate(range(x_min, x_min + 2 ** (z - base_z))):
        for j, y in enumerate(range(y_min, y_min + 2 ** (z - base_z))):
            out_filepath = f'{tmp_folder}/{z}-{x}-{y}.webp'
            create_tile(i, j, tiff_filepath, out_filepath, buffer_pixels)

def create_tile(i, j, tiff_filepath, out_filepath, buffer_pixels):
    col_start = i * 512 + buffer_pixels
    col_end = (i + 1) * 512 + buffer_pixels
    row_start = j * 512 + buffer_pixels
    row_end = (j + 1) * 512 + buffer_pixels
    window = rasterio.windows.Window(
        col_off=col_start,
        row_off=row_start,
        width=col_end - col_start,
        height=row_end - row_start
    )
    subdata = None
    with rasterio.open(tiff_filepath) as src: 
        subdata = src.read(window=window, out_shape=(512, 512))
    
    subdata = np.moveaxis(subdata, 0, -1)
    out_bytes = imagecodecs.webp_encode(subdata, lossless=False, level=90)
    with open(out_filepath, 'wb') as f:
        f.write(out_bytes)

    # with rasterio.open(
    #     out_filepath,
    #     'w',
    #     driver='WEBP',
    #     width=512,
    #     height=512,
    #     count=4,
    #     dtype='uint8',
    #     QUALITY=90,
    #     LOSSLESS=False,
    # ) as dst:
    #     dst.write(subdata)

    # subdata[subdata == -9999] = 0
    # utils.save_terrarium_tile(subdata, out_filepath)


def unpack_tif(in_filepath, out_folder, parent_x, parent_y, parent_z, child_z):
    child_x_start = parent_x * 2 ** (child_z - parent_z)
    child_y_start = parent_y * 2 ** (child_z - parent_z)
    with TiffFile(in_filepath) as tif:
        page = tif.pages[0]
        for i in range(len(page.dataoffsets)):
            child_x = child_x_start + i % 2 ** (child_z - parent_z)
            child_y = child_y_start + i // 2 ** (child_z - parent_z)
            tif.filehandle.seek(page.dataoffsets[i])
            if page.databytecounts[i] == 0:
                continue
            raw = tif.filehandle.read(page.databytecounts[i])
            with open(f'{out_folder}/{child_z}-{child_x}-{child_y}.webp', 'wb') as f:
                f.write(raw)


def main(filepath, tmp_folder):
    filename = filepath.split('/')[-1]

    z, x, y, child_z = [int(a) for a in filename.replace('-aggregation.csv', '').split('-')]


    pmtiles_done_filepath = f'{tmp_folder}/pmtiles-done'
    if os.path.isfile(pmtiles_done_filepath):
        print(f'tiling {filename} already done...')
        return

    merge_done = os.path.isfile(f'{tmp_folder}/merge-done')
    if not merge_done:
        print('merge not done yet...')
        return

    buffer_pixels = None
    with open(f'{tmp_folder}/reprojection.json') as f:
        metadata = json.load(f)
        buffer_pixels = metadata['buffer_pixels']


    aggregation_tile = mercantile.Tile(x=x, y=y, z=z)
    out_folder = utils.get_pmtiles_folder(x, y, z)
    os.makedirs(out_folder, exist_ok=True)
    out_filepath = f'{out_folder}/{z}-{x}-{y}-{child_z}.pmtiles'
    merged_filepath = f'{tmp_folder}/merged-3857.tiff'
    # create_tiles(tmp_folder, aggregation_tile, merged_filepath, buffer_pixels)
    unpack_tif(merged_filepath, tmp_folder, x, y, z, child_z)
    utils.create_archive(tmp_folder, out_filepath)
    with open(pmtiles_done_filepath, 'w') as f:
        f.write('')
