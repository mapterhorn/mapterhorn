# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "rasterio>=1.3.11",
#   "numpy>=1.24.4",
#   "scipy>=1.10.1",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
import os
import time
import json

import rasterio
from rasterio.enums import ColorInterp
import numpy as np
from scipy import ndimage


def merge(filepath, tmp_folder):
    filename = filepath.split('/')[-1]

    _, x, y, __ = [int(a) for a in filename.replace('-aggregation.csv', '').split('-')]

    done_filepath = f'{tmp_folder}/merge-done'
    if os.path.isfile(done_filepath):
        print(f'merge {filename} already done...')
        return

    metadata_filepath = f'{tmp_folder}/reprojection.json'
    if not os.path.isfile(metadata_filepath):
        print(f'{filepath} reprojection not done yet...')
        return
    
    num_tiff_files = len(glob(f'{tmp_folder}/*.tiff'))

    if num_tiff_files == 0:
        raise ValueError(f'failed to read tifs of {filepath}')

    output_path = f'{tmp_folder}/merged-3857.tiff'
    if num_tiff_files == 1:
        os.rename(f'{tmp_folder}/0-3857.tiff', output_path)
        with open(done_filepath, 'w') as f:
            f.write('')
        return

    tiff_filepaths = [f'{tmp_folder}/{i}-3857.tiff' for i in range(num_tiff_files)]

    buffer_pixels = None
    with open(metadata_filepath) as f:
        metadata = json.load(f)
        buffer_pixels = metadata['buffer_pixels']
    
    with rasterio.env.Env(GDAL_CACHEMAX=256):
        with rasterio.open(tiff_filepaths[0]) as src:
            height = src.height
            width = src.width
            profile = src.profile.copy()
            profile.update(
                driver='COG',
                count=4,
                dtype='uint8',
                compress='WEBP',
                quality=90,
                webp_lossless=False,
                interleave='pixel',
                tiled=True,
                blockxsize=512,
                blockysize=512,
                overviews='none',
            )
            
            with rasterio.open(output_path, 'w', **profile) as dst:
                dst.colorinterp = [
                    ColorInterp.red,
                    ColorInterp.green,
                    ColorInterp.blue,
                    ColorInterp.alpha,
                ]
                for y in range(0, height, 512):
                    for x in range(0, width, 512):
                        
                        window = rasterio.windows.Window(x, y, 512, 512)
                        
                        merged_tile = None
                        with rasterio.open(tiff_filepaths[0]) as src:
                            merged_tile = src.read(window=window)
                        
                        filled_from_start = (0 not in merged_tile[3, :, :])

                        if not filled_from_start:

                            for tiff_filepath in tiff_filepaths[1:]:
                                current_tile = None
                                with rasterio.open(tiff_filepath) as src:
                                    current_tile = src.read(window=window)
                                
                                copy_mask = (merged_tile[3, :, :] == 0) & (current_tile[3, :, :] != 0)
                                merged_tile[:, copy_mask] = current_tile[:, copy_mask]

                                if 0 not in merged_tile[3, :, :]:
                                    break
                                
                        dst.write(merged_tile, window=window)
        
    # for tiff_filepath in tiff_filepaths:
    #     os.remove(tiff_filepath)

    with open(done_filepath, 'w') as f:
        f.write('')

if __name__ == '__main__':
    filepath = 'aggregation-store/01K7M3DMZF4RFVFYDWN9KF1Q4N/12-2130-1459-17-aggregation.csv'
    tic = time.time()
    merge(filepath)
