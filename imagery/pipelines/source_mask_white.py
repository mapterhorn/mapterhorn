# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "numpy>=1.24.4",
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# gdal = "==3.13.3"
# libgdal-jp2openjpeg = "==3.13.3"
# ///

from glob import glob
import sys
import os
from multiprocessing import Pool
import subprocess

import numpy as np
import rasterio

OVERVIEW = 8
MIN_WHITE_SHARE = 0.95 # not 1, as lossy compression blurs the edges of white cells

# 255 for cells with imagery, 0 for white ones. Snow is safe, as it never fills a whole cell with pure white.
def get_cell_mask(src, cell_size):
    if src.width % cell_size != 0 or src.height % cell_size != 0 or cell_size % OVERVIEW != 0:
        raise ValueError(f'{src.name}: {src.width} x {src.height} pixels do not divide into cells of {cell_size}')
    rows, cols, n = src.height // cell_size, src.width // cell_size, cell_size // OVERVIEW
    data = src.read([1, 2, 3], out_shape=(3, rows * n, cols * n))
    white_share = (data == 255).all(axis=0).reshape(rows, n, cols, n).mean(axis=(1, 3))
    return np.where(white_share >= MIN_WHITE_SHARE, 0, 255).astype('uint8')

def to_masked_cog(filepath, cell_size):
    stem = os.path.splitext(filepath)[0]
    mask_filepath, vrt_filepath, tmp_filepath = f'{stem}.mask', f'{stem}.vrt', f'{stem}.tmp'
    with rasterio.open(filepath) as src:
        mask = get_cell_mask(src, cell_size)
        width, height = src.width, src.height

    if mask.any():
        # one mask pixel per cell, stretched over the image
        rows, cols = mask.shape
        with rasterio.open(mask_filepath, 'w', driver='GTiff', width=cols, height=rows, count=1, dtype='uint8') as dst:
            dst.write(mask, 1)
        subprocess.run(['gdal_translate', '-q', '-of', 'VRT', '-b', '1', '-b', '2', '-b', '3', filepath, vrt_filepath], check=True)
        with open(vrt_filepath) as f:
            vrt = f.read()
        mask_band = f'<MaskBand><VRTRasterBand dataType="Byte"><SimpleSource><SourceFilename relativeToVRT="1">{os.path.basename(mask_filepath)}</SourceFilename>'
        mask_band += f'<SourceBand>1</SourceBand><SrcRect xOff="0" yOff="0" xSize="{cols}" ySize="{rows}"/><DstRect xOff="0" yOff="0" xSize="{width}" ySize="{height}"/>'
        mask_band += '</SimpleSource></VRTRasterBand></MaskBand>'
        with open(vrt_filepath, 'w') as f:
            f.write(vrt.replace('</VRTDataset>', f'{mask_band}</VRTDataset>'))
        # same options as in source_to_cog.py
        command = 'GDAL_CACHEMAX=512 gdal_translate -q -of COG -b 1 -b 2 -b 3 -b mask -co BLOCKSIZE=512 -co OVERVIEWS=NONE -co SPARSE_OK=YES -co ADD_ALPHA=YES -co BIGTIFF=YES -co COMPRESS=WEBP -co QUALITY=90 '
        command += f'"{vrt_filepath}" "{tmp_filepath}"'
        subprocess.run(command, shell=True, check=True)
        os.remove(vrt_filepath)
        os.remove(mask_filepath)
        os.rename(tmp_filepath, f'{stem}.tif')
    os.remove(filepath)

def main(source, suffix, cell_size):
    filepaths = sorted(glob(f'source-store/{source}/*.{suffix}'))
    print(f'num files: {len(filepaths)}')
    with Pool() as pool:
        pool.starmap(to_masked_cog, [(filepath, cell_size) for filepath in filepaths], chunksize=1)

if __name__ == '__main__':
    if len(sys.argv) != 4:
        print('Not enough arguments. Usage: source_mask_white.py {{source}} {{suffix}} {{cell_size}}')
        exit()
    print(f'masking white cells and converting to cog for {sys.argv[1]}...')
    main(sys.argv[1], sys.argv[2], int(sys.argv[3]))
