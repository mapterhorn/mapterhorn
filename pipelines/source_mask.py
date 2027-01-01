# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "fiona>=1.10.1",
#   "numpy>=1.24.4",
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
from multiprocessing import Pool
import os
import sys

import fiona
import numpy as np
import rasterio
from rasterio.features import geometry_mask
from rasterio.warp import transform_bounds, transform_geom
from rasterio.windows import Window

BLOCK_SIZE = 512
WINDOW_SIZE = 8 * BLOCK_SIZE

def read_polygons(polygon_filepath, crs, bounds):
    with fiona.open(polygon_filepath) as src:
        polygon_crs = src.crs.to_wkt()
        bbox = transform_bounds(crs, polygon_crs, *bounds)
        geometries = [feature.geometry.__geo_interface__ for feature in src.filter(bbox=bbox)]
    return [transform_geom(polygon_crs, crs, geometry) for geometry in geometries]

def mask(filepath, polygon_filepath):
    tmp_filepath = f'{filepath}.tmp'
    num_masked = 0
    with rasterio.open(filepath) as src:
        if src.crs is None:
            raise ValueError(f'crs not defined on {filepath}')
        if src.nodata is None:
            raise ValueError(f'nodata not defined on {filepath}')
        polygons = read_polygons(polygon_filepath, src.crs, src.bounds)
        if len(polygons) == 0:
            return 0

        profile = {
            'driver': 'GTiff',
            'width': src.width,
            'height': src.height,
            'count': 1,
            'dtype': src.dtypes[0],
            'crs': src.crs,
            'transform': src.transform,
            'nodata': src.nodata,
            'tiled': True,
            'blockxsize': BLOCK_SIZE,
            'blockysize': BLOCK_SIZE,
            'compress': 'LERC',
            'max_z_error': 0.001,
            'sparse_ok': True,
            'bigtiff': 'IF_SAFER',
        }
        with rasterio.open(tmp_filepath, 'w', **profile) as dst:
            for row in range(0, src.height, WINDOW_SIZE):
                for col in range(0, src.width, WINDOW_SIZE):
                    width = min(WINDOW_SIZE, src.width - col)
                    height = min(WINDOW_SIZE, src.height - row)
                    window = Window(col, row, width, height)
                    data = src.read(1, window=window)
                    inside = geometry_mask(
                        polygons,
                        out_shape=data.shape,
                        transform=src.window_transform(window),
                        invert=True,
                    )
                    num_masked += int(np.count_nonzero(inside & (data != src.nodata)))
                    data[inside] = src.nodata
                    dst.write(data, 1, window=window)
    os.replace(tmp_filepath, filepath)
    return num_masked

def main():
    if len(sys.argv) != 3:
        print('arguments missing, usage: python source_mask.py {{source}} {{polygon_filepath}}')
        exit()
    source = sys.argv[1]
    polygon_filepath = sys.argv[2]
    print(f'setting pixels of {source} inside {polygon_filepath} to nodata...')

    filepaths = sorted(glob(f'source-store/{source}/*.tif'))
    with Pool() as pool:
        nums_masked = pool.starmap(mask, [(filepath, polygon_filepath) for filepath in filepaths], chunksize=1)

    num_files = sum(1 for num_masked in nums_masked if num_masked > 0)
    print(f'masked {sum(nums_masked):_} pixels in {num_files:_} of {len(filepaths):_} files')

if __name__ == '__main__':
    main()
