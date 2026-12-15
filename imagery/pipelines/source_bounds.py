# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
import sys
import math

import rasterio
from rasterio.warp import transform_bounds, transform

_, __, X_MAX_3857, ___ = transform_bounds('EPSG:4326', 'EPSG:3857', -180, 0, 180, 0)

def main(source):
    filepaths = sorted(glob(f'source-store/{source}/*.tif'))

    bounds_file_lines = ['filename,left,bottom,right,top,width,height\n']

    for j, filepath in enumerate(filepaths):
        print(filepath)
        with rasterio.open(filepath) as src:
            source_left, source_bottom, source_right, source_top = tuple(src.bounds)
            if src.crs == 'EPSG:4326':
                source_left = max(source_left, -180)
                source_bottom = max(source_bottom, -90)
                source_right = min(source_right, 180)
                source_top = min(source_top, 90)
            print(source_left, source_bottom, source_right, source_top)
            if src.crs is None:
                raise ValueError(f'crs not defined on {filepath}')
            left, bottom, right, top = transform_bounds(src.crs, 'EPSG:3857', source_left, source_bottom, source_right, source_top)
            print((left, bottom, right, top))
            if right - left > 0.9 * 2 * X_MAX_3857:
                # probably the image crosses the antimeridian
                # in this case rasterio.warp.transform_bounds mixes up left and right
                # and we need to flip it back
                left, right = right, left

            for num in [left, bottom, right, top]:
                if not math.isfinite(num):
                    raise ValueError(f'Number in bounds is not finite. src.bounds={src.bounds} src.crs={src.crs} bounds={(left, bottom, right, top)}')
            filename = filepath.split('/')[-1]
            bounds_file_lines.append(f'{filename},{left},{bottom},{right},{top},{src.width},{src.height}\n')
            if j % 100 == 0:
                print(f'{j} / {len(filepaths)}')

    with open(f'source-store/{source}/bounds.csv', 'w') as f:
        f.writelines(bounds_file_lines)

if __name__ == '__main__':
    source = None
    if len(sys.argv) > 1:
        source = sys.argv[1]
        print(f'creating bounds for {source}...')
    else:
        print('source argument missing...')
        exit()

    main(source)
