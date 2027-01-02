# si

## Differences to the sheet index

`file_list.txt` follows the ARSO sheet index with two exceptions:

- Five sheets exist on the server but are missing in the index: `554_141`, `554_142`, `554_153`, `554_158`, `556_147`.
- Ten sheets are in the index but not on the server anymore (404, checked in January 2027). They can be added again if ARSO restores them: `b_21` `392_35`, `393_35`; `b_23` `509_169`; `b_24` `616_148`, `617_148`, `618_148`, `622_147`, `622_148`, `623_148`, `623_149`.

## Areas without laser points

The ARSO 1 m sheets are always completely filled, also where the laser scan covers only a part of the sheet. The rest of such a sheet contains interpolated heights which can be off by more than 100 m. This happens along the national border and the coast.

`nodata.gpkg` contains polygons of the areas without laser points. `source_mask.py` sets the pixels inside of them to nodata, such that other sources can fill them.

The polygons were made from the ARSO laser ground points with the script below. It looks at all sheets on the outer edge of the dataset plus those which are not fully covered according to the [sheet index](http://gis.arso.gov.si/related/lidar_porocila/lidar_fishnet_D96TM.zip), around 1260 in total, and downloads around 20 GB. An area counts as not scanned if it reaches the outer edge of the dataset and the next ground point is more than 20 m away. Other gaps, for example buildings and lakes, are left as they are.

Run it in this folder after unzipping the sheet index:

```python
# /// script
# requires-python = ">=3.13"
# dependencies = ["fiona", "laspy[lazrs]", "numpy", "rasterio", "scipy", "shapely"]
# ///

from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import os
import re
import time
import urllib.error
import urllib.request

import fiona
import laspy
import numpy as np
from rasterio.features import shapes
from rasterio.transform import from_origin
from scipy import ndimage
from shapely.geometry import box, mapping, shape
from shapely.ops import unary_union

CELL = 2  # meters
SIZE = 1000 // CELL  # cells per sheet
REACH = 20  # meters, how far the ground is trusted around a laser point
MIN_AREA = 2500  # square meters
TRUNCATED = [(389, 78)]  # ground points are cut off on the server, use all points instead

def get_blocks():
    blocks = {}
    with open('file_list.txt') as f:
        for block, x, y in re.findall(r'/(b_\d+)/D96TM/TM1_(\d+)_(\d+)\.txt', f.read()):
            blocks[(int(x), int(y))] = block
    return blocks

def get_sheets(blocks):
    with fiona.open('LIDAR_FISHNET_D96.shp') as src:
        partial = {
            tuple(int(a) for a in feature.properties['NAME'].split('_'))
            for feature in src
            if feature.properties['SHAPE_AREA'] < 999_000
        }
    steps = [-1, 0, 1]
    return [
        (x, y, block)
        for (x, y), block in sorted(blocks.items())
        if (x, y) in partial or any((x + i, y + j) not in blocks for i in steps for j in steps)
    ]

def download(sheet):
    x, y, block = sheet
    filepath = f'laz/{x}_{y}.laz'
    if os.path.isfile(filepath):
        return
    product, prefix = ('gkot', 'TM') if (x, y) in TRUNCATED else ('otr', 'TMR')
    url = f'https://gis.arso.gov.si/lidar/{product}/laz/{block}/D96TM/{prefix}_{x}_{y}.laz'
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            data = response.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print(f'no laser points for {x}_{y}')
            return
        raise
    with open(f'{filepath}.tmp', 'wb') as f:
        f.write(data)
    os.replace(f'{filepath}.tmp', filepath)
    time.sleep(0.3)

def get_gaps(sheet):
    x, y, _ = sheet
    filepath = f'laz/{x}_{y}.laz'
    left, top = x * 1000, (y + 1) * 1000
    whole_sheet = [box(left, top - 1000, left + 1000, top)]
    if not os.path.isfile(filepath):
        return whole_sheet
    points = laspy.read(filepath)
    cols = ((np.asarray(points.x) - left) // CELL).astype(int)
    rows = ((top - np.asarray(points.y)) // CELL).astype(int)
    valid = (cols >= 0) & (cols < SIZE) & (rows >= 0) & (rows < SIZE)
    scanned = np.zeros((SIZE, SIZE), dtype=bool)
    scanned[rows[valid], cols[valid]] = True
    if not scanned.any():
        print(f'no laser points inside of {x}_{y}')
        return whole_sheet

    gaps = ndimage.distance_transform_edt(~scanned) * CELL > REACH
    if not gaps.any():
        return []
    # grow the gaps back to the last laser points
    gaps = (ndimage.distance_transform_edt(~gaps) * CELL <= REACH) & ~scanned

    labels, _ = ndimage.label(gaps)
    areas = np.bincount(labels.ravel()) * CELL**2
    on_edge = np.unique(np.concatenate([labels[0], labels[-1], labels[:, 0], labels[:, -1]]))
    selected = [label for label in on_edge if label != 0 and areas[label] >= MIN_AREA]
    mask = np.isin(labels, selected)
    transform = from_origin(left, top, CELL, CELL)
    return [shape(geometry) for geometry, _ in shapes(mask.astype('uint8'), mask=mask, transform=transform)]

def main():
    blocks = get_blocks()
    sheets = get_sheets(blocks)
    print(f'{len(sheets)} sheets')
    os.makedirs('laz', exist_ok=True)
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(download, sheets))
    with ProcessPoolExecutor(6) as pool:
        gaps = [gap for gaps in pool.map(get_gaps, sheets, chunksize=4) for gap in gaps]

    # the small buffer joins the gaps of neighboring sheets
    union = unary_union([gap.buffer(0.01) for gap in gaps]).simplify(CELL)
    extent = unary_union([box(x * 1000, y * 1000, (x + 1) * 1000, (y + 1) * 1000) for x, y in blocks])
    outer_edge = extent.boundary.buffer(2 * CELL)
    polygons = [
        polygon
        for polygon in union.geoms
        if polygon.area >= MIN_AREA and polygon.intersects(outer_edge)
    ]
    schema = {'geometry': 'Polygon', 'properties': {}}
    with fiona.open('nodata.gpkg', 'w', driver='GPKG', crs='EPSG:3794', layer='nodata', schema=schema) as dst:
        for polygon in polygons:
            dst.write({'geometry': mapping(polygon), 'properties': {}})
    print(f'{len(polygons)} polygons, {sum(polygon.area for polygon in polygons) / 1e6:.1f} km2')

if __name__ == '__main__':
    main()
```
