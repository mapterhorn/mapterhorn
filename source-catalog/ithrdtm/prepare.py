# /// script
# requires-python = ">=3.13"
# dependencies = ["numpy", "pyogrio", "pyproj", "rasterio", "shapely>=2.1"]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

import argparse
from pathlib import Path

import numpy as np
from pyogrio.raw import read
from pyproj import Transformer
import rasterio
from rasterio.features import rasterize
from rasterio.windows import Window
import shapely

DATA = Path('data/ithrdtm')
MASK_URL, DEM_URL = Path(__file__).with_name('file_list.txt').read_text().splitlines()
CRS = 'EPSG:6875'


def polygons(path, **filters):
    meta, _, wkb, _ = read(path, columns=[], **filters)
    shapes = shapely.from_wkb(wkb)
    if meta['crs'] != CRS:
        project = Transformer.from_crs(meta['crs'], CRS, always_xy=True)
        shapes = shapely.transform(shapes, project.transform, interleaved=False)
    return shapely.STRtree(shapely.get_parts(shapes))


def extract(src, window, layers, folder):
    bounds = src.window_bounds(window)
    transform = src.window_transform(window)
    burns = []
    for tree, value in layers:
        indices = tree.query(shapely.box(*bounds))
        for geom in shapely.clip_by_rect(tree.geometries[indices], *bounds):
            if not geom.is_empty:
                burns.append((geom, value))
    if not burns:
        return False

    keep = rasterize(burns, (window.height, window.width), transform=transform, dtype='uint8')
    if not keep.any():
        return False
    data = src.read(1, window=window, masked=True).filled(-9999)
    data[(keep == 0) | ~np.isfinite(data)] = -9999
    if not np.any(data != -9999):
        return False

    path = folder / f'HRDM5m_20261030_{window.col_off}_{window.row_off}.tif'
    with rasterio.open(path, 'w', driver='GTiff', width=window.width, height=window.height,
                       count=1, dtype='float32', crs=src.crs, transform=transform,
                       nodata=-9999, tiled=True, compress='DEFLATE') as dst:
        dst.write(data, 1)
    print(path)
    return True


def main(sample):
    mask = polygons(DATA / Path(MASK_URL).name, layer='simplified',
                    where="Name IN ('NOPRS', 'DTM 01 PCRFVG')")
    layers = [(mask, 1)]
    folder = DATA if sample else Path('source-store/ithrdtm')
    if not sample:
        # Regional coverage wins even where its pixel size matches this mosaic.
        for bounds in sorted(Path('source-store').glob('it*/bounds.csv')):
            source = bounds.parent.name
            if source != 'ithrdtm':
                layers.append((polygons(f'polygon-store/{source}.gpkg'), 0))
        if any(folder.glob('*.tif')):
            raise FileExistsError('Use an empty ithrdtm output directory to avoid stale tiles')
    folder.mkdir(parents=True, exist_ok=True)

    with rasterio.Env(GDAL_DISABLE_READDIR_ON_OPEN='EMPTY_DIR', GDAL_HTTP_MAX_RETRY='2'), \
            rasterio.open(DEM_URL if sample else DATA / Path(DEM_URL).name) as src:
        if src.crs != CRS or src.res != (5, 5) or src.count != 1:
            raise ValueError('Unexpected HR-DTM-5m grid')
        if sample:
            # One COG block near Monte Civetta, straddling a NOPRS/TINITALY boundary.
            if not extract(src, Window(84992, 15360, 512, 512), layers, folder):
                raise ValueError('Empty sample')
            return
        size = 4096
        for y in range(0, src.height, size):
            for x in range(0, src.width, size):
                window = Window(x, y, min(size, src.width - x), min(size, src.height - y))
                extract(src, window, layers, folder)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--sample', action='store_true')
    main(parser.parse_args().sample)
