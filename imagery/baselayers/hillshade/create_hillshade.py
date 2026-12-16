# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# pillow = "*"
# gdal = ">=3.13"
# numpy = "*"
# mercantile = "*"
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

import os
from multiprocessing import Pool
from subprocess import Popen, PIPE
from glob import glob
import shutil
import time

from PIL import Image
import mercantile
import numpy as np

def run_command(command):
    p = Popen(command, shell=True, stdout=PIPE, stderr=PIPE)
    stdout, stderr = p.communicate()
    return (stdout.decode(), stderr.decode())

def get_resolution(zoom):
    tile = mercantile.Tile(x=0, y=0, z=zoom)
    bounds = mercantile.xy_bounds(tile)
    return (bounds.right - bounds.left) / 512

def create_warp(in_filepath, out_filepath, zoom, aggregation_tile):
    left, bottom, right, top = mercantile.xy_bounds(aggregation_tile)
    resolution = get_resolution(zoom)
    command = 'gdalwarp -of vrt -overwrite '
    command += '-t_srs EPSG:3857 '
    command += f'-tr {resolution} {resolution} '
    command += f'-te {left - 2 * resolution} {bottom - 2 * resolution} {right + 2 * resolution} {top + 2 * resolution} '
    command += '-r cubicspline '
    command += '-dstnodata -9999 '
    command += f'{in_filepath} {out_filepath}'
    print(command)
    out, err = run_command(command)
    print(out)
    print(err)

def translate(in_filepath, out_filepath):
    command = 'GDAL_CACHEMAX=512 GDAL_NUM_THREADS=1 gdal_translate --config GDAL_MAX_DATASET_POOL_SIZE 1 -of COG '
    command += '-co BIGTIFF=IF_NEEDED -co ADD_ALPHA=YES -co OVERVIEWS=NONE '
    command += '-co SPARSE_OK=YES -co BLOCKSIZE=512 -co COMPRESS=DEFLATE '
    command += f'{in_filepath} '
    command += f'{out_filepath}'
    out, err = run_command(command)
    print(out, err)

def create_hillshade(in_filepath, out_filepath):
    command = f'GDAL_CACHEMAX=512 GDAL_NUM_THREADS=1 gdaldem hillshade -igor -az 180 -z 2.0 {in_filepath} {out_filepath}'
    out, err = run_command(command)
    print(out)
    print(err)

# def contrast(img, factor):
#     arr = np.asarray(img).astype(np.float32)
#     rgb, alpha = arr[..., :3], arr[..., 3:]
#     mid = 128.0
#     rgb = (rgb - mid) * factor + mid
#     rgb = np.clip(rgb, 0, 255)
#     return Image.fromarray(np.concatenate([rgb, alpha], axis=-1).astype(np.uint8))

def adjust_and_tile(in_filepath):
    img = Image.open(in_filepath)
    img = img.convert('RGBA')
    
    filename = in_filepath.split('/')[-1]
    z, x, y, child_z = [int(a) for a in filename.replace('.png', '').split('-')]
    for i in range(2 ** (child_z - z)):
        for j in range(2 ** (child_z - z)):
            pixel_x_start = 2 + i * 512
            pixel_y_start = 2 + j * 512
            tile = img.crop((pixel_x_start, pixel_y_start, pixel_x_start + 512, pixel_y_start + 512))
            child_x = x * 2 ** (child_z - z) + i
            child_y = y * 2 ** (child_z - z) + j
            folder = f'tiles/{child_z}/{child_x}'
            os.makedirs(folder, exist_ok=True)
            out_filepath = f'{folder}/{child_y}.webp'
            tile.save(out_filepath)

def create_tiles_single(x, y, z, child_z):
    mosaic_filepath = 'mosaic.vrt'
    os.makedirs('warp', exist_ok=True)
    warp_filepath = f'warp/{z}-{x}-{y}-{child_z}.vrt'
    create_warp(mosaic_filepath, warp_filepath, child_z, mercantile.Tile(x=x, y=y, z=z))

    os.makedirs('dem', exist_ok=True)
    dem_filepath = f'dem/{z}-{x}-{y}-{child_z}.tif'
    translate(warp_filepath, dem_filepath)

    os.makedirs('hillshade', exist_ok=True)
    hillshade_filepath = f'hillshade/{z}-{x}-{y}-{child_z}.png'
    create_hillshade(dem_filepath, hillshade_filepath)

    adjust_and_tile(hillshade_filepath)

    os.remove(warp_filepath)
    os.remove(dem_filepath)
    os.remove(hillshade_filepath)
    os.remove(f'{hillshade_filepath}.aux.xml')

    
def create_tiles_argument_tuples(x, y, z, min_child_z, max_child_z):
    MAX_OVERZOOM_LEVELS = 3
    parent = mercantile.Tile(x=x, y=y, z=z)
    argument_tuples = []
    for child_z in range(min_child_z, max_child_z + 1):
        aggregation_z = max(z, child_z - MAX_OVERZOOM_LEVELS)
        if aggregation_z > parent.z:
            for aggregation_tile in mercantile.children(parent, zoom=aggregation_z):
                argument_tuples.append((aggregation_tile.x, aggregation_tile.y, aggregation_tile.z, child_z))
        else:
            argument_tuples.append((parent.x, parent.y, parent.z, child_z))
    return argument_tuples

def create_tiles(x, y, z, min_child_z, max_child_z):
    argument_tuples = create_tiles_argument_tuples(x, y, z, min_child_z, max_child_z)
    with Pool() as pool:
        pool.starmap(create_tiles_single, argument_tuples, chunksize=1)

def create_all(min_child_z, max_child_z):
    filepaths = sorted(glob('tasks/*.todo'))

    filepath_packs = []
    pack = []
    PACK_SIZE = 4
    for filepath in filepaths:
        if os.path.isfile(filepath.replace('.todo', '.done')):
            continue
        # z, x, y = [int(a) for a in filepath.replace('tasks/', '').replace('.todo', '').split('-')]
        # if mercantile.parent(mercantile.Tile(x=x, y=y, z=z), zoom=4) not in [mercantile.Tile(x=8, y=5, z=4)]:
        #     continue
        pack.append(filepath)
        if len(pack) == PACK_SIZE:
            filepath_packs.append(pack)
            pack = []
    if len(pack) > 0:
        filepath_packs.append(pack)
    
    for pack in filepath_packs:
        argument_tuples = []
        for filepath in pack:
            z, x, y = [int(a) for a in filepath.replace('tasks/', '').replace('.todo', '').split('-')]
            argument_tuples.extend(create_tiles_argument_tuples(x, y, z, min_child_z, max_child_z))
        with Pool() as pool:
            pool.starmap(create_tiles_single, argument_tuples, chunksize=1)
        for filepath in pack:
            with open(filepath.replace('.todo', '.done'), 'w') as f:
                f.write('')

if __name__ == '__main__':
    # tic = time.time()

    # x = 67
    # y = 45
    # z = 7
    # child_z = 11
    # create_tiles_single(x, y, z, child_z)

    # print(time.time() - tic)

    # tic = time.time()

    # x = 33
    # y = 22
    # z = 6
    # min_child_z = 6
    # max_child_z = 12
    # create_tiles(x, y, z, min_child_z, max_child_z)

    # print(time.time() - tic)

    # tic = time.time()

    # x = 0
    # y = 13
    # z = 6
    # min_child_z = 6
    # max_child_z = 12
    # create_tiles(x, y, z, min_child_z, max_child_z)

    # print(time.time() - tic)

    # z = 6
    # x = 33
    # y = 22
    # tic = time.time()
    # create_adjusted(x, y, z)
    # print(time.time() - tic)

    # z = 6
    # x = 33
    # y = 22
    # create_children(x, y, z, 9)

    create_all(7, 12)