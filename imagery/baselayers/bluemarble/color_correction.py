# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# pillow = "*"
# rasterio = "*"
# numpy = "*"
# ///

import os
from glob import glob
from multiprocessing import Pool

import PIL
from PIL import Image, ImageEnhance
import rasterio
import numpy as np

PIL.Image.MAX_IMAGE_PIXELS = 2 * 466560000

def edit_contrast(img, contrast):
    lut = 3 * [min(255, max(0, int((i - 128) * contrast + 128))) for i in range(256)]
    return img.point(lut)

def edit_brightness(img, brightness):
    enhancer = ImageEnhance.Brightness(img)
    return enhancer.enhance(brightness)

def edit_color(img, color):
    enhancer = ImageEnhance.Color(img)
    return enhancer.enhance(color)

def correct(in_filepath, out_filepath):

    profile = None
    data = None

    with rasterio.open(in_filepath) as src:
        profile = src.profile.copy()
        data = src.read()

    img = Image.fromarray(np.transpose(data, (1, 2, 0)).astype(np.uint8))

    img = edit_contrast(img, 0.85)
    img = edit_brightness(img, 1.3)
    img = edit_color(img, 0.8)

    arr = np.transpose(np.array(img), (2, 0, 1))

    out_profile = {
        'driver': 'GTiff', 
        'dtype': 'uint8', 
        'nodata': None, 
        'count': 3, 
        'blockxsize': 512, 
        'blockysize': 512, 
        'tiled': True, 
        'compress': 'webp', 
        'interleave': 'pixel', 
        'WEBP_LEVEL': 90
    }
    out_profile['width'] = profile['width']
    out_profile['height'] = profile['height']
    out_profile['crs'] = profile['crs']
    out_profile['transform'] = profile['transform']
   
    with rasterio.open(out_filepath, 'w', **out_profile) as dst:
        dst.write(arr)

def main():
    folder = 'source-store/bluemarble'
    os.makedirs(folder, exist_ok=True)
    filepaths = glob('source-store/bluemarbleorig/*.tif')
    argument_tuples = []
    for filepath in filepaths:
        filename = filepath.split('/')[-1]
        out_filepath = f'{folder}/{filename}'
        argument_tuples.append((filepath, out_filepath))

    with Pool() as pool:
        pool.starmap(correct, argument_tuples, chunksize=1)

if __name__ == '__main__':
    main()
