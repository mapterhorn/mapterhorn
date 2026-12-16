# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# rasterio = "*"
# numpy = "*"
# ///

import rasterio
from rasterio.windows import Window
import numpy as np

from l2a_optimized import evaluate_pixel

WINDOW = 1024

def load_window(filepath, row_off, col_off):
    with rasterio.open(filepath) as src:
        win = Window(col_off, row_off, WINDOW, WINDOW)
        data = src.read(1, window=win).astype(np.float32)
        mask = np.where(data == src.nodata, 0.0, 1.0)
        scaled_values = data / 10_000
        return scaled_values, mask

def combine(b04_filepath, b03_filepath, b02_filepath, output_filepath, params):

    profile = None
    height = 0
    width = 0
    with rasterio.open(b04_filepath) as ref_src:
        profile = ref_src.profile.copy()
        height, width = ref_src.height, ref_src.width

    out_profile = profile.copy()
    out_profile.update(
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
    )
    out_profile.pop('nodata')

    with rasterio.open(output_filepath, 'w', **out_profile, OVERVIEWS='NONE') as dst:
        for row_off in range(0, height, WINDOW):
            for col_off in range(0, width, WINDOW):

                b04, mask = load_window(b04_filepath, row_off, col_off)
                b03, _ = load_window(b03_filepath, row_off, col_off)
                b02, _ = load_window(b02_filepath, row_off, col_off)

                r_s, g_s, b_s = evaluate_pixel(
                    b04, b03, b02,
                    params['MAX_R'], params['MID_R'], params['SATURATION'],
                    params['GAMMA'], params['GAMMA_OFFSET'], params['BRIGHTNESS'],
                )

                tile = np.stack([r_s, g_s, b_s, mask], axis=0)
                tile = (tile * 255).astype(np.uint8)

                win_w = min(WINDOW, width - col_off)
                win_h = min(WINDOW, height - row_off)
                tile = tile[:, :win_h, :win_w]

                dst.write(tile, window=Window(col_off, row_off, win_w, win_h))

if __name__ == '__main__':
    params = {}
    params['MAX_R'] = 3.0 # 3.0
    params['MID_R'] = 0.11 # 0.13
    params['SATURATION'] = 0.6 # 1.2
    params['GAMMA'] = 3 # 1.8
    params['GAMMA_OFFSET'] = 0.01 # 0.01
    params['BRIGHTNESS'] = 3 # 1.0

    b04_filepath = 'B04.tif'
    b03_filepath = 'B03.tif'
    b02_filepath = 'B02.tif'
    output_filepath = 'combined.tif'
    combine(b04_filepath, b03_filepath, b02_filepath, output_filepath, params)