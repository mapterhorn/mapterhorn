# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# numpy = "*"
# ///

# The evaluate_pixel function was taken from:
# https://github.com/sentinel-hub/custom-scripts/blob/main/sentinel-2/l2a_optimized/script.js
# Source license CC-BY-SA.
# This file is licensed as CC-BY-SA.

import numpy as np

def evaluate_pixel(b04, b03, b02, max_r, mid_r, sat, gamma, g_off, brightness):

    def s_adj(a):
        return adj_gamma(adj(a, mid_r, 1, max_r))

    def adj_gamma(b):
        return ((b + g_off) ** gamma - g_off_pow) / g_off_range

    def sat_enh(r, g, b):
        avg_s = (r + g + b) / 3.0 * (1 - sat)
        return [clip(avg_s + r * sat), clip(avg_s + g * sat), clip(avg_s + b * sat)]

    def clip(s):
        return np.clip(s, 0, 1)

    def adj(a, tx, ty, max_c):
        ar = clip(a / max_c)
        return ar * (ar * (tx / max_c + ty - 1) - ty) / (ar * (2 * tx / max_c - 1) - tx / max_c)

    def s_rgb(c):
        return np.where(c <= 0.0031308, 12.92 * c, 1.055 * (c ** (1 / 2.4)) - 0.055)
    
    def adjust_brightness(rgb, brightness):
        return [clip(rgb[0] * brightness), clip(rgb[1] * brightness), clip(rgb[2] * brightness)]
        
    g_off_pow = g_off ** gamma
    g_off_range = (1 + g_off) ** gamma - g_off_pow

    rgb_lin = sat_enh(s_adj(b04), s_adj(b03), s_adj(b02))

    # note: the original script does not have the following brightness adjustment line
    rgb_lin = adjust_brightness(rgb_lin, brightness)

    return [s_rgb(rgb_lin[0]), s_rgb(rgb_lin[1]), s_rgb(rgb_lin[2])]
