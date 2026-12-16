# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "mercantile>=1.2.1",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob

import mercantile

aggregation_id = [folder.split('/')[-1] for folder in sorted(glob('aggregation-store/*'))][-1]

filepaths = glob(f'aggregation-store/{aggregation_id}/*-aggregation.csv')

z, x, y = [int(a) for a in '12/3072/1792'.split('/')]
target = mercantile.Tile(x=x, y=y, z=z)

for filepath in filepaths:
    filename = filepath.split('/')[-1]
    z, x, y, _ = [int(a) for a in filename.replace('-aggregation.csv', '').split('-')]
    tile = mercantile.Tile(x=x, y=y, z=z)
    if mercantile.parent(target, zoom=z) == tile:
        print(f'aggregation-store/{aggregation_id}/{filename}')
