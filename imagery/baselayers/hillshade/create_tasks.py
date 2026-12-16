# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# requests = "*"
# mercantile = "*"
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

import os

import requests

import mercantile

def main():
    os.makedirs('tasks', exist_ok=True)
    parent = mercantile.Tile(x=0, y=0, z=0)
    for child in mercantile.children(parent, zoom=6):
        url = f'https://tiles.mapterhorn.com/{child.z}/{child.x}/{child.y}.webp'
        r = requests.get(url)
        if r.status_code == 200:
            with open(f'tasks/{child.z}-{child.x}-{child.y}.todo', 'w') as f:
                f.write('')

if __name__ == '__main__':
    main()