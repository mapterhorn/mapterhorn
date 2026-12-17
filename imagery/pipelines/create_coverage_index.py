# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "mercantile>=1.2.1",
#   "pmtiles>=3.4.1",
#   "supermercado>=0.2.0",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

import json
from glob import glob
import os
import shutil
import subprocess

import mercantile
import supermercado
from pmtiles.tile import zxy_to_tileid, tileid_to_zxy, TileType, Compression
from pmtiles.writer import Writer

MACROTILE_Z = 12

def run_command(command):
    p = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = p.communicate()
    result = stdout.decode(), stderr.decode()
    return result

def get_coverage_tiles(source):
    print(f'creating coverage csv for source {source}')

    coverage_filepath = f'polygon-store/{source}_coverage.csv'
    if os.path.isfile(coverage_filepath):
        print('already done...')
        return get_cached_coverage_tiles(coverage_filepath)

    tmp_folder = f'polygon-store/{source}_tmp'
    os.makedirs(tmp_folder, exist_ok=True)

    filepath_exploded = f'{tmp_folder}/exploded.gpkg'
    if os.path.isfile(filepath_exploded):
        os.remove(filepath_exploded)
    
    command = f'ogr2ogr -t_srs EPSG:4326 -explodecollections {filepath_exploded} polygon-store/{source}.gpkg'
    run_command(command)

    filepath_buffered = f'{tmp_folder}/buffered.gpkg'
    if os.path.isfile(filepath_buffered):
        os.remove(filepath_buffered)

    command = f'ogr2ogr {filepath_buffered} {filepath_exploded} -dialect SQLite -sql "SELECT ST_Union(ST_Buffer(ST_Simplify(geom, 0.0009), 0.009, 2)) AS geometry, * FROM \\"union\\""'
    run_command(command)

    filepath_4326 = f'{tmp_folder}/4326.geojson'
    if os.path.isfile(filepath_4326):
        os.remove(filepath_4326)

    command = f'ogr2ogr -t_srs EPSG:4326 -explodecollections {filepath_4326} {filepath_buffered}'
    run_command(command)

    data = None
    with open(filepath_4326) as f:
        data = json.load(f)

    print('burning coverage tiles...')
    tiles = [mercantile.Tile(x=int(tile[0]), y=int(tile[1]), z=int(tile[2])) for tile in supermercado.burntiles.burn(data['features'], MACROTILE_Z)]
    lines = ['x,y,z']
    for tile in tiles:
        lines.append(f'{tile.x},{tile.y},{tile.z}')

    with open(coverage_filepath, 'w') as f:
        f.write('\n'.join(lines))

    shutil.rmtree(tmp_folder)
    return tiles

def get_cached_coverage_tiles(coverage_filepath):
    lines = []
    with open(coverage_filepath) as f:
        lines = f.readlines()
    
    tiles = []
    for line in lines[1:]:
        x, y, z = [int(a) for a in line.split(',')]
        if z != MACROTILE_Z:
            print(feature)
            raise Exception('zooms do not match')

        tiles.append(mercantile.Tile(x=x, y=y, z=z))
    
    return tiles

def create_coverage_pmtiles():
    tile_to_sources = {}
    source_to_metadata = {}
    polygon_filepaths = reversed(sorted(glob('polygon-store/*.gpkg')))
    for polygon_filepath in polygon_filepaths:
        source = polygon_filepath.replace('polygon-store/', '').replace('.gpkg', '')
        print(f'reading {source}...')
        tiles = get_coverage_tiles(source)
        print(f'found {len(tiles)} tiles')
        for tile in tiles:
            if tile not in tile_to_sources:
                tile_to_sources[tile] = set([])
            tile_to_sources[tile].add(source)
        with open(f'../source-catalog/{source}/metadata.json') as f:
            source_to_metadata[source] = json.load(f)
    
    zoom_to_tiles = {}
    zoom_to_tiles[MACROTILE_Z] = set(tile_to_sources.keys())
    
    for parent_z in range(MACROTILE_Z - 1, 6, -1):
        print(f'getting zoom {parent_z} parent tiles...')
        zoom_to_tiles[parent_z] = set([])
        for tile in zoom_to_tiles[parent_z + 1]:
            parent_tile = mercantile.parent(tile, zoom=parent_z)
            zoom_to_tiles[parent_z].add(parent_tile)
            if parent_tile not in tile_to_sources:
                tile_to_sources[parent_tile] = set([])
            tile_to_sources[parent_tile] |= tile_to_sources[tile]
        print(f'found {len(zoom_to_tiles[parent_z])} parents')
    
    for z in range(6, 0, -1):
        children = mercantile.children(mercantile.Tile(x=0, y=0, z=0), zoom=z)
        zoom_to_tiles[z] = set(children)
        for child in children:
            tile_to_sources[child] = set(['zzbluemarble'])
    tile_to_sources[mercantile.Tile(x=0, y=0, z=0)] = set(['zzbluemarble'])
    zoom_to_tiles[0] = set([mercantile.Tile(x=0, y=0, z=0)])

    out_filepath = 'meta-store/coverage-index.pmtiles'
    tile_ids = []
    for zoom in zoom_to_tiles.keys():
        print(f'getting tile ids for zoom {zoom}')
        tile_ids.extend([zxy_to_tileid(tile.z, tile.x, tile.y) for tile in zoom_to_tiles[zoom]])
    tile_ids.sort()

    print('writing pmtiles file...')
    with open(out_filepath, 'wb') as f:
        writer = Writer(f)
        for i, tile_id in enumerate(tile_ids):
            if i % 10_000 == 0:
                print(f'{i:_} / {len(tile_ids):_}')
            # print(tile_id)
            z, x, y = tileid_to_zxy(tile_id)
            sources = list(tile_to_sources[mercantile.Tile(x=x, y=y, z=z)])
            sources.sort(key=lambda source: source_to_metadata[source]['resolution'])
            data = {}
            for source in sources:
                data[source] = source_to_metadata[source]
            writer.write_tile(tile_id, json.dumps(data).encode('utf-8'))
            
        writer.finalize(
            {
                'tile_type': TileType.UNKNOWN, 
                'tile_compression': Compression.NONE,
                'min_zoom': MACROTILE_Z,
                'max_zoom': MACROTILE_Z,
                'min_lon_e7': 0,
                'min_lat_e7': 0,
                'max_lon_e7': 0,
                'max_lat_e7': 0,
                'center_zoom': 12,
                'center_lon_e7': 0,
                'center_lat_e7': 0,
            },
            {
                'attribution': '<a href="https://mapterhorn.com/attribution">© Mapterhorn</a>'
            },
        )
            
if __name__ == '__main__': 
    create_coverage_pmtiles()
