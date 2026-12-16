# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "mercantile>=1.2.1",
#   "python-ulid>=1.1.0",
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
import os

import mercantile
from ulid import ULID
from rasterio.warp import transform_bounds

NUM_OVERVIEWS = 5
MACROTILE_Z = 12
X_MIN_3857, _, X_MAX_3857, __ = transform_bounds('EPSG:4326', 'EPSG:3857', -180, 0, 180, 0)


def get_mercator_resolutions(minzoom, maxzoom):
    resolutions = []
    for z in range(minzoom, maxzoom + 1):
        tile = mercantile.Tile(x=0, y=0, z=z)
        bounds = mercantile.xy_bounds(tile)
        resolutions.append((bounds.right - bounds.left) / 512)
    return resolutions

def bounds_intersect_no_anitmeridian_crossing(a, b):
    left_a, bottom_a, right_a, top_a = a
    left_b, bottom_b, right_b, top_b = b
    dont_intersect = False
    dont_intersect |= right_a <= left_b
    dont_intersect |= right_b <= left_a
    dont_intersect |= top_a <= bottom_b
    dont_intersect |= top_b <= bottom_a
    return not dont_intersect

def split_at_antimeridian(bbox):
    left, bottom, right, top = bbox
    if left < right:
        return [bbox]
    bbox_1 = (left, bottom, X_MAX_3857, top)
    bbox_2 = (X_MIN_3857, bottom, right, top)
    return [bbox_1, bbox_2]

def bounds_intersect(a, b):
    for aa in split_at_antimeridian(a):
        for bb in split_at_antimeridian(b):
            if bounds_intersect_no_anitmeridian_crossing(aa, bb):
                return True
    return False

def get_intersecting_tiles_dfs(bounds, tile, zoom):
    tile_bounds = mercantile.xy_bounds(tile)
    if not bounds_intersect(bounds, tile_bounds):
        return []
    if tile.z == zoom:
        return [tile]
    result = []
    for child in mercantile.children(tile, zoom=tile.z + 1):
        result += get_intersecting_tiles_dfs(bounds, child, zoom)
    return result

def get_macrotile_map_and_bounds():
    macrotile_map = {}
    filepaths = sorted(glob('source-store/*/bounds.csv'))
    mercator_resolutions = get_mercator_resolutions(0, 32)
    all_bounds = {}
    for filepath in filepaths:
        print(f'reading {filepath}...')
        source = filepath.split('/')[1]
        with open(filepath) as f:
            f.readline() # skip header
            line = f.readline().strip()
            while line != '':
                filename, left, bottom, right, top, width, height = line.split(',')
                width, height = [int(a) for a in [width, height]]
                left, bottom, right, top = [float(a) for a in [left, bottom, right, top]]

                bounds = (left, bottom, right, top)
                all_bounds[(source, filename)] = bounds

                tiles = get_intersecting_tiles_dfs(bounds, mercantile.Tile(x=0, y=0, z=0), MACROTILE_Z)
                
                maxzoom = get_smallest_overzoom(left, bottom, right, top, width, height, mercator_resolutions)
                
                # # Use at least a maxzoom of 12 (MACROTILE_Z).
                # # Note that glo30 does not everywhere give a maxzoom of 12. Examples:
                # # S79 native maxzoom 9
                # # N66 native maxzoom 10
                # # N50 native maxzoom 11
                # # N49 native maxzoom 12 (group has only ~30 percent of total macrotiles)
                # # Use gdal warp with cubicspline when maxzoom is 12
                maxzoom = max(maxzoom, MACROTILE_Z)

                for tile in tiles:
                    if (tile.x, tile.y) not in macrotile_map:
                        macrotile_map[(tile.x, tile.y)] = {'sources': {}}
                    if source not in macrotile_map[(tile.x, tile.y)]['sources']:
                        macrotile_map[(tile.x, tile.y)]['sources'][source] = []
                    macrotile_map[(tile.x, tile.y)]['sources'][source].append({
                        'filename': filename,
                        'maxzoom': maxzoom,
                    })
                line = f.readline().strip()

    return macrotile_map, all_bounds

def get_smallest_overzoom(left, bottom, right, top, width, height, mercator_resolutions):
    horizontal_resolution = (right - left) / width if left < right else (left - right) / width
    vertical_resolution = (top - bottom) / height

    for z in range(len(mercator_resolutions)):
        if mercator_resolutions[z] < horizontal_resolution and mercator_resolutions[z] < vertical_resolution:
            return z
    raise ValueError(f'No overzoom found. (left, bottom, right, top, width, height) = {(left, bottom, right, top, width, height)}')

def add_group_ids(macrotile_map):
    for tile_tuple in macrotile_map:
        group_id_parts = set({})
        for source in macrotile_map[tile_tuple]['sources']:
            for source_item in macrotile_map[tile_tuple]['sources'][source]:
                group_id_parts.add((source, source_item['maxzoom']))
        group_id = tuple(sorted(list(group_id_parts)))
        macrotile_map[tile_tuple]['group_id'] = group_id

def get_aggregation_tiles_dfs(candidate, macrotile_map):
    if candidate.z == MACROTILE_Z:
        return [candidate]
    macrotiles = list(mercantile.children(candidate, zoom=MACROTILE_Z))
    group_ids = set({})
    for macrotile in macrotiles:
        tile_tuple = (macrotile.x, macrotile.y)
        if tile_tuple in macrotile_map:
            group_ids.add(macrotile_map[tile_tuple]['group_id'])
    if len(group_ids) == 0:
        return []
    if len(group_ids) == 1:
        group_id = list(group_ids)[0]
        maxzoom = 0
        for part in group_id:
            maxzoom = max(maxzoom, part[1])
        if candidate.z >= maxzoom - NUM_OVERVIEWS:
            return [candidate]
    result = []
    for child in mercantile.children(candidate, zoom=candidate.z + 1):
        result += get_aggregation_tiles_dfs(child, macrotile_map)
    return result

def get_aggregation_tiles(macrotile_map):
    candidates = set({})
    for tile_tuple in macrotile_map.keys():
        candidates.add(mercantile.parent(mercantile.Tile(x=tile_tuple[0], y=tile_tuple[1], z=MACROTILE_Z), zoom=MACROTILE_Z - NUM_OVERVIEWS))
    aggregation_tiles = []
    for candidate in candidates:
        aggregation_tiles += get_aggregation_tiles_dfs(candidate, macrotile_map)
    return aggregation_tiles

def get_lines(line_tuples):
    lines = ['source,filename,maxzoom\n']
    line_tuples = sorted(list(line_tuples))
    for line_tuple in line_tuples:
        lines.append(f'{",".join(line_tuple)}\n')
    return lines

def write_aggregation_items(macrotile_map, aggregation_tiles, all_bounds, aggregation_id):
    folder = f'aggregation-store/{aggregation_id}'
    os.makedirs(folder, exist_ok=True)
    for aggregation_tile in aggregation_tiles:
        macrotiles = list(mercantile.children(aggregation_tile, zoom=MACROTILE_Z))
        
        line_tuples = set({})
        child_z = 0
        for macrotile in macrotiles:
            tile_tuple = (macrotile.x, macrotile.y)
            if tile_tuple not in macrotile_map:
                continue
            for source in macrotile_map[tile_tuple]['sources']:
                for source_item in macrotile_map[tile_tuple]['sources'][source]:
                    line_tuples.add((
                        source, 
                        source_item['filename'], 
                        str(source_item['maxzoom']
                    )))
                    child_z = max(child_z, source_item['maxzoom'])
        if len(line_tuples) == 0:
            continue
        
        if aggregation_tile.z >= child_z - NUM_OVERVIEWS:
            lines = get_lines(line_tuples)
            with open(f'{folder}/{aggregation_tile.z}-{aggregation_tile.x}-{aggregation_tile.y}-{child_z}-aggregation.csv', 'w') as f:
                f.writelines(lines)
        else:
            for sub_aggregation_tile in mercantile.children(aggregation_tile, zoom=child_z - NUM_OVERVIEWS):
                filtered_line_tuples = []
                tile_bounds = mercantile.xy_bounds(sub_aggregation_tile)
                for line_tuple in line_tuples:
                    source, filename, _ = line_tuple
                    if bounds_intersect(tile_bounds, all_bounds[(source, filename)]):
                        filtered_line_tuples.append(line_tuple)

                if len(filtered_line_tuples) == 0:
                    continue
                
                filtered_lines = get_lines(filtered_line_tuples)
                with open(f'{folder}/{sub_aggregation_tile.z}-{sub_aggregation_tile.x}-{sub_aggregation_tile.y}-{child_z}-aggregation.csv', 'w') as f:
                    f.writelines(filtered_lines)

def get_aggregation_item_string(aggregation_id, filename):
    result = ''
    filepath = f'aggregation-store/{aggregation_id}/{filename}'
    if not os.path.isfile(filepath):
        return None
    
    with open(filepath) as f:
        result = ''.join([l.strip() for l in f.readlines()])
    
    return result.strip()

def get_dirty_aggregation_filenames(current_aggregation_id, last_aggregation_id):
    filepaths = sorted(glob(f'aggregation-store/{current_aggregation_id}/*-aggregation.csv'))

    if last_aggregation_id is None:
        return [filepath.split('/')[-1] for filepath in filepaths]

    dirty_filenames = []
    for filepath in filepaths:
        filename = filepath.split('/')[-1]
        current = get_aggregation_item_string(current_aggregation_id, filename)
        last = get_aggregation_item_string(last_aggregation_id, filename)
        if current != last:
            dirty_filenames.append(filename)
    return dirty_filenames

def write_aggregation_todos():
    aggregation_ids = [folder.split('/')[-1] for folder in sorted(glob('aggregation-store/*'))]
    aggregation_id = aggregation_ids[-1]

    dirty_filepaths = None
    if len(aggregation_ids) < 2:
        dirty_filepaths = sorted(glob(f'aggregation-store/{aggregation_id}/*-aggregation.csv'))
    else:
        last_aggregation_id = aggregation_ids[-2]
        dirty_filepaths = [f'aggregation-store/{aggregation_id}/{filename}' for filename in get_dirty_aggregation_filenames(aggregation_id, last_aggregation_id)]
    
    for dirty_filepath in dirty_filepaths:
        with open(f'{dirty_filepath}.todo', 'w') as f:
            f.write('')

def main():

    print('get_macrotile_map...')
    macrotile_map, all_bounds = get_macrotile_map_and_bounds()

    print('add group ids...')
    add_group_ids(macrotile_map)

    print('get aggregation tiles...')
    aggregation_tiles = get_aggregation_tiles(macrotile_map)

    aggregation_id = str(ULID())
    os.makedirs(f'aggregation-store/{aggregation_id}', exist_ok=True)

    print('write aggregation items...')
    write_aggregation_items(macrotile_map, aggregation_tiles, all_bounds, aggregation_id)

    print('write aggregation todos...')
    write_aggregation_todos()


if __name__ == '__main__':
    main()
