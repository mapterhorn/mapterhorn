# /// script
# requires-python = ">=3.13"
# dependencies = [
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob

def get_dirty_basenames(aggregation_id, minzoom, maxzoom):
    filepaths = glob(f'aggregation-store/{aggregation_id}/*-aggregation.csv.todo')
    filepaths += glob(f'aggregation-store/{aggregation_id}/*-aggregation.csv.done')
    filepaths += glob(f'aggregation-store/{aggregation_id}/*-downsampling.csv.todo')
    filepaths += glob(f'aggregation-store/{aggregation_id}/*-downsampling.csv.done')
    filepaths.sort()
    dirty_basenames = []
    for filepath in filepaths:
        basename = filepath.split('/')[-1]
        basename = basename.replace('-aggregation.csv.todo', '')
        basename = basename.replace('-aggregation.csv.done', '')
        basename = basename.replace('-downsampling.csv.todo', '')
        basename = basename.replace('-downsampling.csv.done', '')
        z, x, y, child_z = [int(a) for a in basename.split('-')]
        if minzoom <= child_z <= maxzoom:
            dirty_basenames.append(basename)
    return dirty_basenames

def main():
    aggregation_id = sorted(list(glob('aggregation-store/*')))[-1].split('/')[-1]
    basenames = get_dirty_basenames(aggregation_id, 0, 6)
    for basename in basenames:
        filepath = f'aggregation-store/{aggregation_id}/{basename}-mix.todo'
        with open(filepath, 'w') as f:
            f.write('')
    print(f'wrote {len(basenames)} items.')

if __name__ == '__main__':
    main()
