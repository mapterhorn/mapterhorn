# /// script
# requires-python = ">=3.13"
# dependencies = [
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# gdal = "==3.13.3"
# ///

import sys
import os
from multiprocessing import Pool
import shutil
import subprocess
from glob import glob

NUM_WORKERS = int(os.environ.get('MAPTERHORN_NUM_WORKERS', 32))

def run_command(command):
    p = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = p.communicate()
    result = stdout.decode(), stderr.decode()
    return result

def polygonize_tif(source, filename):
    mask_filepath = f'polygon-store/{source}/{filename}'
    command = f'GDAL_CACHEMAX=1024 gdal_calc.py -A source-store/{source}/{filename} '
    command += f' --outfile={mask_filepath} '
    command += '--co COMPRESS=DEFLATE --co TILED=YES '
    command += '--co BLOCKXSIZE=512 --co BLOCKYSIZE=512 --co SPARSE_OK=TRUE '
    command += '--A_band=4 --calc="(A==255)*1"  --NoDataValue=0 --type=Byte --overwrite '
    # command += '--A_band=4 --calc="1"  --NoDataValue=0 --type=Byte --overwrite '
    run_command(command)
    run_command(f'GDAL_CACHEMAX=1024 gdal_polygonize.py {mask_filepath} -b 1 -f "GPKG" polygon-store/{source}/{filename}.gpkg -overwrite')
    os.remove(mask_filepath)

def get_filenames(source):
    lines = None
    with open(f'source-store/{source}/bounds.csv') as f:
        lines = f.readlines()
    lines = [l.strip() for l in lines[1:]]
    filenames = [line.split(',')[0] for line in lines]
    return filenames

def polygonize_source(source):
    filenames = get_filenames(source)
    os.makedirs(f'polygon-store/{source}/', exist_ok=True)
    argument_tuples = []
    for filename in filenames:
        argument_tuples.append((source, filename))
    with Pool(NUM_WORKERS) as pool:
        pool.starmap(polygonize_tif, argument_tuples, chunksize=1)

def merge_two(in_filepath_a, in_filepath_b, out_filepath):
    if os.path.isfile(out_filepath):
        os.remove(out_filepath)
    command = f'ogr2ogr -f GPKG {out_filepath} {in_filepath_a} -nln out'
    # command = f'ogr2ogr -f GPKG -t_srs EPSG:3857 {out_filepath} {in_filepath_a} -nln out'

    run_command(command)

    command = f'ogr2ogr -f GPKG -append {out_filepath} {in_filepath_b} -nln out'
    # command = f'ogr2ogr -f GPKG -append -t_srs EPSG:3857 {out_filepath} {in_filepath_b} -nln out'

    run_command(command)

def union_single(in_filepath, out_filepath):
    if os.path.isfile(out_filepath):
        os.remove(out_filepath)
    command = f'ogr2ogr -f GPKG {out_filepath} {in_filepath} -nln union -dialect sqlite -sql "SELECT ST_Union(ST_MakeValid(geom)) AS geom FROM out"'
    run_command(command)

def merge_iteration(in_folder, out_folder):
    filepaths = glob(f'{in_folder}/*.gpkg')
    filepaths.sort()

    print(f'merge {len(filepaths)} files...')

    argument_tuples = []
    for i in range(0, len(filepaths) - 1, 2):
        in_filepath_a = filepaths[i]
        in_filepath_b = filepaths[i + 1]
        out_filepath = f'{out_folder}/{i}.gpkg'
        argument_tuples.append((in_filepath_a, in_filepath_b, out_filepath))

    if len(filepaths) % 2 == 1:
        in_filepath_a = filepaths[-1]
        in_filepath_b = filepaths[-1]
        out_filepath = f'{out_folder}/{i + 1}.gpkg'
        argument_tuples.append((in_filepath_a, in_filepath_b, out_filepath))

    with Pool(NUM_WORKERS) as pool:
        pool.starmap(merge_two, argument_tuples, chunksize=1)

def union_iteration(merged_folder, union_folder):
    merged_filepaths = glob(f'{merged_folder}/*.gpkg')
    merged_filepaths.sort()

    print(f'union {len(merged_filepaths)} files...')

    argument_tuples = []
    for merged_filepath in merged_filepaths:
        filename = merged_filepath.split('/')[-1]
        in_filepath = merged_filepath
        out_filepath = f'{union_folder}/{filename}'
        argument_tuples.append((in_filepath, out_filepath))
    
    with Pool() as pool:
        pool.starmap(union_single, argument_tuples, chunksize=1)
    
    return len(merged_filepaths)
        
def start_merge_and_union(source):
    print('start merge and union...')

    iteration = 0
    in_folder = f'polygon-store/{source}'
    union_folder = None

    while True:
        print(f'iteration {iteration}')

        merged_folder = f'polygon-store/{source}/merged-{iteration}'
        os.makedirs(merged_folder, exist_ok=True)
        merge_iteration(in_folder, merged_folder)
        
        if in_folder.startswith(f'polygon-store/{source}/union-'):
            shutil.rmtree(in_folder)

        union_folder = f'polygon-store/{source}/union-{iteration}'
        os.makedirs(union_folder, exist_ok=True)
        num_files = union_iteration(merged_folder, union_folder)

        if num_files == 1:
            break
        
        iteration += 1
        in_folder = union_folder
        shutil.rmtree(merged_folder)
    
    os.rename(f'{union_folder}/0.gpkg', f'polygon-store/{source}.gpkg')
    shutil.rmtree(f'polygon-store/{source}')

def main():
    source = None
    processes = None
    if len(sys.argv) == 2:
        source = sys.argv[1]
        print(f'polygonizing {source}...')
    else:
        print('Not enough arguments. Usage: source_polygonize.py {{source}}')
        exit()

    polygonize_source(source)
    start_merge_and_union(source)
    print('done.')


if __name__ == '__main__':
    main()