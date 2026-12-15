# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "imagecodecs>=2023.3.16",
#   "mercantile>=1.2.1",
#   "numpy>=1.24.4",
#   "pillow>=10.4.0",
#   "pmtiles>=3.4.1",
#   "rasterio>=1.3.11",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
import os
import time

from pmtiles.tile import zxy_to_tileid

import downsampling_run
import mix_run

MAPTERHORN_HOST_PRIORITY = 'hophop,mini,l81,l48,pizza1,pizza2'

def sort_task_requests(task_requests):
    host_to_priority = {}
    for i, host in enumerate(MAPTERHORN_HOST_PRIORITY.split(',')):
        host_to_priority[host] = i
    task_tuples = []
    for task_request in task_requests:
        host, worker_id = task_request.replace('task-store/', '').replace('.request', '').split('-')
        worker_id = int(worker_id)
        priority = host_to_priority.get(host, 1_000)
        task_tuples.append((priority, worker_id, task_request))
    task_tuples.sort()
    return [task_tuple[2] for task_tuple in task_tuples]

def distribute_tasks(item_filepaths):
    print('start distributing tasks...')
    item_index = 0

    already_distributed = set([])
    response_filepaths = glob('task-store/*.response')
    for response_filepath in response_filepaths:
        with open(response_filepath) as f:
            lines = f.readlines()
            assert len(lines) == 1
            already_distributed.add(lines[0].strip())

    remaining_item_filepaths = []
    for item_filepath in item_filepaths:
        if item_filepath not in already_distributed:
            remaining_item_filepaths.append(item_filepath)

    while item_index < len(remaining_item_filepaths):
        print(f'{item_index} tasks of {len(remaining_item_filepaths)} distributed')
        task_requests = glob('task-store/*-*.request')
        print(f'received {len(task_requests)} requests')
        task_requests = sort_task_requests(task_requests)
        for task_request in task_requests:
            task_response = task_request.replace('.request', '.response')
            with open(f'{task_response}.tmp', 'w') as f:
                f.write(remaining_item_filepaths[item_index])
            print(task_response)
            os.replace(f'{task_response}.tmp', task_response)
            os.remove(task_request)
            item_index += 1
            if item_index == len(remaining_item_filepaths):
                break
        print()
        time.sleep(1)
    
    print('all task are distributed')

def sort_aggregation_items_by_hilbert(filepaths):
    sorting_z = 31
    filepath_tuples = []
    for filepath in filepaths:
        filename = filepath.split('/')[-1]
        z, x, y, child_z = [int(a) for a in filename.replace('-aggregation.csv', '').split('-')]
        sorting_x = x * 2 ** (sorting_z - z)
        sorting_y = y * 2 ** (sorting_z - z)
        sorting_tileid = zxy_to_tileid(sorting_z, sorting_x, sorting_y)
        filepath_tuples.append((sorting_tileid, filepath))
    filepath_tuples.sort()
    return [filepath_tuple[1] for filepath_tuple in filepath_tuples]

def manage_aggregation():
    print('manage aggregation...')

    aggregation_ids = [folder.split('/')[-1] for folder in sorted(glob('aggregation-store/*'))]
    aggregation_id = aggregation_ids[-1]

    item_filepaths = [filepath.replace('.todo', '') for filepath in glob(f'aggregation-store/{aggregation_id}/*-aggregation.csv.todo')]
    
    item_filepaths = sort_aggregation_items_by_hilbert(item_filepaths)

    if len(item_filepaths) == 0:
        print('nothing to do.')
        return
    else:
        print(f'start distributing {len(item_filepaths)} aggregation items...')


    distribute_tasks(item_filepaths)

    while True:
        all_done = True
        for item_filepath in reversed(item_filepaths):
            if not os.path.isfile(f'{item_filepath}.done'):
                print('not done yet...')
                all_done = False
                break
        if all_done:
            break
        time.sleep(3)
                                     
    
    print('aggregation done.')


def manage_downsampling():

    print('manage downsampling...')

    child_zoom_to_filepaths = downsampling_run.get_child_zoom_to_filepaths()
    child_zooms = list(reversed(sorted(list(child_zoom_to_filepaths.keys()))))
    for child_zoom in child_zooms:
        print(f'child_zoom = {child_zoom}')
        distribute_tasks(child_zoom_to_filepaths[child_zoom])

        while True:
            all_done = True
            for item_filepath in reversed(child_zoom_to_filepaths[child_zoom]):
                if not os.path.isfile(f'{item_filepath}.done'):
                    print('not done yet...')
                    all_done = False
                    break
            if all_done:
                break
            time.sleep(3)
                                        
        print('downsampling done.')

def manage_mix():

    print('manage mix...')

    aggregation_id = sorted(list(glob('aggregation-store/*')))[-1].split('/')[-1]
    basenames = mix_run.get_basenames(aggregation_id)

    item_filepaths = [f'aggregation-store/{aggregation_id}/{basename}-mix' for basename in basenames]

    if len(item_filepaths) == 0:
        print('nothing to do.')
        return

    distribute_tasks(item_filepaths)

    while True:
        all_done = True
        for item_filepath in item_filepaths:
            if not os.path.isfile(f'{item_filepath}.done'):
                print('not done yet...')
                all_done = False
                break
        if all_done:
            break
        time.sleep(3)
    
if __name__ == '__main__':
    manage_aggregation()
    manage_downsampling()
    manage_mix()
