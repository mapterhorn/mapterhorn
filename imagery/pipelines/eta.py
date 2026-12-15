# /// script
# requires-python = ">=3.13"
# dependencies = [
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from glob import glob
from datetime import datetime
import os
import math
import time


def eta(progress, start_time):
    now = datetime.now()
    elapsed = now - start_time
    total_duration = elapsed / progress
    eta = start_time + total_duration
    return eta

def compute(kind):
    print(kind)

    aggregation_id = [folder.split('/')[-1] for folder in sorted(glob('aggregation-store/*'))][-1]
    filepaths = glob(f'aggregation-store/{aggregation_id}/*-{kind}.*')
    
    timestamp_counts = []
    children_total = 0
    children_done = 0
    for filepath in filepaths:
        if not os.path.isfile(filepath):
            continue
        timestamp = os.path.getmtime(filepath)
        filename = filepath.split('/')[-1]
        z, _, __, child_z = [int(a) for a in filename.split('-')[0:4]]
        count = 2 ** (2 * (child_z - z))
        children_total += count
        if filename.endswith('.done'):
            children_done += count
            timestamp_counts.append((timestamp, count))

    if len(timestamp_counts) == 0:
        print('not stared yet...')
        return

    timestamp_counts.sort()

    start_time = datetime.fromtimestamp(timestamp_counts[0][0])
    end_time = datetime.fromtimestamp(timestamp_counts[-1][0])

    filtered_timestamp_counts = [timestamp_count for timestamp_count in timestamp_counts if timestamp_count[0] >= timestamp_counts[-1][0] - 600]
    filtered_children_done = sum([timestamp_count[1] for timestamp_count in filtered_timestamp_counts])
    print(len(filtered_timestamp_counts))

    print(f'children done:  {children_done:_}    ({(children_done / children_total):.1%})')
    print(f'children total: {children_total:_}')
    print(f'rate:           {int(children_done / (timestamp_counts[-1][0] - timestamp_counts[0][0]))} tiles/s')
    print(f'rate 10 min:    {int(filtered_children_done / (filtered_timestamp_counts[-1][0] - filtered_timestamp_counts[0][0]))} tiles/s')
    print(f'start time:     {start_time}')
    print(f'time now:       {datetime.now()}')
    if children_done == children_total:
        print('end time:      ', end_time)
    else:
        print('eta:           ', eta(children_done / children_total, start_time))

def get_duration_text(duration):
    if duration < 5:
        return 'now'
    if duration < 25:
        return f'{int((duration // 5) * 5)} seconds ago'
    if duration < 60:
        return f'{int((duration // 10) * 10)} seconds ago'
    if duration < 2 * 60:
        return '1 minute ago'
    return f'{int(duration // 60)} minutes ago'

def show_last_signal():
    print('last signal')
    filepaths = glob('task-store/*')
    last_task = {}
    for filepath in filepaths:
        host, _ = filepath.replace('task-store/', '').split('-')
        if host not in last_task:
            last_task[host] = 0
        last_task[host] = max(last_task[host], os.path.getmtime(filepath))
    time_tuples = []
    for host in last_task.keys():
        time_tuples.append((last_task[host], host))
    time_tuples.sort()
    toc = time.time()
    for tic, host in time_tuples:
        print(host.ljust(10), get_duration_text(toc - tic))
    
if __name__ == '__main__':
    compute('aggregation.csv')
    print()
    compute('downsampling.csv')
    print()
    compute('mix')
    print()
    show_last_signal()