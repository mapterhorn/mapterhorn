# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "imagecodecs>=2023.3.16",
#   "mercantile>=1.2.1",
#   "numpy>=1.24.4",
#   "pillow>=10.4.0",
#   "pmtiles>=3.4.1",
#   "rasterio>=1.3.11",
#   "scipy>=1.10.1",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# gdal = "==3.13.3"
# tifffile = "*"
# ///

import time
from multiprocessing import Process, Pool
import os
from glob import glob

import aggregation_run
import downsampling_run
import mix_run

NUM_WORKERS = int(os.environ.get('MAPTERHORN_NUM_WORKERS', 32))

def work_on_task(response_filepath):
    filepath = None
    with open(response_filepath) as f:
        lines = f.readlines()
        assert len(lines) == 1
        filepath = lines[0].strip()
    
        if filepath.endswith('-aggregation.csv'):
            aggregation_run.run(filepath)
        elif filepath.endswith('-downsampling.csv'):
            downsampling_run.downsample_single(filepath)
        elif filepath.endswith('-mix'):
            mix_run.process(filepath)
        else:
            print(f'unknown task {filepath}')
            raise Exception()

    os.remove(response_filepath)

def worker(worker_id):
    print(f'starting worker {worker_id}...')

    host_name = os.uname().nodename
    request_filepath = f'task-store/{host_name}-{worker_id}.request'
    response_filepath = request_filepath.replace('.request', '.response')

    if os.path.isfile(response_filepath):
        work_on_task(response_filepath)

    while True:
        print(f'worker {worker_id} writing request...')
        with open(request_filepath, 'w') as f:
            f.write('')
        while not os.path.isfile(response_filepath):
            time.sleep(1)
        work_on_task(response_filepath)
        
def run_pool():
    print('starting pool...')
    processes = [Process(target=worker, args=(worker_id,)) for worker_id in range(NUM_WORKERS)]
    backoff = [1.0] * NUM_WORKERS
    for p in processes:
        p.start()
    
    while True:
        for i, p in enumerate(processes):
            if not p.is_alive():
                p.join()
                if p.exitcode == 0:
                    backoff[i] = 1.0
                else:
                    backoff[i] = min(2 * backoff[i], 60.0)
                print(f'process {i} is not alive anymore, sleeping {backoff[i]} seconds...')
                time.sleep(backoff[i])
                processes[i] = Process(target=worker, args=(i,))
                processes[i].start()
        time.sleep(1)

    print('all processes are terminated.')

if __name__ == '__main__':
    run_pool()