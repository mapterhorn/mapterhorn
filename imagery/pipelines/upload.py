# /// script
# requires-python = ">=3.13"
# dependencies = [
#   "requests>=2.32.4",
# ]
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
#
# [tool.pixi.dependencies]
# awscli = "*"
# ///

import json
import subprocess

import requests


def run_command(command):
    p = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = p.communicate()
    return stdout.decode(), stderr.decode()

def upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint):
    '''
    Requires the following env variables:
    $ export AWS_ACCESS_KEY_ID=MY_KEY
    $ export AWS_SECRET_ACCESS_KEY=MY_SECRET
    '''
    command = f'aws s3 cp {directory}/{filename} s3://{bucket}/{key} --region {region} --endpoint "{endpoint}"'
    print(command)
    _, err = run_command(command)
    if err != '':
        print('err:', err)
        raise Exception(err)

def handle_pmtiles(bucket, region, endpoint):
    r = requests.get('https://download.mapterhorn.com/imagery/download_urls.json')
    if r.status_code != 200:
        raise Exception('Error: could not get online download_urls.json')
    
    online_download_urls = json.loads(r.text)
    online_items = {}
    for item in online_download_urls['items']:
        online_items[item['name']] = item
    
    download_urls = None
    with open('meta-store/download_urls.json') as f:
        download_urls = json.load(f)

    for item in download_urls['items']:
        if item['name'] in online_items and online_items[item['name']]['md5sum'] == item['md5sum']:
            continue
        print(item['name'])

        filename = item['name']
        directory = 'bundle-store'
        key = filename
        upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)

def handle_tarballs(bucket, region, endpoint):

    r = requests.get('https://download.mapterhorn.com/imagery/attribution.json')
    if r.status_code != 200:
        raise Exception('Error: could not get online attribution.json')

    online_attribution = json.loads(r.text)
    online_source_md5sums = {}
    for item in online_attribution:
        online_source_md5sums[item['source']] = item['tarball_md5sum']

    attribution = None
    with open('meta-store/attribution.json') as f:
        attribution = json.load(f)
    
    for item in attribution:
        if item['source'] in online_source_md5sums and online_source_md5sums[item['source']] == item['tarball_md5sum']:
            continue
        print(item['source'])
        
        filename = f'{item["source"]}.tar'
        directory = 'tar-store'
        key = f'sources/{filename}'
        upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)
    
if __name__ == '__main__':

    bucket = 'mapterhorn'
    region = 'auto'
    endpoint = 'https://5521f1c60beed398e82b05eabc341142.r2.cloudflarestorage.com/'
    
    # directory = 'bundle-store'
    # for filename in [
    #     'planet.pmtiles',
    #     '7-66-44.pmtiles',
    #     '7-66-45.pmtiles',
    #     '7-67-44.pmtiles',
    #     '7-67-45.pmtiles',
    # ]:
    #     key = f'imagery/{filename}'
    #     upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)

    # handle_pmtiles(bucket, region, endpoint)

    # directory = 'tar-store'
    # for filename in [
    #     # 'swissimage.tar',
    #     # 'sentinel2.tar',
    #     # 'zzbluemarble.tar',
    #     'glo30.tar',
    # ]:
    #     key = f'imagery/sources/{filename}'
    #     upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)

    # handle_tarballs(bucket, region, endpoint)

    directory = 'meta-store'

    # filename = 'attribution.json'
    # key = f'imagery/{filename}'
    # upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)

    # filename = 'download_urls.json'
    # key = f'imagery/{filename}'
    # upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)

    # filename = 'coverage.pmtiles'
    # key = f'imagery/{filename}'
    # upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)

    filename = 'coverage-index.pmtiles'
    key = f'imagery/{filename}'
    upload_local_resource_to_s3(directory, filename, bucket, key, region, endpoint)


