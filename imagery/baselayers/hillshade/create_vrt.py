# /// script
# requires-python = ">=3.11"
# dependencies = []
#
# [tool.pixi.dependencies]
# gdal = ">=3.13"
#
# [tool.pixi.workspace]
# channels = ["conda-forge"]
# ///

from subprocess import Popen, PIPE

def run_command(command):
    p = Popen(command, shell=True, stdout=PIPE, stderr=PIPE)
    stdout, stderr = p.communicate()
    return (stdout.decode(), stderr.decode())

def main():
    command = 'gdalinfo --version'
    out, err = run_command(command)
    print(out)
    print(err)

    command = 'gdalbuildvrt -r bilinear mosaic.vrt source-store/glo30/*.tif'
    out, err = run_command(command)
    print(out)
    print(err)

    command = 'gdalinfo mosaic.vrt'
    out, err = run_command(command)
    print(out)
    print(err)



if __name__ == '__main__':
    main()