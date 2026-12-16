Download https://download.mapterhorn.com/sources/glo30.tar to `./tar-store/glo30.tar`

Extract source glo30 with:

```bash
pixi run --script source_extract_tarball.py glo30
```

Add overviews to GeoTiffs with:

```bash
pixi run --script source_to_cog_with_overviews.py glo30
```

Create task list with:

```bash
pixi run --script create_tasks.py
```

Create vrt with:

```bash
pixi run --script create_vrt.py
```

Create the hillshading tiles with:

```bash
pixi run --script create_hillshade.py
```

Bundle tiles into PMTiles archive `hillshade.pmtiles` with:

```bash
pixi run --script create_pmtiles.py
```
