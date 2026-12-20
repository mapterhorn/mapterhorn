# Italy HR-DTM-5m LiDAR extract

This opt-in source uses the [v1.3 mosaic and source mask](https://doi.org/10.5281/zenodo.24009736)
by Panza et al. (GEO-CNR), CC BY 4.0. Only NOPRS and DTM 01 PCRFVG
areas are retained. The mask is generalised to 20 m, so provenance is
approximate near edges. The mosaic includes blending and resampling.

Run from `pipelines/` on Linux. For a smoke test, run
`just ../source-catalog/ithrdtm/ sample`. This downloads the 28 MB mask
and reads one 512 x 512 block of the remote COG near Monte Civetta.
The GeoTIFF in `data/ithrdtm/` should have 213164 valid pixels, a 5 m
grid in EPSG:6875 and NoData -9999. The sample never enters aggregation.

For a full extract, prepare the regional Italian sources first, then run
`just ../source-catalog/ithrdtm/`. This downloads the 34 GB national COG
and excludes coverage from every other `it*` source with a local
`bounds.csv` using its matching `polygon-store/<source>.gpkg`. Keep those
coverage files available. Start with an empty `source-store/ithrdtm/`
and rebuild if the regional coverage changes. The national raster itself
stays outside the source store.
