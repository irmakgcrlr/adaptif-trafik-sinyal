@echo off
REM OSM haritasini SUMO agina cevirir. Proje klasorunun kokunden calistirin.
netconvert --osm-files sumo/ham_harita/akbelen.osm -o sumo/ag/akbelen.net.xml --geometry.remove --ramps.guess --junctions.join --tls.guess-signals --tls.discard-simple --tls.join --tls.default-type static --remove-edges.isolated --keep-edges.by-vclass passenger --output.street-names --keep-edges.in-geo-boundary 34.594,36.809,34.613,36.823
