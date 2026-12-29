COPC Converter __VERSION__ for Windows (64-bit)

Turns LAS and LAZ point clouds into Cloud Optimized Point Clouds (.copc.laz), and can clip them to an AOI
(Shapefile, GeoPackage, KML, KMZ, GeoJSON, DXF and others).

Start it from the Start menu. Files and folders can also be dropped on its desktop icon or its window.
The app opens in a Microsoft Edge or Google Chrome app window; closing that window stops it.
It only reads your point clouds: every output is a new file.

In this folder
  COPC Converter.exe   starts the app
  app\                 the app
  python\              Python __PYTHON__ with copclib, laspy, PDAL and GDAL, used by this app only
  licenses\            the licences of the components in python\, and where each one comes from
  LICENSE              GPL-3.0 licence for COPC Converter
  THIRD_PARTY_NOTICES.md  notices for embedded fonts and runtime dependencies

Settings are kept in %APPDATA%\COPC Converter. To remove the app, use Settings > Apps in Windows.
