param([switch]$Install)

$ErrorActionPreference = 'Stop'
$localFrontend = Join-Path $PSScriptRoot '../../frontend'
$siblingFrontend = Join-Path $PSScriptRoot '../../../Migratix_Frontend'
$frontend = if (Test-Path (Join-Path $localFrontend 'package.json')) {
    $localFrontend
} else {
    $siblingFrontend
}
if (-not (Test-Path (Join-Path $frontend 'package.json'))) {
    throw 'Clone Migratix_Frontend beside Migratix_Backend, or place the frontend in the backend checkout.'
}
$nodeVersion = & node --version
if ($LASTEXITCODE -ne 0 -or $nodeVersion -notmatch '^v24\.') {
    throw 'Use Node.js 24 on Windows.'
}

# Keep the built frontend and its proxy pointed at the local demo API.
$env:VITE_API_BASE_URL = 'http://127.0.0.1:5173'
$env:ETL_DEV_API_TARGET = 'http://127.0.0.1:8000'
if ($Install) {
    & npm.cmd --prefix $frontend ci
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
& npm.cmd --prefix $frontend run build
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& npm.cmd --prefix $frontend run preview -- --host 127.0.0.1 --port 5173 --strictPort
exit $LASTEXITCODE
