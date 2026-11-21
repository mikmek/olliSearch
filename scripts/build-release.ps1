param([string]$Release = '')
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $root
# Include the working tree itself; a release must also identify uncommitted prototype sources.
$sources = @(Get-ChildItem -LiteralPath "$root/src","$root/solr","$root/scripts" -File -Recurse) +
  @(Get-Item -LiteralPath "$root/deploy/compose.yaml","$root/deploy/install.sh","$root/deploy/search.conf.example") +
  @(Get-Item -LiteralPath "$root/build.sbt","$root/project/build.properties","$root/project/plugins.sbt")
$sourceLines = $sources | Sort-Object FullName | ForEach-Object {
  (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLower() + '  ' + $_.FullName.Substring($root.Length + 1).Replace('\','/')
}
$hash = [System.Security.Cryptography.SHA256]::Create()
$digest = [BitConverter]::ToString($hash.ComputeHash([Text.Encoding]::UTF8.GetBytes(($sourceLines -join "`n")))).Replace('-','').ToLower()
if (!$Release) { $Release = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ') + '-' + $digest.Substring(0,12) }
if ($Release -notmatch '^[A-Za-z0-9][A-Za-z0-9_.-]+$') { throw 'Invalid release identifier' }
$destination = Join-Path $root "releases/$Release"
if (Test-Path -LiteralPath $destination) { throw 'Release already exists; use a new identifier' }
& sbt "-Dolli.build.version=$Release" test stage Docker/publishLocal
if ($LASTEXITCODE -ne 0) { throw 'Build or tests failed' }
New-Item -ItemType Directory -Path $destination | Out-Null
New-Item -ItemType Directory -Path "$destination/deploy" | Out-Null
Copy-Item -LiteralPath "$root/deploy/compose.yaml","$root/deploy/install.sh","$root/deploy/search.conf.example" -Destination "$destination/deploy"
Copy-Item -LiteralPath "$root/solr" -Destination $destination -Recurse
[IO.File]::WriteAllLines((Join-Path $destination 'SOURCES.sha256'), $sourceLines, [Text.UTF8Encoding]::new($false))
& docker save --output "$destination/olli-search.tar" "olli-search:$Release"
if ($LASTEXITCODE -ne 0) { throw 'Image export failed' }
# Also archive the exact pinned Solr image, so server installation does not depend on a registry.
& docker pull solr:9.9.0
if ($LASTEXITCODE -ne 0) { throw 'Solr image unavailable' }
& docker save --output "$destination/solr.tar" solr:9.9.0
if ($LASTEXITCODE -ne 0) { throw 'Solr image export failed' }
[IO.File]::WriteAllText((Join-Path $destination 'release.txt'), $Release + "`n", [Text.UTF8Encoding]::new($false))
$checksums = Get-ChildItem -LiteralPath $destination -File -Recurse | Where-Object Name -ne 'SHA256SUMS' | Sort-Object FullName | ForEach-Object {
  (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLower() + '  ' + $_.FullName.Substring($destination.Length + 1).Replace('\','/')
}
[IO.File]::WriteAllText((Join-Path $destination 'SHA256SUMS'), ($checksums -join "`n") + "`n", [Text.UTF8Encoding]::new($false))
Write-Host "Built $destination"
