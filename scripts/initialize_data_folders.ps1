$dataDir = Join-Path $PSScriptRoot "..\data"

foreach ($folder in @("raw", "bronze", "silver", "gold")) {
    $target = Join-Path $dataDir $folder
    New-Item -Path $target -ItemType Directory -Force | Out-Null
    New-Item -Path (Join-Path $target ".gitkeep") -ItemType File -Force | Out-Null
}

Write-Host "Da tao cac thu muc data va file .gitkeep."
