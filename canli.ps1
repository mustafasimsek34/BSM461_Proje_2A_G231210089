param(
    [Parameter(Mandatory, Position = 0)]
    [ValidateSet('hazirla', 'akis', 'uret', 'tablo')]
    [string] $Islem,

    [ValidateRange(1, 2147483647)]
    [int] $Hiz = 50,

    [ValidateRange(0, 2147483647)]
    [int] $Sure = 0
)

$ErrorActionPreference = 'Stop'
$composeArgs = @('compose', '--project-directory', $PSScriptRoot,
    '-f', (Join-Path $PSScriptRoot 'docker-compose.yml'))

$ortamDosyasi = Join-Path $PSScriptRoot '.env'
if (Test-Path -LiteralPath $ortamDosyasi -PathType Leaf) {
    $composeArgs += @('--env-file', $ortamDosyasi)
}

$composeArgs += @('--env-file', (Join-Path $PSScriptRoot '.env.canli.ornek'))
$canliOrtamDosyasi = Join-Path $PSScriptRoot '.env.canli'
if (Test-Path -LiteralPath $canliOrtamDosyasi -PathType Leaf) {
    $composeArgs += @('--env-file', $canliOrtamDosyasi)
}
$composeArgs += @('--profile', 'servis')

function Invoke-Compose {
    & docker @composeArgs @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose hata koduyla durdu ($LASTEXITCODE)."
    }
}

if ($Islem -in 'hazirla', 'uret') {
    $ayarlar = (Invoke-Compose config --format json) -join "`n" | ConvertFrom-Json
    $konu = $ayarlar.services.'satis-akis'.environment.SATIS_KONU
}

switch ($Islem) {
    'hazirla' {
        Invoke-Compose up -d --build --wait kafka s3 spark araclar mongo satis-pano
        Invoke-Compose run --rm --no-deps s3-kur
        Invoke-Compose exec -T araclar python araclar/uretici.py --grup G231210089 --sablon satis --boyutlar
        Invoke-Compose exec -T -w /kit/araclar araclar python -c 'import sys; from ortak import satis_konusu; satis_konusu(sys.argv[1])' $konu
        Write-Host "Canli demo hazir. Kafka konusu: $konu"
    }
    'akis' {
        Invoke-Compose up --no-deps --build --exit-code-from satis-akis satis-akis
    }
    'uret' {
        Invoke-Compose exec araclar python -u araclar/uretici.py --grup G231210089 --sablon satis --konu $konu --hiz $Hiz --sure $Sure
    }
    'tablo' {
        Invoke-Compose exec satis-pano python -u araclar/canli_tablolar.py
    }
}
