$ErrorActionPreference = "Stop"
$kimlik = "$(Get-Date -Format 'yyyyMMdd-HHmmss')-$([guid]::NewGuid().ToString('N').Substring(0, 6))"
$yol = "s3a://tablolar/atomiklik-deneyi/$kimlik"
$kanit = "kanit/delta-$kimlik.log"
$kanitYolu = Join-Path $PWD $kanit
$utf8 = New-Object System.Text.UTF8Encoding $false
$dizin = "kanit"
if (-not (Test-Path -LiteralPath $dizin)) { New-Item -ItemType Directory -Path $dizin | Out-Null }

function Yaz-Kanit {
    process {
        "$_"
        [IO.File]::AppendAllText($kanitYolu, "$_`n", $utf8)
    }
}

foreach ($adim in @("kur", "kes", "dogrula")) {
    "$adim $yol $(Get-Date -Format o)" | Yaz-Kanit
    try {
        $ErrorActionPreference = "Continue"
        docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' is/delta_deneyi.py $adim $yol 2>&1 |
            Yaz-Kanit
        $kod = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = "Stop"
    }
    $beklenen = if ($adim -eq "kes") { 91 } else { 0 }
    "kod $kod, beklenen $beklenen" | Yaz-Kanit
    if ($kod -ne $beklenen) { throw "Delta $adim adımında beklenmeyen çıkış $kod" }
}
