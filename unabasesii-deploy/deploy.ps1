param(
    [Parameter(Mandatory=$true)][string]$BaseDir,
    [Parameter(Mandatory=$true)][string]$RemoteScript,
    [ValidateSet('--deploy','--check','--no-tail')][string]$Mode = '--deploy'
)
$ErrorActionPreference = 'Stop'
try {
    $configPath = Join-Path $BaseDir 'unabasesii-deploy.json'
    $config = Get-Content -LiteralPath $configPath -Raw | ConvertFrom-Json
    if ($config.HostName -notmatch '^[a-zA-Z0-9.-]+$' -or $config.User -notmatch '^[a-zA-Z0-9_-]+$') {
        throw 'HostName o User invalidos en unabasesii-deploy.json.'
    }
    $key = $config.KeyPath
    if (-not [IO.Path]::IsPathRooted($key)) { $key = Join-Path $BaseDir $key }
    if (-not (Test-Path -LiteralPath $key -PathType Leaf)) { throw "No se encontro la clave SSH: $key" }
    $ssh = Join-Path $env:WINDIR 'System32\OpenSSH\ssh.exe'
    if (-not (Test-Path -LiteralPath $ssh)) { throw 'Instale el Cliente OpenSSH de Windows.' }
    $payload = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($config | ConvertTo-Json -Compress)))
    $OutputEncoding = New-Object System.Text.UTF8Encoding($false)
    Write-Host "Conectando a $($config.User)@$($config.HostName)..."
    $sshArgs = @('-T', '-i', $key, '-p', [string]$config.SshPort,
                 '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
                 '-o', 'ConnectTimeout=15', '-o', 'ServerAliveInterval=15',
                 '-o', 'ServerAliveCountMax=3',
                 "$($config.User)@$($config.HostName)")
    $script = Get-Content -LiteralPath $RemoteScript -Raw -Encoding UTF8
    if ($Mode -ne '--check') {
        $localEnv = Join-Path $BaseDir '.env'
        if (-not (Test-Path -LiteralPath $localEnv -PathType Leaf)) {
            throw 'No existe el .env local. No se actualizo el servidor.'
        }
        $content = [IO.File]::ReadAllText($localEnv)
        if ([string]::IsNullOrWhiteSpace($content)) { throw 'El .env local esta vacio. No se actualizo el servidor.' }
        $content64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($content))
        # El archivo privado viaja por stdin cifrado de SSH, nunca como argumento.
        $script = "ENV_CONTENT_B64 = '" + $content64 + "'`n" + $script
        Write-Host 'Se copiara el .env local completo, con respaldo del .env remoto.'
    }
    $script | & $ssh @sshArgs "python3 - $Mode $payload"
    exit $LASTEXITCODE
} catch {
    Write-Host "ERROR: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
