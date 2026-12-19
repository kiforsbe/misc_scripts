# Run in PowerShell: & .\Set-DefaultPython313.ps1
# Sets Windows user and machine defaults to an EXISTING Python 3.13 install.
# System changes trigger UAC. Does not install, upgrade, or remove software.
[CmdletBinding()]
param(
    [ValidateSet('Both', 'User', 'Machine')]
    [string]$Scope = 'Both',
    [string]$PythonDirectory = "$env:LOCALAPPDATA\Programs\Python\Python313",
    [string]$BackupDirectory = (Join-Path $PSScriptRoot 'python-default-backups')
)

$ErrorActionPreference = 'Stop'
$PythonDirectory = (Resolve-Path -LiteralPath $PythonDirectory).Path.TrimEnd('\')
$pythonExe = Join-Path $PythonDirectory 'python.exe'
$version = & $pythonExe --version
if ($LASTEXITCODE -ne 0 -or $version -notmatch '^Python 3\.13\.') {
    throw "Expected Python 3.13 at $pythonExe; found '$version'."
}
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)

function Set-PythonDefaults([string]$Target) {
    $oldPath = [Environment]::GetEnvironmentVariable('Path', $Target)
    $variables = @('PY_PYTHON', 'PY_PYTHON3', 'PYTHON_MANAGER_DEFAULT')
    $backup = [ordered]@{
        Timestamp = (Get-Date).ToString('o')
        Scope = $Target
        PythonDirectory = $PythonDirectory
        Path = $oldPath
    }
    foreach ($name in $variables) {
        $backup[$name] = [Environment]::GetEnvironmentVariable($name, $Target)
    }
    New-Item -ItemType Directory -Path $BackupDirectory -Force | Out-Null
    $backupFile = Join-Path $BackupDirectory ("{0}-{1}-{2}.json" -f $Target, (Get-Date -Format 'yyyyMMdd-HHmmss'), [Guid]::NewGuid().ToString('N').Substring(0,8))
    $backup | ConvertTo-Json | Set-Content -LiteralPath $backupFile -Encoding UTF8

    # Move only these two entries to the front; preserve every other PATH entry.
    $front = @($PythonDirectory, (Join-Path $PythonDirectory 'Scripts'))
    $remaining = @($oldPath -split ';' | Where-Object {
        $_ -and ($front -notcontains $_.Trim().TrimEnd('\'))
    })
    [Environment]::SetEnvironmentVariable('Path', (($front + $remaining) -join ';'), $Target)
    foreach ($name in $variables) {
        [Environment]::SetEnvironmentVariable($name, '3.13', $Target)
    }
    $savedPath = [Environment]::GetEnvironmentVariable('Path', $Target)
    if (($savedPath -split ';')[0] -ne $PythonDirectory) { throw "$Target PATH verification failed." }
    foreach ($name in $variables) {
        if ([Environment]::GetEnvironmentVariable($name, $Target) -ne '3.13') {
            throw "$Target verification failed for $name."
        }
    }
    Write-Host "$Target defaults saved. Previous values: $backupFile"
}

if ($Scope -in @('User', 'Both')) { Set-PythonDefaults 'User' }
if ($Scope -in @('Machine', 'Both')) {
    if ($isAdmin) {
        Set-PythonDefaults 'Machine'
    } else {
        # Preserve the original user's install and backup paths across elevation.
        foreach ($value in @($PSCommandPath, $PythonDirectory, $BackupDirectory)) {
            if ($value.Contains('"')) { throw 'A path contains an unsupported double quote.' }
        }
        $arguments = '-NoProfile -ExecutionPolicy Bypass -File "{0}" -Scope Machine -PythonDirectory "{1}" -BackupDirectory "{2}"' -f $PSCommandPath, $PythonDirectory, $BackupDirectory
        $child = Start-Process -FilePath "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe" -ArgumentList $arguments -Verb RunAs -WindowStyle Hidden -Wait -PassThru
        if ($child.ExitCode -ne 0) { throw "System configuration failed (exit $($child.ExitCode)). User settings may already be saved." }
    }
}

# Refresh this script process and notify Explorer. Other existing apps may need a restart.
$env:Path = [Environment]::GetEnvironmentVariable('Path', 'Machine') + ';' + [Environment]::GetEnvironmentVariable('Path', 'User')
foreach ($name in @('PY_PYTHON', 'PY_PYTHON3', 'PYTHON_MANAGER_DEFAULT')) {
    $value = [Environment]::GetEnvironmentVariable($name, 'User')
    if (-not $value) { $value = [Environment]::GetEnvironmentVariable($name, 'Machine') }
    [Environment]::SetEnvironmentVariable($name, $value, 'Process')
}
if (-not ('PythonDefaults.EnvironmentBroadcast' -as [type])) {
    Add-Type @'
using System;
using System.Runtime.InteropServices;
namespace PythonDefaults {
    public static class EnvironmentBroadcast {
        [DllImport("user32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
        public static extern IntPtr SendMessageTimeout(IntPtr hwnd, uint msg, UIntPtr wparam, string lparam, uint flags, uint timeout, out UIntPtr result);
    }
}
'@
}
$broadcastResult = [UIntPtr]::Zero
[void][PythonDefaults.EnvironmentBroadcast]::SendMessageTimeout([IntPtr]0xffff, 0x1a, [UIntPtr]::Zero, 'Environment', 2, 5000, [ref]$broadcastResult)
foreach ($command in @('python', 'py', 'python3')) {
    if (Get-Command $command -ErrorAction SilentlyContinue) {
        $result = & $command -c 'import sys; print(sys.executable); print(sys.version.split()[0]); sys.exit(0 if sys.version_info[:2] == (3, 13) else 1)'
        $code = $LASTEXITCODE
        Write-Host "$command : $($result -join ' | ')"
        if ($code -ne 0) { throw "$command does not select Python 3.13." }
    }
}
Write-Host 'Done. Restart existing terminals and applications to pick up the saved defaults.'
