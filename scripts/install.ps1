# Installs or upgrades the agentbus CLI from its GitHub Release, on Windows, as your own user, in
# Windows PowerShell 5.1 or PowerShell 7:
#
#   irm https://github.com/awojtas/agentbus/releases/latest/download/install.ps1 | iex
#
# AGENTBUS_VERSION picks a release (default: the latest), AGENTBUS_INSTALL_DIR the folder (default:
# %LOCALAPPDATA%\agentbus\bin). AGENTBUS_RELEASES_URL replaces
# https://github.com/awojtas/agentbus/releases, for a mirror or a test.
#
# It runs through iex, in the caller's own session: so the body is a script block, whose variables
# and preferences go when it ends, and it fails with throw, as exit would close their window.
& {
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue' # Windows PowerShell 5.1 downloads slowly with it on
    # Windows PowerShell 5.1 may not offer TLS 1.2 unless asked, and GitHub requires it.
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

    $releases = if ($env:AGENTBUS_RELEASES_URL) { $env:AGENTBUS_RELEASES_URL } else { 'https://github.com/awojtas/agentbus/releases' }
    $dir = if ($env:AGENTBUS_INSTALL_DIR) { $env:AGENTBUS_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'agentbus\bin' }
    $version = $env:AGENTBUS_VERSION
    $base = if (-not $version) { "$releases/latest/download" }
    elseif ($version.StartsWith('v')) { "$releases/download/$version" }
    else { "$releases/download/v$version" }

    # PROCESSOR_ARCHITEW6432 is the machine's architecture when this PowerShell runs emulated.
    $machine = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
    $arch = switch ($machine) { 'AMD64' { 'amd64' } 'ARM64' { 'arm64' } default { throw "agentbus install: no release for $machine; the release ships amd64 and arm64" } }

    $tmp = Join-Path ([IO.Path]::GetTempPath()) ('agentbus-install-' + [Guid]::NewGuid())
    New-Item -ItemType Directory $tmp | Out-Null
    try {
        $fetch = {
            param($url, $out)
            try { Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $out }
            catch { throw "agentbus install: couldn't download ${url}: $($_.Exception.Message)" }
        }
        $sums = Join-Path $tmp 'checksums.txt'
        & $fetch "$base/checksums.txt" $sums
        # checksums.txt names each archive, version included, so the latest release's archive is found
        # in it without asking GitHub's API, which limits callers without a token.
        $lines = @(Get-Content $sums | Where-Object { $_ -match "^[0-9a-f]{64}  agentbus_[0-9.]+_windows_$arch\.zip$" })
        if ($lines.Count -ne 1) { throw "agentbus install: $base/checksums.txt lists no single windows_$arch archive" }
        $want, $archive = $lines[0] -split '  ', 2
        $zip = Join-Path $tmp $archive
        & $fetch "$base/$archive" $zip
        $got = (Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash.ToLowerInvariant()
        if ($got -ne $want) { throw "agentbus install: ${archive}'s SHA-256 is $got, but checksums.txt says ${want}: refusing to install it" }
        $x = Join-Path $tmp 'x'
        Expand-Archive -LiteralPath $zip -DestinationPath $x
        $new = Join-Path $x 'agentbus.exe'
        if (-not (Test-Path -LiteralPath $new)) { throw "agentbus install: $archive holds no agentbus.exe" }

        New-Item -ItemType Directory -Force $dir | Out-Null
        $bin = Join-Path $dir 'agentbus.exe'
        # What earlier upgrades moved aside, once whatever ran it has stopped.
        Get-ChildItem -LiteralPath $dir -Filter 'agentbus.exe.old-*' | Remove-Item -Force -ErrorAction SilentlyContinue
        $old = $null
        $aside = $null
        if (Test-Path -LiteralPath $bin) {
            $old = try { (& $bin version 2>$null | Out-String).Trim() } catch { '' }
            if (-not $old) { $old = 'an unknown version' }
            # A running daemon holds agentbus.exe open: Windows won't let it be overwritten or deleted,
            # but will let it be renamed.
            $aside = "$bin.old-" + [Guid]::NewGuid().ToString('N').Substring(0, 8)
            Move-Item -LiteralPath $bin -Destination $aside
        }
        try { Copy-Item -LiteralPath $new -Destination $bin }
        catch {
            if ($aside) { Move-Item -LiteralPath $aside -Destination $bin }
            throw "agentbus install: couldn't write ${bin}: $($_.Exception.Message)"
        }
        if ($aside) { Remove-Item -LiteralPath $aside -Force -ErrorAction SilentlyContinue }

        $now = (& $bin version | Out-String).Trim()
        if ($LASTEXITCODE -ne 0) { throw "agentbus install: $bin doesn't run" }
        if ($old) {
            Write-Output "Installed ${bin}: $now, replacing $old."
            Write-Output "If this machine runs the agentbus broker or daemon, run 'agentbus broker install' or"
            Write-Output "'agentbus daemon install' again so it restarts on the new binary; across machines, the broker"
            Write-Output "goes first (https://github.com/awojtas/agentbus/blob/main/docs/upgrading.md)."
        }
        else {
            Write-Output "Installed ${bin}: $now"
        }
        $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
        $onPath = @(($env:Path, $userPath) -join ';' -split ';' | Where-Object { $_.TrimEnd('\') -eq $dir.TrimEnd('\') })
        if (-not $onPath) {
            Write-Output "$dir isn't on your PATH. Add it, then open a new terminal:"
            Write-Output "  [Environment]::SetEnvironmentVariable('Path', `"$dir;`" + [Environment]::GetEnvironmentVariable('Path', 'User'), 'User')"
        }
    }
    finally {
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
}
