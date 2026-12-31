# Installs flex on Windows: gets uv, and with it puts flex in an environment of its own.
#
#   irm https://getflex.dev/install.ps1 | iex
#
# To pass a word, as install.sh does:  & ([scriptblock]::Create((irm https://getflex.dev/install.ps1))) -SetAside
# -Uninstall takes flex off; its databases stay.
# It asks nothing and reads no session. What comes after is flex setup: getflex.dev/setup.
param([switch]$SetAside, [switch]$Modal, [switch]$Uninstall)

& {
    param($SetAside, $Modal, $Uninstall)
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'     # its bar makes downloads many times slower
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    $uvVersion = '0.14.0'
    $uvSha = '4599e5fcab7f4eb1c1524c2ead0a95f825971b5d32015cdc22477193b4b7e27f'
    $site = if ($env:FLEX_SITE) { $env:FLEX_SITE } else { 'https://getflex.dev' }

    function Get-Checked($url, $out, $sha) {
        Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $out
        $got = (Get-FileHash -Algorithm SHA256 $out).Hash.ToLower()
        if ($got -ne $sha.ToLower()) { throw "flex: $(Split-Path -Leaf $out) is not the file that was published (sha256 $got). It was not used." }
    }

    if ($env:PROCESSOR_ARCHITECTURE -ne 'AMD64' -and $env:PROCESSOR_ARCHITEW6432 -ne 'AMD64') {
        throw "flex: flex does not run on this computer (Windows $env:PROCESSOR_ARCHITECTURE). Nothing was installed."
    }
    $bin = Join-Path $HOME '.local\bin'
    $tmp = Join-Path ([IO.Path]::GetTempPath()) ('flex-' + [Guid]::NewGuid())
    New-Item -ItemType Directory -Path $tmp | Out-Null
    try {
        $found = Get-Command uv -ErrorAction SilentlyContinue
        $uv = if ($found) { $found.Source } elseif (Test-Path "$bin\uv.exe") { "$bin\uv.exe" } else { $null }
        $newUv = -not $uv
        if ($newUv) {
            Write-Host "getting uv $uvVersion"
            Get-Checked "https://github.com/astral-sh/uv/releases/download/$uvVersion/uv-x86_64-pc-windows-msvc.zip" "$tmp\uv.zip" $uvSha
            Expand-Archive "$tmp\uv.zip" "$tmp\uv"
            $uv = (Get-ChildItem "$tmp\uv" -Recurse -Filter uv.exe | Select-Object -First 1).FullName
        }

        $version = if ($env:FLEX_VERSION) { $env:FLEX_VERSION } else { "$(Invoke-RestMethod -UseBasicParsing "$site/releases/latest.txt")".Trim() }
        if ($version -notmatch '^[0-9A-Za-z.+-]+$') { throw "flex: $site names no version" }
        $wheel = "getflex-$version-py3-none-any.whl"
        Write-Host "getting flex $version"
        Invoke-WebRequest -UseBasicParsing -Uri "$site/releases/$wheel.sha256" -OutFile "$tmp\sha256"
        Get-Checked "$site/releases/$wheel" "$tmp\$wheel" ((Get-Content "$tmp\sha256" -Raw).Substring(0, 64))

        # What is here is looked at by the new flex, before anything of it is installed. What it says beside its answer goes to a file.
        function Step { param([string[]]$words) & cmd /c "`"$uv`" run --quiet --no-project --python 3.12 --with `"$tmp\$wheel`" python -P -X utf8 -m flex.setup_steps $($words -join ' ') 2>`"$tmp\said.txt`"" }
        if ($Uninstall) {
            $answer = Step remove, --yes
            if (-not $answer) { throw "flex: it could not be taken off: $(Get-Content "$tmp\said.txt" -Raw)" }
            $done = $answer | ConvertFrom-Json
            if (-not $done.ok) { throw "flex: $($done.why)" }
            Write-Host "flex is taken off. What it held is still in $($done.stays.history): delete that folder to be rid of it too"
            return
        }
        $answer = Step look
        if (-not $answer) { throw "flex: this computer could not be looked at: $(Get-Content "$tmp\said.txt" -Raw)" }
        $seen = $answer | ConvertFrom-Json
        if (-not $seen.ok) { throw "flex: $($seen.why)" }
        if ($seen.next -like 'stop: *') { throw "flex: $($seen.next.Substring(6)). Nothing was installed." }
        if ($seen.next -eq 'aside') {
            if (-not $SetAside) { throw 'flex: an older flex is here. Nothing was changed. This version starts fresh and leaves the older history in a folder of its own: run the installer again with -SetAside' }
            $done = Step aside, --yes | ConvertFrom-Json
            if (-not $done.ok) { throw "flex: $($done.why)" }
            Write-Host "the older flex is in $($done.folder)"
        }

        # A flex that is set up here is stopped while its program is replaced, and brought back afterwards.
        $flexHome = if ($env:FLEX_HOME) { $env:FLEX_HOME } else { "$HOME\.flex" }
        $again = Test-Path "$flexHome\registry.db"
        if ($again) {
            $done = Step pause | ConvertFrom-Json
            if (-not $done.ok) { throw "flex: $($done.why)" }
        }

        New-Item -ItemType Directory -Force -Path $bin | Out-Null
        if ($newUv) { Move-Item -Force $uv "$bin\uv.exe"; $uv = "$bin\uv.exe" }
        $extra = if ($Modal) { '[modal]' } else { '' }
        $address = ([Uri]"$tmp\$wheel").AbsoluteUri
        # Another program called flex is never written over; ours is.
        # Through cmd: PowerShell takes a program's remark for an error.
        # The @() around it all: a list of one that comes out of an if is a word, and a word is passed letter by letter.
        $force = @(if ((& cmd /c "`"$uv`" tool list 2>nul") -match '^getflex ') { '--force' })
        & $uv tool install --quiet --python 3.12 @force --reinstall-package getflex "getflex$extra @ $address"
        if ($LASTEXITCODE) { throw "flex: flex could not be installed. If another program is called flex in $bin, move it. Then run this again$(if ($again) { ': until then flex is stopped' })." }
        & $uv tool update-shell --quiet
        if ($again) {
            Write-Host 'putting back the programs that flex needs, and starting it'
            foreach ($word in 'fetch', 'resume') {
                $done = & cmd /c "`"$bin\flex.exe`" setup $word 2>`"$tmp\said.txt`"" | ConvertFrom-Json
                if (-not $done.ok) { throw "flex: $($done.why)" }
            }
            Write-Host "flex $version is installed and running, with everything it held"
            return
        }
        Write-Host "flex $version is installed: $bin\flex.exe"
        Write-Host 'To set it up, tell your agent:  Set up flex for me: getflex.dev/setup'
    } finally {
        Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
    }
} $SetAside $Modal $Uninstall
