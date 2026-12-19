# Runs a native command from a harness script so a console-host hiccup cannot crash a run.
#
# Task 38 finding: PowerShell 5.1 sets the console window title while a native command runs
# with its output going straight to the console. When the console's pipe is gone (a script
# started from a detached shell), that throws "No process is on the other end of the pipe"
# (0xE9, FullyQualifiedErrorId SetConsoleWindowTitle), a terminating error under
# $ErrorActionPreference = 'Stop'. perf.ps1 died that way at its scrub-summary call, and the
# level file had no status at all.
#
# Invoke-NativeStep captures the output (a captured native command does not touch the window
# title), echoes it, and retries a step that still fails with that error up to -Tries times.
# Only use it for steps that are safe to repeat. Any other error is rethrown unchanged.

function Test-ConsoleTitleError($err) {
    return ("$($err.FullyQualifiedErrorId)" -match 'SetConsoleWindowTitle') -or
           ("$($err.Exception.Message)" -match 'SetConsoleWindowTitle|No process is on the other end of the pipe')
}

function Invoke-NativeStep {
    param(
        [Parameter(Mandatory = $true)][string]$What,
        [Parameter(Mandatory = $true)][string]$Command,
        [string[]]$Arguments = @(),
        [int]$Tries = 3
    )
    for ($try = 1; ; $try++) {
        try {
            $out = @(& $Command @Arguments)
            $code = $LASTEXITCODE
            foreach ($line in $out) { Write-Host $line }
            return $code
        } catch {
            if ($try -lt $Tries -and (Test-ConsoleTitleError $_)) {
                Write-Host "    ${What}: console title error (0xE9), retry $try of $($Tries - 1)" -ForegroundColor Yellow
                Start-Sleep -Milliseconds 500
                continue
            }
            throw
        }
    }
}
