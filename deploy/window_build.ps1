# powershell -ExecutionPolicy Bypass -File .\window_build.ps1

# Get the directory where the script is located
$cur_dir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $cur_dir

Write-Host "scp in" -ForegroundColor Cyan
# Note: Ensure OpenSSH Client is installed on Windows for scp to work
scp robin@10.10.87.239:/data/workspace/agent.zip "$cur_dir\"

Write-Host "unzipping" -ForegroundColor Cyan
# -Force mimics the -o (overwrite) flag
Expand-Archive -Path "$cur_dir\agent.zip" -DestinationPath "$cur_dir" -Force

# Run Cargo build
cargo build --release

# Ensure destination directory exists
$dst_dir = Join-Path $cur_dir "win_dst"
if (!(Test-Path $dst_dir)) {
    New-Item -ItemType Directory -Path $dst_dir
}

# Copy compiled executables
Copy-Item "$cur_dir\target\release\*.exe" -Destination "$dst_dir\"

# Change to destination and create tarball
Set-Location $dst_dir
Write-Host "Creating tar archive..." -ForegroundColor Cyan
# PowerShell 5.1/7+ can use tar directly if Windows 10/11
tar -cvf agent.tar *.exe

Write-Host "scp out" -ForegroundColor Cyan
scp agent.tar robin@10.10.87.239:/data/workspace/

# Return to original directory
Set-Location $cur_dir
