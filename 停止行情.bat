@echo off
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like *cx.py run* } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force; Write-Host stopped $_.ProcessId }"
pause
