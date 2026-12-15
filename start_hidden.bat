@echo off
cd /d "%~dp0"
rem POE2 currency tracker: collect hourly data + dashboard at http://127.0.0.1:8765
where pythonw >nul 2>nul && (start "" pythonw cx.py run %* & exit /b)
where pyw >nul 2>nul && (start "" pyw cx.py run %* & exit /b)
start "POE2CX" python cx.py run %*
