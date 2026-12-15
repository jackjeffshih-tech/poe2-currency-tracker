@echo off
set "STARTUP=%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup"
> "%STARTUP%\poe2cx.bat" echo @echo off
>> "%STARTUP%\poe2cx.bat" echo call "%~dp0start_hidden.bat" --no-browser
echo OK: auto start installed.
echo File: "%STARTUP%\poe2cx.bat"
pause
