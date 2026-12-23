
@echo off
setlocal

set "PROJECT=%~dp0"
set "CLASSES=%PROJECT%bin"

cd /d "%PROJECT%" || (
    echo Could not find project directory.
    pause
    exit /b 1
)

REM Use the classic console host for separate CMD windows
set "PSFILE=%TEMP%\kv-arrange-%RANDOM%.ps1"

REM Create the PowerShell window positioning script
> "%PSFILE%" echo Add-Type -AssemblyName System.Windows.Forms
>> "%PSFILE%" echo Add-Type -TypeDefinition @'
>> "%PSFILE%" echo using System;
>> "%PSFILE%" echo using System.Runtime.InteropServices;
>> "%PSFILE%" echo public class KVWindow {
>> "%PSFILE%" echo     [DllImport("user32.dll")]
>> "%PSFILE%" echo     public static extern bool MoveWindow(IntPtr hWnd, int x, int y, int w, int h, bool repaint);
>> "%PSFILE%" echo }
>> "%PSFILE%" echo '@
>> "%PSFILE%" echo $area = [System.Windows.Forms.Screen]::PrimaryScreen.WorkingArea
>> "%PSFILE%" echo $w = [int][Math]::Floor($area.Width / 2)
>> "%PSFILE%" echo $h = [int][Math]::Floor($area.Height / 2)
>> "%PSFILE%" echo $titles = @("Melchior-1", "Balthasar-2", "Casper-3", "KV Client")
>> "%PSFILE%" echo for ($i = 0; $i -lt $titles.Count; $i++) {
>> "%PSFILE%" echo     $p = Get-Process -Name cmd -ErrorAction SilentlyContinue ^| Where-Object { $_.MainWindowTitle -eq $titles[$i] } ^| Select-Object -First 1
>> "%PSFILE%" echo     if ($p) {
>> "%PSFILE%" echo         $x = $area.X + ($i %% 2) * $w
>> "%PSFILE%" echo         $y = $area.Y + [int][Math]::Floor($i / 2) * $h
>> "%PSFILE%" echo         [KVWindow]::MoveWindow($p.MainWindowHandle, $x, $y, $w, $h, $true) ^| Out-Null
>> "%PSFILE%" echo     }
>> "%PSFILE%" echo }

echo Launching cluster...

start "Melchior" cmd /k java -cp "%CLASSES%" kv.server.KVNode configs/cluster.properties Melchior-1

start "Balthasar" cmd /k java -cp "%CLASSES%" kv.server.KVNode configs/cluster.properties Balthasar-2

start "Casper" cmd /k java -cp "%CLASSES%" kv.server.KVNode configs/cluster.properties Casper-3

timeout /t 3 /nobreak >nul

start "Client" cmd /k java -cp "%CLASSES%" kv.client.KVClient configs/cluster.properties

timeout /t 2 /nobreak >nul

echo Arranging windows...
powershell -NoProfile -ExecutionPolicy Bypass -File "%PSFILE%"

if errorlevel 1 (
    echo Window positioning failed.
) else (
    echo Positioning command completed.
)

del "%PSFILE%" 2>nul

echo.
echo Press any key to close this launcher.
pause >nul
endlocal
