@echo off
setlocal

cd /d "%~dp0"

where javac >nul 2>&1
if errorlevel 1 (
    echo JDK not found. Ensure javac is available on PATH.
    pause
    exit /b 1
)

if not exist bin mkdir bin

set "SOURCES=%TEMP%\kv-sources-%RANDOM%.txt"

dir /s /b src\*.java > "%SOURCES%"

echo Compiling project...

javac --release 17 -encoding UTF-8 -d bin @"%SOURCES%"

if errorlevel 1 (
    del "%SOURCES%"
    echo Compilation failed.
    pause
    exit /b 1
)

del "%SOURCES%"

echo Build successful.
pause
endlocal