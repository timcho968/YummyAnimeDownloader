@echo off
setlocal
set "ROOT=%~dp0"

pushd "%ROOT%web"
call "%ROOT%dev.bat" trunk build --release
if errorlevel 1 (
    popd
    echo [ERROR] frontend build failed
    exit /b 1
)
popd

echo Cleaning old server build...
call "%ROOT%dev.bat" cargo clean -p yummy-server
if errorlevel 1 (
    echo [ERROR] Could not clean old server build. Close yummy.exe and try again.
    pause
    exit /b 1
)

call "%ROOT%dev.bat" cargo build --release -p yummy-server
if errorlevel 1 (
    echo [ERROR] backend build failed
    exit /b 1
)

set "PKG=%ROOT%dist\package-windows"
if exist "%PKG%" rmdir /s /q "%PKG%"
mkdir "%PKG%"
copy /y "%ROOT%.toolchain\target\release\yummy.exe" "%PKG%\yummy.exe" >nul
copy /y "%ROOT%README.md" "%PKG%\README.txt" >nul
copy /y "%ROOT%LICENSE" "%PKG%\LICENSE" >nul

if not exist "%ROOT%dist" mkdir "%ROOT%dist"
powershell -NoProfile -Command "Compress-Archive -Path '%PKG%\*' -DestinationPath '%ROOT%dist\yummy-windows-x86_64.zip' -Force"
if errorlevel 1 (
    echo [ERROR] packaging failed
    exit /b 1
)

echo.
echo Build complete: %ROOT%dist\yummy-windows-x86_64.zip
