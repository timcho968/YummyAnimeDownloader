@echo off
rem Isolated Rust environment when .toolchain exists; otherwise use the system one.
set "ROOT=%~dp0"
if exist "%ROOT%.toolchain\rustup" set "RUSTUP_HOME=%ROOT%.toolchain\rustup"
if exist "%ROOT%.toolchain\cargo" set "CARGO_HOME=%ROOT%.toolchain\cargo"
set "CARGO_TARGET_DIR=%ROOT%.toolchain\target"
set "PATH=%ROOT%.toolchain\cargo\bin;%ROOT%.toolchain\mingw64\bin;%ROOT%.toolchain\trunk;%PATH%"
%*
