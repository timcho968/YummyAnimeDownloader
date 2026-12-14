@echo off
rem Isolated Rust environment: everything lives inside .toolchain
set "ROOT=%~dp0"
set "RUSTUP_HOME=%ROOT%.toolchain\rustup"
set "CARGO_HOME=%ROOT%.toolchain\cargo"
set "CARGO_TARGET_DIR=%ROOT%.toolchain\target"
set "PATH=%ROOT%.toolchain\cargo\bin;%ROOT%.toolchain\mingw64\bin;%ROOT%.toolchain\trunk;%PATH%"
%*
