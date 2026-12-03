@echo off
setlocal
pushd "%~dp0.."
for %%I in ("%CD%\..\..") do set "REPOSITORY=%%~fI"
set "TOOL=%REPOSITORY%\data\rust-toolchain"
set "CARGO_HOME=%TOOL%\cargo"
set "RUSTUP_HOME=%TOOL%\rustup"
set "CARGO=%CARGO_HOME%\bin\cargo.exe"
set "NATIVE="
for /d %%D in ("%TOOL%\llvm-mingw-*") do if exist "%%~fD\bin\x86_64-w64-mingw32-clang.exe" set "NATIVE=%%~fD\bin"
if not exist "%CARGO%" goto :missing
if not defined NATIVE goto :missing
set "PATH=%CARGO_HOME%\bin;%NATIVE%;%PATH%"
set "CC=x86_64-w64-mingw32-clang.exe"
set "CXX=x86_64-w64-mingw32-clang++.exe"
set "AR=llvm-ar.exe"
set "CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=%CC%"
set "RUSTFLAGS=-C link-self-contained=yes"
set "CARGO_BUILD_JOBS=4"
set "PYTHONDONTWRITEBYTECODE=1"
set "PYTHON=%~1"
if not defined PYTHON set "PYTHON=python"
set "PROFILE=debug"
set "OPT="
if /I "%~2"=="release" (
    set "PROFILE=release"
    set "OPT=--release"
)
"%CARGO%" fmt --all --check
if errorlevel 1 goto :failed
"%CARGO%" test --locked %OPT%
if errorlevel 1 goto :failed
"%PYTHON%" tests/parity.py --binary target/%PROFILE%/futures-collector.exe
if errorlevel 1 goto :failed
if /I "%~2"=="large" goto :large
if /I "%~3"=="large" goto :large
goto :done
:large
"%CARGO%" test --locked %OPT% --test core large_partition_spill -- --ignored --nocapture
if errorlevel 1 goto :failed
:done
popd
exit /b 0
:missing
echo Workspace-local Rust/LLVM-MinGW not found. Use a regular Rust toolchain with a native compiler, or restore data/rust-toolchain. 1>&2
:failed
popd
exit /b 1
