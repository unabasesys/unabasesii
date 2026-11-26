@echo off
setlocal
title Actualizar unabasesii
set "mode=--deploy"
if not "%~2"=="" goto usage
if "%~1"=="" goto run
if /I "%~1"=="--check" set "mode=--check"
if /I "%~1"=="--no-tail" set "mode=--no-tail"
if "%mode%"=="--deploy" goto usage

:run
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0unabasesii-deploy\deploy.ps1" -BaseDir "%~dp0." -RemoteScript "%~dp0unabasesii-deploy\remote.py" -Mode "%mode%"
set "deploy_exit=%errorlevel%"
if not "%~1"=="" exit /b %deploy_exit%
if "%deploy_exit%"=="0" (echo Operacion terminada.) else (echo Operacion con errores. Revise el mensaje anterior.)
pause
exit /b %deploy_exit%

:usage
echo Uso: Actualizar-unabasesii.bat [--check ^| --no-tail]
echo Sin argumentos: actualiza, copia el .env local, reinicia y muestra logs.
echo --check: diagnostico sin cambios ni reinicio.
echo --no-tail: actualiza y reinicia sin dejar los logs abiertos.
if /I "%~1"=="--help" exit /b 0
exit /b 2
