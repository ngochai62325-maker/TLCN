@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Dung He Thong

echo ========================================================
echo   DUNG HE THONG LAKEHOUSE AN TOAN
echo ========================================================
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\local_demo\stop.ps1
echo.
pause
