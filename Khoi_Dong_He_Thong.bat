@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Khoi Dong He Thong

echo ========================================================
echo   KHOI DONG HE THONG LAKEHOUSE (AIRFLOW / TRINO / MINIO)
echo ========================================================
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\local_demo\start.ps1
echo.
pause
