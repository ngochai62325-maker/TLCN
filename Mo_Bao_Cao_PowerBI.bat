@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Mo Bao Cao Power BI - Truc tiep Trino

set "PYTHON_EXE=python"
if exist "%~dp0.venv-foundation\Scripts\python.exe" set "PYTHON_EXE=%~dp0.venv-foundation\Scripts\python.exe"

echo ========================================================
echo   MO BAO CAO POWER BI - KET NOI TRUC TIEP TRINO
echo ========================================================
echo.

"%PYTHON_EXE%" -c "import sys; print('Python:', sys.executable)" >nul 2>&1
if errorlevel 1 (
    echo [LOI] Khong tim thay Python. Vui long cai Python hoac kiem tra .venv-foundation.
    pause
    exit /b 1
)

echo [1/4] Kiem tra ket noi Trino tai http://127.0.0.1:18080 ...
"%PYTHON_EXE%" -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:18080/v1/info', timeout=3).read()" >nul 2>&1
if errorlevel 1 (
    echo [LOI] Khong ket noi duoc Trino tai http://127.0.0.1:18080.
    echo       Vui long chay Khoi_Dong_He_Thong.bat truoc de khoi dong Docker/Trino.
    pause
    exit /b 1
)

"%PYTHON_EXE%" -c "from pathlib import Path; m=Path('exports/forecast/forecasting_mart.csv'); p=Path('exports/forecast/forecast_predictions.csv'); raise SystemExit(1 if m.is_file() and (not p.is_file() or m.stat().st_mtime > p.stat().st_mtime) else 0)"
if errorlevel 1 (
    echo [2/4] Phat hien du lieu du bao moi, dang tu dong chay mo hinh 1-buoc va da buoc 1-6T...
    "%PYTHON_EXE%" -m jobs.forecasting.run_pipeline --from mart --with-multi-horizon
    if errorlevel 1 (
        echo [CANH BAO] Chay du bao gap loi. Van tiep tuc dong bo voi du lieu hien co.
    )
    echo.
) else (
    echo [2/4] Ket qua du bao da cap nhat.
)

echo [3/4] Dang dong bo 17 bang Iceberg tren iceberg.bi_serving ...
"%PYTHON_EXE%" -m jobs.analytics.sync_bi_serving --verify
if errorlevel 1 (
    echo [LOI] Dong bo iceberg.bi_serving gap loi. Kiem tra du lieu iceberg.gold_local tren Trino.
    pause
    exit /b 1
)

echo.
echo [4/4] Dang mo Power BI Desktop: powerbi\Rice_Analytics_v2.pbip ...
echo.
echo HUONG DAN:
echo   1. Khi Power BI Desktop mo len, bam nut "Refresh" de truy van truc tiep tu Trino.
echo   2. Lan dau ket noi http://127.0.0.1:18080, chon xac thuc "Anonymous".
echo   3. Co the kiem tra cung 17 bang nay trong DBeaver tai schema: iceberg.bi_serving
echo.
start "" "%~dp0powerbi\Rice_Analytics_v2.pbip"
pause
