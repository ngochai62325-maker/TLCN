@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Chay Du Bao Gia Gao

set "PYTHON_EXE=python"
if exist "%~dp0.venv-foundation\Scripts\python.exe" set "PYTHON_EXE=%~dp0.venv-foundation\Scripts\python.exe"

echo ========================================================
echo   CHAY PIPELINE DU BAO GIA GAO - 1-BUOC VA DA BUOC 1-6T
echo ========================================================
echo.
"%PYTHON_EXE%" -m jobs.forecasting.run_pipeline --from mart --with-multi-horizon
echo.
if errorlevel 1 (
    echo [LOI] Qua trinh chay du bao gap loi.
    pause
    exit /b 1
)

echo [HOAN TAT] Ket qua da luu tai exports\forecast\
"%PYTHON_EXE%" -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:18080/v1/info', timeout=2).read()" >nul 2>&1
if not errorlevel 1 (
    echo Dang dong bo 6 bang Iceberg du bao len Trino iceberg.bi_serving ...
    "%PYTHON_EXE%" -m jobs.analytics.sync_bi_serving --forecasts-only --verify
) else (
    echo [LUU Y] Trino chua bat tai http://127.0.0.1:18080. Hay chay Khoi_Dong_He_Thong.bat roi dong bo lai bang: python -m jobs.analytics.sync_bi_serving --forecasts-only --verify
)
echo.
echo Ban co the mo Mo_Dashboard_Streamlit.bat de xem ket qua tren Streamlit tai http://127.0.0.1:8501.
pause
