@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Chay Du Bao Gia Gao

echo ========================================================
echo   CHAY PIPELINE DU BAO GIA GAO (6 MO HINH)
echo ========================================================
echo.
python -m jobs.forecasting.run_pipeline --from mart
echo.
if errorlevel 1 (
    echo [LOI] Qua trinh chay du bao gap loi.
) else (
    echo [HOAN TAT] Ket qua da luu tai exports\forecast\
    echo Ban co the mo Mo_Bao_Cao_PowerBI.bat va bam Refresh de xem tren Power BI.
)
pause
