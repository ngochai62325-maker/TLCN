@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Mo Bao Cao Power BI

echo ========================================================
echo   MO BAO CAO POWER BI (PHAN TICH & DU BAO GIA GAO)
echo ========================================================
echo.

where python >nul 2>&1
if errorlevel 1 (
    echo [LOI] Khong tim thay Python trong PATH. Vui long cai Python hoac kiem tra moi truong.
    pause
    exit /b 1
)

python -c "from pathlib import Path; m=Path('exports/forecast/forecasting_mart.csv'); p=Path('exports/forecast/forecast_predictions.csv'); raise SystemExit(1 if m.is_file() and (not p.is_file() or m.stat().st_mtime > p.stat().st_mtime) else 0)"
if errorlevel 1 (
    echo [1/2] Phat hien du lieu du bao moi, dang tu dong chay mo hinh du bao...
    python -m jobs.forecasting.run_pipeline --from mart
    if errorlevel 1 (
        echo [CANH BAO] Chay du bao gap loi. Van tiep tuc mo Power BI voi du lieu hien co.
    )
    echo.
)

echo [2/2] Dang bat may chu du lieu cuc bo va mo Power BI Desktop...
echo.
echo HUONG DAN:
echo   1. Khi Power BI Desktop mo len, bam nut "Refresh" (Lam moi) de nap du lieu moi nhat.
echo   2. Giu cua so nay mo trong luc bam Refresh. Khi xem xong co the dong cua so nay.
echo.
python scripts/serve_powerbi.py --open
if errorlevel 1 (
    echo.
    echo [LOI] Khong the khoi dong may chu Power BI. Kiem tra xem da chay pipeline xuat du lieu chua.
    pause
)
