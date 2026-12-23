@echo off
chcp 65001 >nul
cd /d "%~dp0"
title TLCN - Mo Dashboard Streamlit

echo ========================================================
echo   MO DASHBOARD STREAMLIT (DOC TU TRINO iceberg.bi_serving)
echo ========================================================
echo.

docker info >nul 2>&1
if errorlevel 1 (
    echo [LOI] Docker Desktop chua bat hoac khong phan hoi.
    echo       Vui long mo Docker Desktop, doi khoi dong xong roi chay lai script nay.
    pause
    exit /b 1
)

set "ENV_FILE=.env.example"
if exist "%~dp0.env" set "ENV_FILE=.env"

echo [1/3] Khoi dong dich vu serving (profile: serving) bang %ENV_FILE% ...
docker compose --env-file "%ENV_FILE%" --profile serving up -d serving
if errorlevel 1 (
    echo [LOI] Khong khoi dong duoc container serving.
    echo       Neu Trino chua chay, hay chay Khoi_Dong_He_Thong.bat truoc.
    pause
    exit /b 1
)

echo [2/3] Dang doi Streamlit san sang tai http://127.0.0.1:8501 ...
powershell -NoProfile -Command "$ok = $false; for ($i = 0; $i -lt 30; $i++) { try { $r = Invoke-WebRequest -UseBasicParsing 'http://127.0.0.1:8501/_stcore/health' -TimeoutSec 2; if ($r.StatusCode -eq 200) { $ok = $true; break } } catch {} Start-Sleep -Seconds 1 }; if (-not $ok) { exit 1 }"
if errorlevel 1 (
    echo [CANH BAO] Streamlit chua phan hoi /_stcore/health sau 30 giay. Van thu mo trinh duyet...
)

echo [3/3] Dang mo trinh duyet: http://127.0.0.1:8501
echo.
echo [LUU Y] Neu bang trong iceberg.bi_serving chua co du lieu, hay chay:
echo         python -m jobs.analytics.sync_bi_serving --verify
echo.
start "" "http://127.0.0.1:8501"
pause
