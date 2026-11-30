@echo off
setlocal enabledelayedexpansion
cd /d "%~dp0"

:: ============================================================
::  NSE Big Data Analytics - run.bat
::
::  Usage:
::    run.bat             - interactive menu
::    run.bat etl         - Spark ETL only
::    run.bat ml          - ML pipeline only
::    run.bat dashboard   - Streamlit dashboard only
::    run.bat all         - ETL then ML then Dashboard
:: ============================================================

:: --- Environment check --------------------------------------
if not exist ".venv\Scripts\python.exe" (
    echo.
    echo  [ERROR] Virtual environment not found.
    echo  Set it up first:
    echo.
    echo    python -m venv .venv
    echo    .venv\Scripts\python -m pip install -r requirements.txt
    echo.
    pause
    exit /b 1
)

:: --- Argument shortcut --------------------------------------
if /i "%~1"=="etl"       goto :run_etl
if /i "%~1"=="ml"        goto :run_ml
if /i "%~1"=="dashboard" goto :run_dashboard
if /i "%~1"=="all"       goto :run_all
if not "%~1"==""         goto :bad_arg

:: --- Interactive menu ---------------------------------------
:menu
cls
echo.
echo  =====================================================
echo   NSE Big Data Analytics ^| MarketLens
echo  =====================================================
echo.
echo   [1]  Run Spark ETL
echo         Clean and transform raw NSE price data
echo.
echo   [2]  Run ML Pipeline
echo         Cluster stocks, detect anomalies, predict returns
echo         (requires ETL output)
echo.
echo   [3]  Launch Dashboard
echo         Open the Streamlit dashboard in your browser
echo.
echo   [4]  Run All  (ETL  -^>  ML  -^>  Dashboard)
echo         Full end-to-end pipeline
echo.
echo   [5]  Exit
echo.
set /p CHOICE="  Select (1-5): "

if "%CHOICE%"=="1" goto :run_etl
if "%CHOICE%"=="2" goto :run_ml
if "%CHOICE%"=="3" goto :run_dashboard
if "%CHOICE%"=="4" goto :run_all
if "%CHOICE%"=="5" goto :done
echo.
echo  Invalid choice. Please enter 1-5.
timeout /t 1 >nul
goto :menu

:: --- ETL ----------------------------------------------------
:run_etl
echo.
echo  [ETL] Starting Spark ETL pipeline...
echo  -----------------------------------------------------
PowerShell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run_project.ps1" etl
set EC=%ERRORLEVEL%
if not "%EC%"=="0" (
    echo.
    echo  [ETL] Failed with exit code %EC%.
    pause
    exit /b %EC%
)
echo.
echo  [ETL] Finished. Output: dataset\processed\spark_output\
if "%~1"=="skip_menu" goto :eof
echo.
pause
goto :menu

:: --- ML Pipeline --------------------------------------------
:run_ml
echo.
echo  [ML]  Starting ML pipeline...
echo  -----------------------------------------------------
echo   - Stock clustering (Spark MLlib KMeans)
echo   - Anomaly detection (z-score + IQR)
echo   - Direction prediction (Random Forest)
echo.
PowerShell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run_project.ps1" ml
set EC=%ERRORLEVEL%
if not "%EC%"=="0" (
    echo.
    echo  [ML]  Failed with exit code %EC%.
    echo        Make sure the Spark ETL has been run first (option 1).
    pause
    exit /b %EC%
)
echo.
echo  [ML]  Finished. Output: dataset\processed\ml_output\
if "%~1"=="skip_menu" goto :eof
echo.
pause
goto :menu

:: --- Dashboard ----------------------------------------------
:run_dashboard
echo.
echo  [UI]  Launching Streamlit dashboard...
echo  -----------------------------------------------------
echo  Open your browser at:  http://localhost:8501
echo  Navigate to the "ML Insights" page for ML results.
echo  Press Ctrl+C to stop the server.
echo.
PowerShell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run_project.ps1" dashboard
set EC=%ERRORLEVEL%
if not "%EC%"=="0" (
    echo.
    echo  [UI]  Dashboard exited with code %EC%.
    pause
    exit /b %EC%
)
if "%~1"=="skip_menu" goto :eof
goto :menu

:: --- Full pipeline ------------------------------------------
:run_all
echo.
echo  =====================================================
echo   Full Run:  ETL  -^>  ML  -^>  Dashboard
echo  =====================================================

call :run_etl skip_menu
if errorlevel 1 exit /b %ERRORLEVEL%

call :run_ml skip_menu
if errorlevel 1 exit /b %ERRORLEVEL%

call :run_dashboard skip_menu
goto :menu

:: --- Bad argument -------------------------------------------
:bad_arg
echo.
echo  [ERROR] Unknown task: %~1
echo  Valid options:  etl  ml  dashboard  all
echo.
exit /b 1

:: --- Exit ---------------------------------------------------
:done
echo.
echo  Goodbye!
endlocal
exit /b 0