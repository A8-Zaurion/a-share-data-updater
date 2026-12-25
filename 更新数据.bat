@echo off
setlocal
cd /d "%~dp0"

if not exist "stock_list.csv" (
    echo Missing stock_list.csv. Run "python download_a_share_history.py" once to initialize.
    pause
    exit /b 1
)

if not exist "data\daily_hfq" (
    echo Missing local history data. Run "python download_a_share_history.py" once to initialize.
    pause
    exit /b 1
)

python update_all.py --adjust hfq,raw,qfq --sleep 1.7
set "result=%errorlevel%"
echo.
echo Update finished with exit code %result%.
pause
exit /b %result%
