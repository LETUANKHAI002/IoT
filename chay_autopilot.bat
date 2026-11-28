@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PY=C:\Users\khai\AppData\Local\Programs\Python\Python313\python.exe
if not exist "%PY%" set PY=py
title Autopilot nha kinh
echo Autopilot dang chay. Dong cua so nay de dung.
"%PY%" autopilot.py %*
pause
