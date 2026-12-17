@echo off
title Abyss Uploader - NEW_BATCH
cd /d "%~dp0"
python abyss_uploader.py --batch new_batch %*
pause
