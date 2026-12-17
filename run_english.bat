@echo off
title "Uploader - English Language & Comprehension (Abyss + TG)"
cd /d "%~dp0"
python abyss_uploader.py --batch english --concurrency 1 --no-archive --keep-local %*
pause
