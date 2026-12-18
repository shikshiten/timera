@echo off
cd /d "%~dp0"
python -u english_spl26_pipeline.py --min-index 229 --prefetch 2
pause
