@echo off
rem Atajo para Windows: boveda COMANDO  ==  py scripts\boveda.py COMANDO
rem Usa BOVEDA_PYTHON si esta definido; si no, el .venv del proyecto si existe; si no, py -3 o python.
if defined BOVEDA_PYTHON (
  "%BOVEDA_PYTHON%" "%~dp0scripts\boveda.py" %*
) else if exist "%~dp0.venv\Scripts\python.exe" (
  "%~dp0.venv\Scripts\python.exe" "%~dp0scripts\boveda.py" %*
) else (
  py -3 "%~dp0scripts\boveda.py" %* 2>nul || python "%~dp0scripts\boveda.py" %*
)
