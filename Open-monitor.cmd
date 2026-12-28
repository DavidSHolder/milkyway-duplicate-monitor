@echo off
setlocal
cd /d "%~dp0"
for %%P in (py python python3) do (
    if "%%P"=="py" (
        py -3 -B -c "import sys, tkinter, sqlite3; sys.exit(sys.version_info < (3,8))" >nul 2>&1 && goto pyready
    ) else (
        %%P -B -c "import sys, tkinter, sqlite3; sys.exit(sys.version_info < (3,8))" >nul 2>&1 && goto %%Pready
    )
)
echo Python 3.8 or newer with Tcl/Tk and SQLite is required. See README.md.
pause
exit /b 1
:pyready
set "runtime=py -3"
goto launch
:pythonready
set "runtime=python"
goto launch
:python3ready
set "runtime=python3"
:launch
echo Leave this window minimised. Close the dashboard to exit.
%runtime% -B dashboard.py %*
if errorlevel 1 pause
