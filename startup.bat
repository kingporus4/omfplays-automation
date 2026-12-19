@echo off
rem OMFPLAYS - single manual entry point.
rem Runs the same startup checker as the Windows login launcher.
call "%~dp0startup_automatic.bat" %*
exit /b %ERRORLEVEL%
