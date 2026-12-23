@echo off
rem Starts the Iceberg demo inside WSL (your default distro). Press Enter to move from step to step.
rem   run_demo.cmd          interactive
rem   run_demo.cmd --auto   no pauses
pushd "%~dp0"
wsl -- bash ./run_demo.sh %*
set DEMO_EXIT=%ERRORLEVEL%
popd
exit /b %DEMO_EXIT%
