@echo off
setlocal
title AML-Chain - Installation de l'environnement

echo ==================================================
echo        AML-CHAIN - INSTALLATION ENVIRONNEMENT
echo ==================================================
echo.

REM Verifier que Python 3.11 est installe
py -3.11 --version >nul 2>&1
if errorlevel 1 (
    echo ERREUR : Python 3.11 est introuvable.
    echo Installez Python 3.11, puis relancez ce fichier.
    pause
    exit /b 1
)

REM Verifier la presence de requirements.txt
if not exist "requirements.txt" (
    echo ERREUR : requirements.txt est introuvable.
    echo Placez ce fichier dans le meme dossier que setup_env.bat.
    pause
    exit /b 1
)

REM Creer l'environnement virtuel s'il n'existe pas
if not exist ".venv\Scripts\python.exe" (
    echo [1/4] Creation de l'environnement virtuel...
    py -3.11 -m venv .venv
    if errorlevel 1 goto :error
) else (
    echo [1/4] Environnement .venv deja present.
)

REM Mettre pip a jour
echo.
echo [2/4] Mise a jour de pip...
".venv\Scripts\python.exe" -m pip install --upgrade pip
if errorlevel 1 goto :error

REM Installer les dependances du projet
echo.
echo [3/4] Installation des dependances...
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 goto :error

REM Afficher les versions principales
echo.
echo [4/4] Verification de PySpark...
".venv\Scripts\python.exe" -c "import pyspark; print('PySpark :', pyspark.__version__)"
if errorlevel 1 (
    echo ATTENTION : PySpark n'a pas pu etre importe.
    pause
    exit /b 1
)

echo.
echo ==================================================
echo INSTALLATION TERMINEE AVEC SUCCES
echo ==================================================
echo.
echo Pour activer l'environnement dans PowerShell :
echo .\.venv\Scripts\Activate.ps1
echo.
echo Selectionnez ensuite .venv dans VS Code :
echo Ctrl+Shift+P puis Python: Select Interpreter
echo.
pause
exit /b 0

:error
echo.
echo ERREUR pendant l'installation.
echo Verifiez votre connexion Internet et requirements.txt.
pause
exit /b 1