@echo off
@REM
@REM Licensed to the Apache Software Foundation (ASF) under one
@REM or more contributor license agreements.  See the NOTICE file
@REM distributed with this work for additional information
@REM regarding copyright ownership.  The ASF licenses this file
@REM to you under the Apache License, Version 2.0 (the
@REM "License"); you may not use this file except in compliance
@REM with the License.  You may obtain a copy of the License at
@REM
@REM     http://www.apache.org/licenses/LICENSE-2.0
@REM
@REM Unless required by applicable law or agreed to in writing,
@REM software distributed under the License is distributed on an
@REM "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
@REM KIND, either express or implied.  See the License for the
@REM specific language governing permissions and limitations
@REM under the License.
@REM

setlocal
echo Stopping IoTDB Edge (the merged ConfigNode + DataNode process)
pushd "%~dp0\..\.."
if not defined IOTDB_HOME set "IOTDB_HOME=%cd%"
popd
@REM Use the same absolute home spelling as start-edge.bat for process matching.
for %%i in ("%IOTDB_HOME%") do if not "%%~fi"=="" (
    for %%j in ("%%~fi\.") do (
        set "IOTDB_HOME=%%~fj"
        if "%%~fj"=="%%~dj\" set "IOTDB_HOME=%%~fj."
    )
)
powershell -NoProfile -NonInteractive -Command "$ErrorActionPreference='Stop'; $plain='-DIOTDB_HOME=' + $env:IOTDB_HOME; $quoted='-DIOTDB_HOME=' + [char]34 + $env:IOTDB_HOME + [char]34; Get-CimInstance Win32_Process -Filter \"name='java.exe'\" | Where-Object { $line=$_.CommandLine; $sameHome=$line -and ($line.Contains($plain + ' ') -or $line.EndsWith($plain) -or $line.Contains($quoted + ' ') -or $line.EndsWith($quoted)); $sameHome -and $line.Contains('org.apache.iotdb.edge.EdgeNode') } | ForEach-Object {" ^
    "& (Join-Path $env:IOTDB_HOME 'conf\windows\iotdb-common.bat') stop-node $_.ProcessId;" ^
    "if ($LASTEXITCODE -ne 0) {" ^
    "  $current = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $_.ProcessId);" ^
    "  if ($current -and $current.CreationDate -eq $_.CreationDate) { Stop-Process -Id $_.ProcessId -Force }" ^
    "}; Write-Host ('IoTDB Edge process ' + $_.ProcessId + ' stopped.') }; exit 0"
set "STOP_STATUS=%errorlevel%"
if not "%~1"=="-f" pause
exit /b %STOP_STATUS%
