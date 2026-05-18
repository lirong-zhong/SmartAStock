# SmartAStock

A-share intelligent stock screener with iFinD integration.

This project provides a local Web UI and a Flask API for screening A-share stocks with:

- sector/theme filtering
- realtime quote filtering
- financial indicator filtering
- technical + volume/price scoring
- long-hold style result interpretation
- CSV / JSON report export

## Project Structure

- [api_server.py](G:\AIStock\ClaudeAIStock\SmartAStock\api_server.py)  
  Flask API server and frontend entry
- [stock_screener_ths.py](G:\AIStock\ClaudeAIStock\SmartAStock\stock_screener_ths.py)  
  iFinD client, screener pipeline, scoring logic, report generation
- [static/index.html](G:\AIStock\ClaudeAIStock\SmartAStock\static\index.html)  
  frontend page
- [start.bat](G:\AIStock\ClaudeAIStock\SmartAStock\start.bat)  
  one-click startup
- [start_server.bat](G:\AIStock\ClaudeAIStock\SmartAStock\start_server.bat)  
  dependency check + server start

## Requirements

- Windows
- Python 3.10+
- iFinD desktop / SDK environment installed locally
- valid iFinD account with data interface access

Python dependencies are listed in [requirements_api.txt](G:\AIStock\ClaudeAIStock\SmartAStock\requirements_api.txt):

- `flask`
- `flask-cors`
- `pandas`
- `numpy`
- `openpyxl`

## iFinD Prerequisites

Before using this project, make sure:

1. `SuperCommand.exe` from iFinD can log in successfully
2. iFinD Python environment repair has been completed if prompted
3. the same iFinD account is available for API login
4. `iFinDPy` is usable in your local Python environment

If login fails in the app, the issue is usually one of:

- wrong interface username/password
- iFinD client not logged in correctly
- interface permission missing
- account occupied elsewhere

## Quick Start

### Option 1: double-click

Run:

```bat
start.bat
```

Then open:

```text
http://localhost:8888/
```

### Option 2: command line

```powershell
cd /d G:\AIStock\ClaudeAIStock\SmartAStock
.\start.bat
```

## What the Startup Script Does

[start_server.bat](G:\AIStock\ClaudeAIStock\SmartAStock\start_server.bat) will:

1. locate Python
2. create local dependency folder `.deps`
3. check whether required packages are already available
4. install missing packages only when needed
5. start Flask on port `8888`

Dependencies are installed locally into:

```text
G:\AIStock\ClaudeAIStock\SmartAStock\.deps
```

This avoids polluting the global Python environment.

## Frontend Tabs

The web page includes:

- screening results
- runtime log
- task history
- output files

Notes:

- `历史任务` is in-memory task history from the current server process
- if the Flask process restarts, in-memory task history is cleared
- exported files in `output_ths` are persistent and remain on disk

## Output Files

Reports are saved automatically into:

```text
G:\AIStock\ClaudeAIStock\SmartAStock\output_ths
```

Each successful run generates:

- `选股结果_YYYYMMDD_HHMM.csv`
- `选股详情_YYYYMMDD_HHMM.json`

The CSV contains summary results.  
The JSON contains deeper per-stock scoring detail.

## Current Screening Pipeline

The core pipeline in [stock_screener_ths.py](G:\AIStock\ClaudeAIStock\SmartAStock\stock_screener_ths.py) is:

1. get all A-shares
2. filter by selected sectors/themes
3. fetch realtime quotes and do basic filtering
4. fetch financial indicators and do financial filtering
5. fetch history and perform deep scoring
6. export reports

Main scoring dimensions:

- fundamental
- volume / price structure
- technical
- institution / turnover

Default composite weight:

- fundamental: `35%`
- volume: `25%`
- technical: `25%`
- institution: `15%`

## Strategy Modes

The frontend currently supports preset styles such as:

- balanced long-hold
- tech growth / quality growth

The backend also tags stocks into strategy buckets such as:

- `tech_growth`
- `value_repair`
- `defensive_base`
- fallback balanced candidates

## Historical Result Review

If you want to review previous picks:

1. open the exported CSV in `output_ths`
2. open the matching JSON detail file
3. compare result date vs later market performance

Example:

- [选股结果_20260514_1714.csv](G:\AIStock\ClaudeAIStock\SmartAStock\output_ths\选股结果_20260514_1714.csv)
- [选股详情_20260514_1714.json](G:\AIStock\ClaudeAIStock\SmartAStock\output_ths\选股详情_20260514_1714.json)

## Common Issues

### 1. Frontend blank page

Try:

- restart `start.bat`
- hard refresh browser with `Ctrl+F5`

### 2. `Failed to install dependencies`

Check:

- Python path is valid
- network / pip access works
- contents of `install.log`

### 3. `启动失败 (network)`

Make sure you are opening:

```text
http://localhost:8888/
```

Do not open `static/index.html` directly as a local file.

### 4. iFinD login error

Check:

- `SuperCommand.exe` is logged in
- interface account/password are correct
- account has interface permission

### 5. task history disappears after restart

This is expected for current in-memory task history.  
Use files in `output_ths` as the durable historical record.

## Suggested Git Scope

Recommended to track in Git:

- Python source
- frontend source
- startup scripts
- dependency manifest
- README

Recommended not to track:

- `.deps`
- `cache_ths`
- `output_ths`
- logs
- local Excel exports
- zip / rar packages

That is already reflected in [.gitignore](G:\AIStock\ClaudeAIStock\SmartAStock\.gitignore).

## Status

The local repository has already been initialized and committed locally.  
If GitHub push is needed again later, the remaining step is only remote authentication / push.
