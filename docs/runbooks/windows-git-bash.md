# Running on Windows with Git Bash

> **Shortcut:** `export C360_STREAM_ENGINE=pandas` runs the streaming step without Spark/Java/winutils
> (same checkpoint, quarantine and dedupe behaviour). Everything else in the pipeline needs no JVM.

Recommended: **WSL (Ubuntu)** avoids every Windows-specific issue below (`wsl --install -d Ubuntu`).
Git Bash also works if you follow these steps.

## One-time prerequisites
1. **Python 3.12** from python.org. Tick "Add python.exe to PATH". Then turn off the Store aliases:
   Settings > Apps > Advanced app settings > App execution aliases > python.exe / python3.exe = Off.
2. **Java 17**: Eclipse Temurin 17 (MSI), with the "Set JAVA_HOME" option ticked.
3. **Hadoop winutils** (Spark needs it on Windows to write files):
   download `winutils.exe` and `hadoop.dll` for Hadoop 3.3.x (e.g. the cdarlint/winutils repo, folder `hadoop-3.3.5/bin`)
   into `C:\hadoop\bin`.

## Every new Git Bash window
```bash
export HADOOP_HOME="C:/hadoop"; export PATH="/c/hadoop/bin:$PATH"; export PYSPARK_PYTHON=python
```
```bash
source .venv/Scripts/activate
```

## First-time setup
```bash
python -m venv .venv
```
```bash
source .venv/Scripts/activate
```
```bash
pip install -e ".[dev,snowflake]"
```

## Make targets → plain commands (Git Bash has no `make`)
| make | Git Bash |
|------|----------|
| `make run` | `python -m c360.pipeline clean && python -m c360.pipeline all` |
| `make test` | `python -m pytest` |
| `make snowflake-setup` | `python -m c360.snowflake_setup` |
| `make snowflake-check` | `python -m c360.snowflake_loader --check` |
| `make snowflake-load` | `SNOWFLAKE_ROLE=$SF_LOADER_ROLE SNOWFLAKE_WAREHOUSE=C360_LOAD_WH python -m c360.snowflake_loader` |
| `make snowflake-build` | `cd dbt && DBT_PROFILES_DIR=. SNOWFLAKE_ROLE=$SF_TRANSFORM_ROLE dbt build --target snowflake_password; cd ..` |

(Set `SF_LOADER_ROLE` / `SF_TRANSFORM_ROLE` in `.env`, e.g. `C360_LOADER` / `C360_TRANSFORMER`, or your token's role.)

## Troubleshooting
| Error | Fix |
|-------|-----|
| `.venv/bin/activate: No such file` | Windows uses `.venv/Scripts/activate` |
| `Python was not found; run without arguments to install from the Microsoft Store` | Disable the App execution aliases (step 1), reopen Git Bash |
| `HADOOP_HOME and hadoop.home.dir are unset` / `UnsatisfiedLinkError ... NativeIO$Windows` | winutils.exe + hadoop.dll in `C:\hadoop\bin`, and the export line above |
| `JAVA_HOME is not set` | `export JAVA_HOME="/c/Program Files/Eclipse Adoptium/jdk-17..."` (your exact folder) |
| `PythonUtils.getPythonAuthSocketTimeout does not exist in the JVM` | `SPARK_HOME` points at another Spark: `unset SPARK_HOME` (or use `C360_STREAM_ENGINE=pandas`) |
| `Python worker failed to connect back` | `export PYSPARK_PYTHON=python` |
| `SSL certificate problem: unable to get local issuer certificate` (curl/pip/Snowflake) or a 404 from Snowflake login | Your network or antivirus inspects HTTPS. See below |

## Networks that inspect HTTPS (corporate proxy / antivirus web shield)
Check who issued the certificate you are being served:
```bash
curl -vk https://<org>-<account>.snowflakecomputing.com/ 2>&1 | grep -i "issuer"
```
If it is your company's security product or your antivirus (Zscaler, Netskope, Avast, Kaspersky, ESET...),
build a bundle that trusts the Windows certificate store, and add the printed lines to `.env`:
```bash
python -m c360.ca_bundle
```
If the issuer is something you don't recognise on a home network, stop. Don't trust it; find out where it comes from first.
