# Jade: A Strictly Deterministic Schedule Equivalent to Serial Execution in Transaction Input Order

**Jade** is a strictly deterministic concurrency control mechanism that achieves parallel execution equivalent to serial execution in transaction input order, without requiring prior knowledge of transaction read and write sets.

Jade is implemented in [ChainMaker](https://git.chainmaker.org.cn/chainmaker/chainmaker-go/-/tree/v2.3.8), an open-source blockchain platform.
This repository provides the implementation of Jade and the experimental infrastructure used to reproduce the results presented in the paper.

The Jade implementation is located at:
```text
module/core/common/scheduler/deterministic/sdcc/
```
The Jade Demo implementation is located at:
```text
module/core/common/scheduler/deterministic/sdcc_demo/
```
The Aria baseline implementation is located at:
```text
module/core/common/scheduler/deterministic/Aria/
```

The following instructions describe how to build ChainMaker with Jade and reproduce the experimental results presented in the paper.

# Guidelines
## Build (Vendor)
This repository vendors its Go dependencies under `vendor/` for reproducible/offline builds.
```bash
make chainmaker-vendor
```
The binary will be generated at `bin/chainmaker`.

## Start Chainmaker
### 1. Build executable binaries
```bash
cd Jade/
make chainmaker-vendor
cp bin/chainmaker build/release/chainmaker-v2.3.8-wx-org.chainmaker.org/bin/
```
### 2. Modify configuration
```bash
cd Jade/
vim build/release/chainmaker-v2.3.8-wx-org.chainmaker.org/config/wx-org.chainmaker.org/chainconfig/bc1.yml
```
When modifying the execution mechanism of ChainMaker, please locate the `scheduler` field in the `bc1.yml` configuration file.

Choose any of the following protocols based on your requirements.
#### 2.1 Jade Protocol
To run ChainMaker with the Jade Protocol, use the following configuration:
```yaml
scheduler:
  process_type: 1
  algorithm_type: 7
  disable_final_validation_for_sdcc: false # disable final validation mechanism of Jade, true or false
```
#### 2.2 Jade Demo Protocol
To run ChainMaker with the Jade Demo Protocol, use the following configuration:
```yaml
scheduler:
  process_type: 1
  algorithm_type: 8
```
#### 2.3 Aria Protocol
To run ChainMaker with the Aria Protocol, use the following configuration:
```yaml
scheduler:
  process_type: 1
  algorithm_type: 6
  batch_size: 160 # set batch size for Aria
  disable_re_ordering_for_aria: false # disable deterministic reordering mechanism for Aria, true or false
```
#### 2.4 Serial
To run ChainMaker with the serial execution, use the following configuration:
```yaml
scheduler:
  process_type: 1
  algorithm_type: 1
```
#### 2.5 OCC
To run the native optimistic concurrency control (OCC)-based non-deterministic concurrency control protocol employed by ChainMaker, use the following configuration:
```yaml
scheduler:
  process_type: 0
  algorithm_type: 0
```
### 3. Run Chainmaker
Once you have selected your configuration, you can start the ChainMaker node.
```bash
cd Jade/scripts/
./cluster_quick_start.sh normal
```
Check whether the process exists.
```bash
ps -ef|grep chainmaker | grep -v grep
```
Check whether the port is listening.
```bash
netstat -lptn | grep 1230
```
### 4. Send transaction workloads to conduct pressure testing.
The program for clients to send transactions is available at:
https://anonymous.4open.science/r/sdk-go-client/README.md

**Note**
During the test, you can monitor the real-time status of ChainMaker by running the following command to track the TPS (Transactions Per Second):
```bash
cd Jade/
tail -f build/release/chainmaker-v2.3.8-wx-org.chainmaker.org/log/system.log | grep -i tps
```
### 5. Performance Statistics
After the benchmark completes, you can use the analysis tools provided by the authors.

**Quick Start**
```bash
cd Jade/tools/
go run analyze_tps.go -type XXX
```
Supported `-type` values:
- `sdcc`: parse Jade TPS logs and output a TPS line chart (with a bar chart)
- `sdccdemo`: parse Jade Demo TPS logs and output a TPS line chart
- `sdccPieChart`: parse Jade's four-phase latency (execution, build+detect, prefix commit, wave re-execution) and output an interactive phase-latency pie chart together with a TPS line chart (`sdcc_piechart.html`)
- `sdccWaveAnalysis`: parse Jade's per-block prefix commit ratio, conflict ratio, and wave count, and output one line chart for each metric (`sdcc_wave_analysis.html`)
- `sdccRedundancy`: parse Jade's redundancy ratio (total executed txs / total txs; equals 1 when conflict-free, grows with conflicts) and output a line chart (`sdcc_redundancy.html`)
- `aria`: parse Aria TPS logs and output a TPS line chart
- `ariaRedundancy`: parse Aria's redundancy execution ratio and output a line chart (`aria_redundancy.html`)
- `serial`: parse Serial TPS logs and output a TPS line chart
- `occ`: parse OCC's pure concurrent-execution TPS (excluding DAG construction) and output a TPS line chart
- `occRedundancy`: parse OCC's redundancy execution ratio and output a line chart (`occ_redundancy.html`)

By default, the tool reads `../build/release/chainmaker-v2.3.8-wx-org.chainmaker.org/log/system.log` (use `-site` to specify another log file).
Note that all TPS types (`sdcc`, `sdccdemo`, `aria`, `serial`, `occ`) write to the same output file `tps_performance_analysis.html`, so rename or move the file between runs if you want to keep multiple results.

After that, please open the generated HTML file in your browser to view the interactive charts.

**Note:** If you wish to conduct the next test case (e.g., a different skew or a different workload), it is recommended to restart the chain before proceeding, as follows:
```bash
cd Jade/scripts
./cluster_quick_stop.sh clean
./cluster_quick_start.sh normal
## Then you can send the next test case using sdk-go-client.
```

**Note:** This open-source version of ChainMaker does not currently support hot-swapping of concurrency control protocols. If you wish to switch the concurrency control protocol, you must first execute the following command to stop the chain, and then return to **Step 2: Modify configuration**.
```bash
cd Jade/scripts
./cluster_quick_stop.sh clean
```

### 6. Stop Chainmaker and Clean Up
Once the testing is complete, use the following commands to stop ChainMaker and clean up relevant data and log files.
```bash
cd Jade/scripts
./cluster_quick_stop.sh clean
```
# Security Note
This repository contains private keys/certificates under `config/` for development/testing environments. Do **NOT** use them in production.
