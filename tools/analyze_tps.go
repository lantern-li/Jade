package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/go-echarts/go-echarts/v2/charts"
	"github.com/go-echarts/go-echarts/v2/components"
	"github.com/go-echarts/go-echarts/v2/opts"
)

// TPSData 存储解析出的TPS数据
type TPSData struct {
	BlockHeight int
	TotalTxs    int
	TPS         float64
}

// parseOccTpsLogFile 从日志文件中解析纯 OCC TPS 数据（非确定性调度器）
// 日志格式: schedule tx batch finished, block 7461, success 1000, txs execution cost 10ms, dag building cost 2ms, total used 12ms, tps 83333, occ tps 100000
// occ tps = 交易数 / 并发执行(OCC)耗时（timeCostA），不含 DAG 构建耗时。
func parseOccTpsLogFile(logPath string) ([]TPSData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	// 正则表达式匹配: block XXXX, success XXX, ... occ tps XXXX.XXX
	pattern := regexp.MustCompile(`block (\d+), success (\d+),.*occ tps ([\d.]+)`)

	var data []TPSData
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		matches := pattern.FindStringSubmatch(line)

		if len(matches) == 4 {
			blockHeight, _ := strconv.Atoi(matches[1])
			totalTxs, _ := strconv.Atoi(matches[2])
			tps, _ := strconv.ParseFloat(matches[3], 64)

			data = append(data, TPSData{
				BlockHeight: blockHeight,
				TotalTxs:    totalTxs,
				TPS:         tps,
			})
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("读取文件错误: %w", err)
	}

	return data, nil
}

// parseSerialLogFile 从日志文件中解析TPS数据（Serial调度器）
// 日志格式: [Serial] schedule tx batch finished, blockheight XXX, success XXX, ..., tps XXX.XXX
func parseSerialLogFile(logPath string) ([]TPSData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(`\[Serial\] schedule tx batch finished, blockheight (\d+), success (\d+),.*tps ([\d.]+)`)

	var data []TPSData
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		matches := pattern.FindStringSubmatch(line)
		if len(matches) == 4 {
			blockHeight, _ := strconv.Atoi(matches[1])
			totalTxs, _ := strconv.Atoi(matches[2])
			tps, _ := strconv.ParseFloat(matches[3], 64)
			data = append(data, TPSData{
				BlockHeight: blockHeight,
				TotalTxs:    totalTxs,
				TPS:         tps,
			})
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("读取文件错误: %w", err)
	}

	return data, nil
}

// parseAriaLogFile 从日志文件中解析TPS数据（Aria调度器）
// 日志格式: Aria schedule completed after X rounds, total time=XXms,
// total txs=XXX, total executed txs=XXX, TPS=XXX.XX, average commit rate=XX.XX%, blockheight=XXX
func parseAriaLogFile(logPath string) ([]TPSData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(`Aria schedule completed after \d+ rounds,.*total txs=(\d+),(?: total executed txs=\d+,)? TPS=([\d.]+), average commit rate=[\d.]+%, blockheight=(\d+)`)

	var data []TPSData
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		matches := pattern.FindStringSubmatch(line)

		if len(matches) == 4 {
			totalTxs, _ := strconv.Atoi(matches[1])
			tps, _ := strconv.ParseFloat(matches[2], 64)
			blockHeight, _ := strconv.Atoi(matches[3])

			data = append(data, TPSData{
				BlockHeight: blockHeight,
				TotalTxs:    totalTxs,
				TPS:         tps,
			})
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("读取文件错误: %w", err)
	}

	return data, nil
}

// RedundancyData 存储区块高度与冗余执行比数据（Aria / SDCC 共用）
type RedundancyData struct {
	BlockHeight      int
	TotalTxs         int
	TotalExecutedTxs int
	RedundancyRatio  float64 // totalExecutedTxs / totalTxs
}

// parseRedundancyLog 解析包含 "total txs=X, total executed txs=Y" 字段对的调度器完成日志，
// 逐块计算冗余执行比。lineAnchor 用于定位该调度器的完成日志行
// （如 "Aria schedule completed"、"SDCC schedule completed,"）。
// 冗余执行比 = total executed txs / total txs（完全无冲突时等于 1，随冲突增加而大于 1）。
func parseRedundancyLog(logPath, lineAnchor string) ([]RedundancyData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(regexp.QuoteMeta(lineAnchor) + `.*total txs=(\d+), total executed txs=(\d+), TPS=[\d.]+,.*blockheight=(\d+)`)

	var data []RedundancyData
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		matches := pattern.FindStringSubmatch(scanner.Text())
		if len(matches) != 4 {
			continue
		}

		totalTxs, _ := strconv.Atoi(matches[1])
		totalExecutedTxs, _ := strconv.Atoi(matches[2])
		blockHeight, _ := strconv.Atoi(matches[3])
		if totalTxs <= 0 {
			continue // 防御除零（正常日志不会出现）
		}
		data = append(data, RedundancyData{
			BlockHeight:      blockHeight,
			TotalTxs:         totalTxs,
			TotalExecutedTxs: totalExecutedTxs,
			RedundancyRatio:  float64(totalExecutedTxs) / float64(totalTxs),
		})
	}
	return data, scanner.Err()
}

// parseAriaRedundancy 解析 Aria 的冗余执行比数据。
// 日志格式: Aria schedule completed after X rounds, total time=XXms,
// total txs=XXX, total executed txs=XXX, TPS=XXX.XX, average commit rate=XX.XX%, blockheight=XXX
func parseAriaRedundancy(logPath string) ([]RedundancyData, error) {
	return parseRedundancyLog(logPath, "Aria schedule completed")
}

// parseSdccRedundancy 解析 SDCC 的冗余执行比数据（需包含 total executed txs 字段的新版日志）。
// 日志格式: SDCC schedule completed, ..., total txs=XXX, total executed txs=XXX, TPS=XXX.XX, blockheight=XXX
// 注意锚点含尾逗号，避免误匹配 "SDCCDemo schedule completed"。
func parseSdccRedundancy(logPath string) ([]RedundancyData, error) {
	return parseRedundancyLog(logPath, "SDCC schedule completed,")
}

// parseOccRedundancy 解析 OCC（默认 TxScheduler）的冗余执行比数据。
// 日志格式: schedule tx batch finished, block X, success Y, ..., tps A, occ tps B, total executed txs Z
// 分母取 success（成功落块的交易数），与 Aria/SDCC 的 total txs（提交数）口径一致。
// 注意：快速调度的串行路径日志为 "block:X, serial, save, ..."（block 后无空格），天然不会被匹配。
func parseOccRedundancy(logPath string) ([]RedundancyData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(`schedule tx batch finished, block (\d+), success (\d+),.*total executed txs (\d+)`)

	var data []RedundancyData
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		matches := pattern.FindStringSubmatch(scanner.Text())
		if len(matches) != 4 {
			continue
		}

		blockHeight, _ := strconv.Atoi(matches[1])
		totalTxs, _ := strconv.Atoi(matches[2])
		totalExecutedTxs, _ := strconv.Atoi(matches[3])
		if totalTxs <= 0 {
			continue // 防御除零（正常日志不会出现）
		}
		data = append(data, RedundancyData{
			BlockHeight:      blockHeight,
			TotalTxs:         totalTxs,
			TotalExecutedTxs: totalExecutedTxs,
			RedundancyRatio:  float64(totalExecutedTxs) / float64(totalTxs),
		})
	}
	return data, scanner.Err()
}

// createRedundancyLineChart 创建 blockheight vs 冗余执行比折线图
func createRedundancyLineChart(data []RedundancyData, schedulerName string) *charts.Line {
	line := charts.NewLine()
	line.SetGlobalOptions(
		charts.WithTitleOpts(opts.Title{
			Title:    fmt.Sprintf("%s 调度器: Block Height vs Redundant Execution Ratio", schedulerName),
			Subtitle: "冗余执行比 = total executed txs / total txs（完全无冲突时为 1）",
		}),
		charts.WithTooltipOpts(opts.Tooltip{}),
		charts.WithLegendOpts(opts.Legend{}),
		charts.WithDataZoomOpts(opts.DataZoom{Type: "slider", Start: 0, End: 100}),
		charts.WithYAxisOpts(opts.YAxis{Name: "Redundant Execution Ratio"}),
	)

	xAxis := make([]string, len(data))
	items := make([]opts.LineData, len(data))
	for i, d := range data {
		xAxis[i] = fmt.Sprintf("%d", d.BlockHeight)
		items[i] = opts.LineData{Value: d.RedundancyRatio}
	}

	line.SetXAxis(xAxis).
		AddSeries("Redundant Execution Ratio", items).
		SetSeriesOptions(
			charts.WithMarkLineNameTypeItemOpts(opts.MarkLineNameTypeItem{Name: "平均值", Type: "average"}),
		)
	return line
}

// runRedundancyAnalysis 统计冗余执行比并生成折线图，供 ariaRedundancy / sdccRedundancy 分支共用。
// 同时打印两种口径：逐块平均（每个区块等权，绘图取数用）与汇总口径（总执行 ÷ 总提交）。
func runRedundancyAnalysis(schedulerName, outputPath string, data []RedundancyData) {
	fmt.Printf("成功解析 %d 条记录\n", len(data))

	var sumRatio, minRatio, maxRatio float64
	var sumExecuted, sumTxs int
	for i, d := range data {
		r := d.RedundancyRatio
		sumRatio += r
		sumExecuted += d.TotalExecutedTxs
		sumTxs += d.TotalTxs
		if i == 0 || r < minRatio {
			minRatio = r
		}
		if i == 0 || r > maxRatio {
			maxRatio = r
		}
	}
	fmt.Printf("冗余执行比 (total executed txs / total txs):\n")
	fmt.Printf("  逐块平均: %.4f (最小 %.4f, 最大 %.4f)\n", sumRatio/float64(len(data)), minRatio, maxRatio)
	fmt.Printf("  汇总口径: 总执行 %d 笔 / 总提交 %d 笔 = %.4f\n", sumExecuted, sumTxs, float64(sumExecuted)/float64(sumTxs))

	page := components.NewPage()
	page.AddCharts(createRedundancyLineChart(data, schedulerName))
	f, err := os.Create(outputPath)
	if err != nil {
		fmt.Printf("创建输出文件失败: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()
	if err = page.Render(f); err != nil {
		fmt.Printf("渲染图表失败: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("图表已保存至: %s\n", outputPath)
}

// SdccWaveData 存储 SDCC 每块的前缀提交、冲突交易与波次/链深数据
type SdccWaveData struct {
	BlockHeight        int
	TotalTxs           int
	PrefixCommittedTxs int
	ConflictTxs        int
	WaveCount          int // triggerReExecution 实际调用次数（非空波）
	PrefixRatio        float64
	ConflictRatio      float64
}

// parseSdccWaveAnalysis 解析 SDCC 的前缀提交数、冲突交易数与波次数。
// 日志格式: SDCC schedule completed, ..., TPS=XXX.XX, prefix committed txs=A, conflict txs=B,
// wave count=C, blockheight=D（需包含这些字段的新版日志）。
func parseSdccWaveAnalysis(logPath string) ([]SdccWaveData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(`SDCC schedule completed,.*total txs=(\d+),.*prefix committed txs=(\d+), conflict txs=(\d+), wave count=(\d+), blockheight=(\d+)`)

	var data []SdccWaveData
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		matches := pattern.FindStringSubmatch(scanner.Text())
		if len(matches) != 6 { // 全匹配 + 5 个捕获组
			continue
		}

		totalTxs, _ := strconv.Atoi(matches[1])
		prefixCommittedTxs, _ := strconv.Atoi(matches[2])
		conflictTxs, _ := strconv.Atoi(matches[3])
		waveCount, _ := strconv.Atoi(matches[4])
		blockHeight, _ := strconv.Atoi(matches[5])
		if totalTxs <= 0 {
			continue // 防御除零
		}
		data = append(data, SdccWaveData{
			BlockHeight:        blockHeight,
			TotalTxs:           totalTxs,
			PrefixCommittedTxs: prefixCommittedTxs,
			ConflictTxs:        conflictTxs,
			WaveCount:          waveCount,
			PrefixRatio:        float64(prefixCommittedTxs) / float64(totalTxs),
			ConflictRatio:      float64(conflictTxs) / float64(totalTxs),
		})
	}
	return data, scanner.Err()
}

// createSdccWaveAnalysisCharts 创建前缀提交比、冲突占比、波次数随区块高度变化的折线图。
func createSdccWaveAnalysisCharts(data []SdccWaveData) (*charts.Line, *charts.Line, *charts.Line) {
	xAxis := make([]string, len(data))
	prefixItems := make([]opts.LineData, len(data))
	conflictItems := make([]opts.LineData, len(data))
	waveItems := make([]opts.LineData, len(data))
	for i, d := range data {
		xAxis[i] = fmt.Sprintf("%d", d.BlockHeight)
		prefixItems[i] = opts.LineData{Value: d.PrefixRatio}
		conflictItems[i] = opts.LineData{Value: d.ConflictRatio}
		waveItems[i] = opts.LineData{Value: d.WaveCount}
	}

	newChart := func(title, subtitle, yAxisName, seriesName string, items []opts.LineData) *charts.Line {
		line := charts.NewLine()
		line.SetGlobalOptions(
			charts.WithTitleOpts(opts.Title{Title: title, Subtitle: subtitle}),
			charts.WithTooltipOpts(opts.Tooltip{}),
			charts.WithLegendOpts(opts.Legend{}),
			charts.WithDataZoomOpts(opts.DataZoom{Type: "slider", Start: 0, End: 100}),
			charts.WithYAxisOpts(opts.YAxis{Name: yAxisName}),
		)
		line.SetXAxis(xAxis).
			AddSeries(seriesName, items).
			SetSeriesOptions(charts.WithMarkLineNameTypeItemOpts(opts.MarkLineNameTypeItem{Name: "平均值", Type: "average"}))
		return line
	}

	prefixChart := newChart("SDCC: Block Height vs Prefix Commit Ratio", "贪心前缀提交的交易占比", "Prefix Commit Ratio", "PrefixRatio", prefixItems)
	conflictChart := newChart("SDCC: Block Height vs Conflict Ratio", "冲突交易（txStatus=false）占比", "Conflict Ratio", "ConflictRatio", conflictItems)
	waveChart := newChart("SDCC: Block Height vs Wave Count", "triggerReExecution 实际调用次数（非空波）", "Wave Count", "WaveCount", waveItems)
	return prefixChart, conflictChart, waveChart
}

// runSdccWaveAnalysis 统计并输出前缀提交比、冲突占比与波次数，并生成折线图。
func runSdccWaveAnalysis(outputPath string, data []SdccWaveData) {
	fmt.Printf("成功解析 %d 条记录\n", len(data))

	var sumPrefixRatio, minPrefixRatio, maxPrefixRatio float64
	var sumConflictRatio, minConflictRatio, maxConflictRatio float64
	var sumWave, minWave, maxWave int
	var sumPrefix, sumConflict, sumTotal int
	for i, d := range data {
		sumPrefixRatio += d.PrefixRatio
		sumConflictRatio += d.ConflictRatio
		sumWave += d.WaveCount
		sumPrefix += d.PrefixCommittedTxs
		sumConflict += d.ConflictTxs
		sumTotal += d.TotalTxs
		if i == 0 || d.PrefixRatio < minPrefixRatio {
			minPrefixRatio = d.PrefixRatio
		}
		if i == 0 || d.PrefixRatio > maxPrefixRatio {
			maxPrefixRatio = d.PrefixRatio
		}
		if i == 0 || d.ConflictRatio < minConflictRatio {
			minConflictRatio = d.ConflictRatio
		}
		if i == 0 || d.ConflictRatio > maxConflictRatio {
			maxConflictRatio = d.ConflictRatio
		}
		if i == 0 || d.WaveCount < minWave {
			minWave = d.WaveCount
		}
		if i == 0 || d.WaveCount > maxWave {
			maxWave = d.WaveCount
		}
	}
	n := float64(len(data))
	fmt.Printf("前缀提交比 (prefix committed txs / total txs):\n")
	fmt.Printf("  逐块平均: %.4f (最小 %.4f, 最大 %.4f)\n", sumPrefixRatio/n, minPrefixRatio, maxPrefixRatio)
	fmt.Printf("  汇总口径: 前缀提交 %d 笔 / 总提交 %d 笔 = %.4f\n", sumPrefix, sumTotal, float64(sumPrefix)/float64(sumTotal))
	fmt.Printf("冲突交易占比 (conflict txs / total txs):\n")
	fmt.Printf("  逐块平均: %.4f (最小 %.4f, 最大 %.4f)\n", sumConflictRatio/n, minConflictRatio, maxConflictRatio)
	fmt.Printf("  汇总口径: 冲突 %d 笔 / 总提交 %d 笔 = %.4f\n", sumConflict, sumTotal, float64(sumConflict)/float64(sumTotal))
	fmt.Printf("波次数 (wave count): 平均 %.2f (最小 %d, 最大 %d)\n", float64(sumWave)/n, minWave, maxWave)

	page := components.NewPage()
	page.AddCharts(createSdccWaveAnalysisCharts(data))
	f, err := os.Create(outputPath)
	if err != nil {
		fmt.Printf("创建输出文件失败: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()
	if err = page.Render(f); err != nil {
		fmt.Printf("渲染图表失败: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("图表已保存至: %s\n", outputPath)
}

// parseSdccDemoLogFile 从日志文件中解析TPS数据（SdccDemo调度器）
// 日志格式: SDCCDemo schedule completed, total time=XXms, total txs=XXX, TPS=XXX.XX, blockheight=XXX
func parseSdccDemoLogFile(logPath string) ([]TPSData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(`SDCCDemo schedule completed, total time=[\d.]+(?:ns|µs|ms|s), total txs=(\d+), TPS=([\d.]+), blockheight=(\d+)`)

	var data []TPSData
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		matches := pattern.FindStringSubmatch(line)

		if len(matches) == 4 {
			totalTxs, _ := strconv.Atoi(matches[1])
			tps, _ := strconv.ParseFloat(matches[2], 64)
			blockHeight, _ := strconv.Atoi(matches[3])

			data = append(data, TPSData{
				BlockHeight: blockHeight,
				TotalTxs:    totalTxs,
				TPS:         tps,
			})
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("读取文件错误: %w", err)
	}

	return data, nil
}

// parseSdccLogFile 从日志文件中解析TPS数据（SDCC调度器）
// 日志格式: SDCC schedule completed, total time=XXms, exec time=XXms, build+detect time=XXms, prefix commit time=XXms, wave re-execution time=XXms, total txs=XXX, TPS=XXX.XX, blockheight=XXX
func parseSdccLogFile(logPath string) ([]TPSData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	// The timing fields after build+detect, the total executed txs field and the
	// wave-analysis fields (prefix committed txs / conflict txs / wave count)
	// were added to the SDCC log in later versions. Keep them optional so logs from all
	// versions can be read.
	pattern := regexp.MustCompile(`SDCC schedule completed, total time=[^,]+, exec time=[^,]+, build\+detect time=[^,]+,(?: prefix commit time=[^,]+, wave re-execution time=[^,]+,)? total txs=(\d+),(?: total executed txs=\d+,)? TPS=([\d.]+),(?: prefix committed txs=\d+, conflict txs=\d+, wave count=\d+,)? blockheight=(\d+)`)

	var data []TPSData
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		matches := pattern.FindStringSubmatch(line)

		if len(matches) == 4 {
			totalTxs, _ := strconv.Atoi(matches[1])
			tps, _ := strconv.ParseFloat(matches[2], 64)
			blockHeight, _ := strconv.Atoi(matches[3])

			data = append(data, TPSData{
				BlockHeight: blockHeight,
				TotalTxs:    totalTxs,
				TPS:         tps,
			})
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("读取文件错误: %w", err)
	}

	return data, nil
}

// SdccPhaseTimeData 存储 SDCC 四个阶段的耗时数据。
type SdccPhaseTimeData struct {
	BlockHeight         int
	ExecTime            float64 // ms
	BuildDetectTime     float64
	PrefixCommitTime    float64
	WaveReExecutionTime float64
}

// parseSdccPhaseTime 从 SDCC schedule completed 日志中解析四个阶段的耗时。
func parseSdccPhaseTime(logPath string) ([]SdccPhaseTimeData, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, fmt.Errorf("无法打开日志文件: %w", err)
	}
	defer file.Close()

	pattern := regexp.MustCompile(
		`SDCC schedule completed, total time=[^,]+, exec time=([^,]+), ` +
			`build\+detect time=([^,]+), prefix commit time=([^,]+), ` +
			`wave re-execution time=([^,]+), total txs=\d+,(?: total executed txs=\d+,)? TPS=[\d.]+,(?: prefix committed txs=\d+, conflict txs=\d+, wave count=\d+,)? blockheight=(\d+)`,
	)

	var data []SdccPhaseTimeData
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		matches := pattern.FindStringSubmatch(scanner.Text())
		if len(matches) != 6 {
			continue
		}

		blockHeight, _ := strconv.Atoi(matches[5])
		data = append(data, SdccPhaseTimeData{
			BlockHeight:         blockHeight,
			ExecTime:            parseDurationMs(matches[1]),
			BuildDetectTime:     parseDurationMs(matches[2]),
			PrefixCommitTime:    parseDurationMs(matches[3]),
			WaveReExecutionTime: parseDurationMs(matches[4]),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("读取文件错误: %w", err)
	}
	return data, nil
}

// parseDurationMs 将 Go duration 字符串解析为毫秒
func parseDurationMs(s string) float64 {
	// 支持 ns, µs, ms, s
	if len(s) == 0 {
		return 0
	}
	if s[len(s)-2:] == "ms" {
		v, _ := strconv.ParseFloat(s[:len(s)-2], 64)
		return v
	}
	if len(s) >= 3 && s[len(s)-3:] == "µs" {
		v, _ := strconv.ParseFloat(s[:len(s)-3], 64)
		return v / 1000
	}
	if len(s) >= 2 && s[len(s)-2:] == "ns" {
		v, _ := strconv.ParseFloat(s[:len(s)-2], 64)
		return v / 1e6
	}
	if s[len(s)-1:] == "s" {
		v, _ := strconv.ParseFloat(s[:len(s)-1], 64)
		return v * 1000
	}
	return 0
}

// createInteractiveSdccPieChartHTML 生成 SDCC 四阶段耗时饼图及 TPS 折线图。
func createInteractiveSdccPieChartHTML(phaseData []SdccPhaseTimeData, tpsData []TPSData, outputPath string) error {
	var phaseBuf strings.Builder
	phaseBuf.WriteString("[")
	for i, d := range phaseData {
		if i > 0 {
			phaseBuf.WriteString(",")
		}
		fmt.Fprintf(&phaseBuf, `{"blockHeight":%d,"p1":%f,"p2":%f,"p3":%f,"p4":%f}`,
			d.BlockHeight, d.ExecTime, d.BuildDetectTime, d.PrefixCommitTime, d.WaveReExecutionTime)
	}
	phaseBuf.WriteString("]")

	var tpsBuf strings.Builder
	tpsBuf.WriteString("[")
	for i, d := range tpsData {
		if i > 0 {
			tpsBuf.WriteString(",")
		}
		fmt.Fprintf(&tpsBuf, `{"blockHeight":%d,"tps":%f}`, d.BlockHeight, d.TPS)
	}
	tpsBuf.WriteString("]")

	html := fmt.Sprintf(`<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>SDCC 阶段耗时分析</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>
<style>body{margin:0;padding:16px;font-family:sans-serif}#pieChart{width:100%%;height:420px}#lineChart{width:100%%;height:320px;margin-top:16px}</style>
</head><body><div id="pieChart"></div><div id="lineChart"></div><script>
var phaseData=%s, tpsData=%s;
var names=["Exec","Build+Detect","Prefix Commit","Wave Re-execution"], keys=["p1","p2","p3","p4"];
var pie=echarts.init(document.getElementById('pieChart')), line=echarts.init(document.getElementById('lineChart'));
function pieData(start,end){var sums=[0,0,0,0], count=0; for(var i=start;i<=end&&i<phaseData.length;i++){for(var j=0;j<4;j++)sums[j]+=phaseData[i][keys[j]];count++;} if(!count)return []; return names.map(function(n,j){var v=sums[j]/count;return{name:n+'('+v.toFixed(3)+'ms)',value:v};});}
function update(start,end){var total=phaseData.length, a=Math.max(0,Math.round(start/100*total)), b=Math.min(total-1,Math.round(end/100*total)-1);if(a>b)return;pie.setOption({title:{text:'SDCC 四阶段平均耗时分布',subtext:'区块索引 '+a+' ~ '+b+'，共 '+(b-a+1)+' 个区块',left:'center'},series:[{data:pieData(a,b)}]});}
pie.setOption({tooltip:{formatter:'{b}: {d}%%'},legend:{orient:'vertical',right:'5%%',top:'20%%'},series:[{type:'pie',radius:'60%%',center:['40%%','55%%'],data:pieData(0,phaseData.length-1),label:{formatter:'{b}'}}]});
line.setOption({title:{text:'SDCC TPS 折线图',left:'center'},tooltip:{trigger:'axis'},xAxis:{type:'category',data:tpsData.map(function(d){return String(d.blockHeight);}),name:'Block Height'},yAxis:{type:'value',name:'TPS'},dataZoom:[{type:'slider',start:0,end:100,bottom:10},{type:'inside',start:0,end:100}],series:[{name:'TPS',type:'line',data:tpsData.map(function(d){return d.tps;}),smooth:true,markLine:{data:[{type:'average',name:'平均值'}]}}]});
line.on('datazoom',function(p){var z=p.batch?p.batch[0]:p;update(z.start===undefined?0:z.start,z.end===undefined?100:z.end);});
window.addEventListener('resize',function(){pie.resize();line.resize();});
</script></body></html>`, phaseBuf.String(), tpsBuf.String())

	if err := os.WriteFile(outputPath, []byte(html), 0o644); err != nil {
		return fmt.Errorf("创建输出文件失败: %w", err)
	}
	return nil
}

// calculateStats 计算统计信息
func calculateStats(data []TPSData) {
	if len(data) == 0 {
		return
	}

	minTPS := data[0].TPS
	maxTPS := data[0].TPS
	sumTPS := 0.0
	minTxs := data[0].TotalTxs
	maxTxs := data[0].TotalTxs

	for _, d := range data {
		if d.TPS < minTPS {
			minTPS = d.TPS
		}
		if d.TPS > maxTPS {
			maxTPS = d.TPS
		}
		sumTPS += d.TPS

		if d.TotalTxs < minTxs {
			minTxs = d.TotalTxs
		}
		if d.TotalTxs > maxTxs {
			maxTxs = d.TotalTxs
		}
	}

	avgTPS := sumTPS / float64(len(data))

	fmt.Println("============================================================")
	fmt.Println("性能统计信息")
	fmt.Println("============================================================")
	fmt.Printf("总块数: %d\n", len(data))
	fmt.Printf("块高度范围: %d - %d\n", data[0].BlockHeight, data[len(data)-1].BlockHeight)
	fmt.Printf("总交易数范围: %d - %d\n", minTxs, maxTxs)
	fmt.Println("\nTPS 统计:")
	fmt.Printf("  最小 TPS: %.2f\n", minTPS)
	fmt.Printf("  最大 TPS: %.2f\n", maxTPS)
	fmt.Printf("  平均 TPS: %.2f\n", avgTPS)
	fmt.Println("============================================================\n")
}

// createLineChart 创建BlockHeight vs TPS折线图
func createLineChart(data []TPSData, schedulerName string) *charts.Line {
	line := charts.NewLine()

	// 设置全局选项
	line.SetGlobalOptions(
		charts.WithTitleOpts(opts.Title{
			Title:    fmt.Sprintf("%s调度器性能分析: Block Height vs TPS", schedulerName),
			Subtitle: "区块高度与TPS的关系",
		}),
		charts.WithTooltipOpts(opts.Tooltip{}),
		charts.WithLegendOpts(opts.Legend{}),
		charts.WithDataZoomOpts(opts.DataZoom{
			Type:  "slider",
			Start: 0,
			End:   100,
		}),
	)

	// 准备X轴数据（block height）
	xAxis := make([]string, len(data))
	for i, d := range data {
		xAxis[i] = fmt.Sprintf("%d", d.BlockHeight)
	}

	// 准备Y轴数据（TPS）
	tpsItems := make([]opts.LineData, len(data))
	for i, d := range data {
		tpsItems[i] = opts.LineData{Value: d.TPS}
	}

	line.SetXAxis(xAxis).
		AddSeries("TPS", tpsItems).
		SetSeriesOptions(
			charts.WithMarkLineNameTypeItemOpts(opts.MarkLineNameTypeItem{
				Name: "平均值",
				Type: "average",
			}),
		)

	return line
}

// createBarChart 创建TPS分布柱状图
func createBarChart(data []TPSData, schedulerName string) *charts.Bar {
	bar := charts.NewBar()

	bar.SetGlobalOptions(
		charts.WithTitleOpts(opts.Title{
			Title:    fmt.Sprintf("%s调度器性能分析: TPS趋势", schedulerName),
			Subtitle: "按区块高度显示TPS变化",
		}),
		charts.WithTooltipOpts(opts.Tooltip{}),
		charts.WithLegendOpts(opts.Legend{}),
		charts.WithDataZoomOpts(opts.DataZoom{
			Type:  "slider",
			Start: 0,
			End:   100,
		}),
	)

	// 准备X轴数据（block height）
	xAxis := make([]string, len(data))
	for i, d := range data {
		xAxis[i] = fmt.Sprintf("%d", d.BlockHeight)
	}

	// 准备Y轴数据（TPS）
	tpsItems := make([]opts.BarData, len(data))
	for i, d := range data {
		tpsItems[i] = opts.BarData{Value: d.TPS}
	}

	bar.SetXAxis(xAxis).
		AddSeries("TPS", tpsItems)

	return bar
}

func main() {
	// 命令行参数
	schedulerType := flag.String("type", "sdcc", "调度器类型: sdcc, sdccdemo, sdccPieChart, sdccWaveAnalysis, sdccRedundancy, aria, ariaRedundancy, serial, occ 或 occRedundancy")
	site := flag.String("site", "system.log", "日志文件名，默认 system.log")
	flag.Parse()

	logFile := filepath.Join("..", "build", "release", "chainmaker-v2.3.8-wx-org.chainmaker.org", "log", *site)
	var schedulerName string
	var data []TPSData
	var err error

	// ariaRedundancy / sdccRedundancy 单独处理：解析冗余执行比并绘图。
	// 冗余执行比 = total executed txs / total txs（完全无冲突时等于 1，冲突越多越大）。
	if *schedulerType == "ariaRedundancy" {
		fmt.Printf("正在解析 Aria 冗余执行比数据: %s\n", logFile)
		data, err2 := parseAriaRedundancy(logFile)
		if err2 != nil {
			fmt.Printf("错误: %v\n", err2)
			os.Exit(1)
		}
		if len(data) == 0 {
			fmt.Println("警告: 未找到 Aria total executed txs 数据")
			os.Exit(1)
		}
		runRedundancyAnalysis("Aria", "aria_redundancy.html", data)
		return
	}

	if *schedulerType == "sdccRedundancy" {
		fmt.Printf("正在解析 SDCC 冗余执行比数据: %s\n", logFile)
		data, err2 := parseSdccRedundancy(logFile)
		if err2 != nil {
			fmt.Printf("错误: %v\n", err2)
			os.Exit(1)
		}
		if len(data) == 0 {
			fmt.Println("警告: 未找到 SDCC total executed txs 数据（请使用包含该字段的新版 SDCC 日志）")
			os.Exit(1)
		}
		runRedundancyAnalysis("SDCC", "sdcc_redundancy.html", data)
		return
	}

	if *schedulerType == "sdccWaveAnalysis" {
		fmt.Printf("正在解析 SDCC 波次分析数据: %s\n", logFile)
		data, err2 := parseSdccWaveAnalysis(logFile)
		if err2 != nil {
			fmt.Printf("错误: %v\n", err2)
			os.Exit(1)
		}
		if len(data) == 0 {
			fmt.Println("警告: 未找到 SDCC prefix committed txs / conflict txs / wave count 数据（请使用包含这些字段的新版 SDCC 日志）")
			os.Exit(1)
		}
		runSdccWaveAnalysis("sdcc_wave_analysis.html", data)
		return
	}

	if *schedulerType == "occRedundancy" {
		fmt.Printf("正在解析 OCC 冗余执行比数据: %s\n", logFile)
		data, err2 := parseOccRedundancy(logFile)
		if err2 != nil {
			fmt.Printf("错误: %v\n", err2)
			os.Exit(1)
		}
		if len(data) == 0 {
			fmt.Println("警告: 未找到 OCC total executed txs 数据（请使用包含该字段的新版 OCC 日志）")
			os.Exit(1)
		}
		runRedundancyAnalysis("OCC", "occ_redundancy.html", data)
		return
	}

	// sdccPieChart 单独处理：绘制 SDCC 四阶段耗时饼图 + TPS 折线图。
	if *schedulerType == "sdccPieChart" {
		fmt.Printf("正在解析阶段耗时 (SDCC PieChart): %s\n", logFile)
		phaseData, err2 := parseSdccPhaseTime(logFile)
		if err2 != nil {
			fmt.Printf("错误: %v\n", err2)
			os.Exit(1)
		}
		if len(phaseData) == 0 {
			fmt.Println("警告: 未找到 SDCC 阶段耗时数据")
			os.Exit(1)
		}
		fmt.Printf("正在解析 SDCC TPS 数据: %s\n", logFile)
		tpsData, err3 := parseSdccLogFile(logFile)
		if err3 != nil {
			fmt.Printf("错误: %v\n", err3)
			os.Exit(1)
		}
		fmt.Printf("成功解析 %d 条阶段耗时记录, %d 条TPS记录\n", len(phaseData), len(tpsData))
		outputPath := filepath.Join("sdcc_piechart.html")
		if err4 := createInteractiveSdccPieChartHTML(phaseData, tpsData, outputPath); err4 != nil {
			fmt.Printf("生成HTML失败: %v\n", err4)
			os.Exit(1)
		}
		fmt.Printf("图表已保存至: %s\n", outputPath)
		return
	}

	// 根据调度器类型选择不同的解析函数
	switch *schedulerType {
	case "occ":
		schedulerName = "OCC"
		fmt.Printf("正在解析日志文件 (OCC 纯并发执行 TPS，不含 DAG 构建): %s\n", logFile)
		data, err = parseOccTpsLogFile(logFile)
	case "aria":
		schedulerName = "Aria"
		fmt.Printf("正在解析日志文件 (Aria): %s\n", logFile)
		data, err = parseAriaLogFile(logFile)
	case "serial":
		schedulerName = "Serial"
		fmt.Printf("正在解析日志文件 (Serial): %s\n", logFile)
		data, err = parseSerialLogFile(logFile)
	case "sdccdemo":
		schedulerName = "SdccDemo"
		fmt.Printf("正在解析日志文件 (SdccDemo): %s\n", logFile)
		data, err = parseSdccDemoLogFile(logFile)
	case "sdcc":
		schedulerName = "SDCC"
		fmt.Printf("正在解析日志文件 (SDCC): %s\n", logFile)
		data, err = parseSdccLogFile(logFile)
	default:
		fmt.Printf("错误: 未知的调度器类型 %q，支持的类型: sdcc, sdccdemo, sdccPieChart, sdccWaveAnalysis, sdccRedundancy, aria, ariaRedundancy, serial, occ, occRedundancy\n", *schedulerType)
		os.Exit(1)
	}

	if err != nil {
		fmt.Printf("错误: %v\n", err)
		os.Exit(1)
	}

	if len(data) == 0 {
		fmt.Println("警告: 未找到TPS数据")
		os.Exit(1)
	}

	fmt.Printf("成功解析 %d 条TPS记录\n\n", len(data))

	// 打印统计信息
	calculateStats(data)

	// 创建图表
	page := components.NewPage()
	page.AddCharts(
		createLineChart(data, schedulerName),
		createBarChart(data, schedulerName),
	)

	// 保存HTML文件
	outputPath := filepath.Join("tps_performance_analysis.html")
	f, err := os.Create(outputPath)
	if err != nil {
		fmt.Printf("创建输出文件失败: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	if err := page.Render(f); err != nil {
		fmt.Printf("渲染图表失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("图表已保存至: %s\n", outputPath)
	fmt.Println("请在浏览器中打开此HTML文件查看交互式图表")
	fmt.Println("\n分析完成!")
}
