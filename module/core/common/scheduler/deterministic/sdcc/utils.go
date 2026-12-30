package sdcc

// buildAndDetect 将"写集合并"与"RAW 冲突检测"融合为一趟升序遍历，一次完成原两个阶段的工作，
// 原理：按交易序号升序处理，处理交易 i 时，lastWriter 表中恰好只登记了下标 < i 的写者；
// 且下标按升序写入，每个 key 最后登记的写者即"< i 的最大写者"。故对交易 i 读集中的任一 key，
// 查 lastWriter 命中即构成 RAW 冲突（txStatus[i]=false），命中的写者下标跨读 key 取 max
// 即为 txDependency[i]。检测完读集后，再把交易 i 的写集登记进表（每个写 key 一次赋值）。
func buildAndDetect(execInfos []txExecInfo) ([]bool, []int) {
	n := len(execInfos)

	// 统计写条目总数，作为 lastWriter 的容量 hint（unique key 数的上界），避免 map 扩容 rehash
	totalWrites := 0
	for i := range execInfos {
		if rw := execInfos[i].txRWSet; rw != nil {
			totalWrites += len(rw.TxWrites)
		}
	}

	lastWriter := make(map[string]int, totalWrites) // key -> 该 key 目前已登记的最后一个（即最大下标）写者
	txStatus := make([]bool, n)
	txDependency := make([]int, n)

	for i := range execInfos {
		txStatus[i] = true   // 默认通过检测（无冲突）
		txDependency[i] = -1 // 默认无依赖

		rw := execInfos[i].txRWSet

		// 检测：此时表中只有下标 < i 的写者，lastWriter 命中即"最大前序写者"
		for _, r := range rw.TxReads {
			if w, ok := lastWriter[r.StateKey]; ok {
				txStatus[i] = false
				if w > txDependency[i] {
					txDependency[i] = w // 跨读 key 取序号最大的前序写者
				}
			}
		}

		// 合并：登记本交易的写集，每个写 key 仅一次 map 赋值，因为是在升序串行地遍历交易，当前交易的序号即为最大序号
		for _, w := range rw.TxWrites {
			lastWriter[w.StateKey] = i
		}
	}
	return txStatus, txDependency
}
