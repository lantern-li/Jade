package sdcc

import (
	"bytes"
	"sync"
	"sync/atomic"

	"chainmaker.org/chainmaker-go/module/core/common/scheduler/deterministic"
	commonPb "chainmaker.org/chainmaker/pb-go/v2/common"
	"chainmaker.org/chainmaker/protocol/v2"
)

type reExecStatus int

const (
	reExecNone reExecStatus = iota // 没重执行
	reExecDone                     // 重执行完成
)

type scheduler struct {
	txStatus     []bool // 原始的冲突检测结果
	txDependency []int  // 每笔冲突交易所依赖的前序交易中序号最大的哪一个

	// txBlocked 是 txDependency 的反向索引（邻接表）：
	// txBlocked[i] 表示"交易 i 阻塞了后面的哪几笔交易"，即所有以 i 作为最大依赖的交易下标列表。
	// 在 newScheduler 时由 txDependency 一次性生成，供 trigger 直接查表触发，无需每次全量扫描。
	txBlocked [][]int

	counter             int // 用于表示当前已成功提交了几笔交易 todo 这里有必要上原子计数器吗？ 不需要，在前缀提交中，是串行增长的。handle函数中也是在持有锁的情况下串行增长的。
	txReExecutionStatus []reExecStatus

	// reExecCount 统计本批交易的重执行总次数（波次重执行 + 终局验证失败的就地重执行），
	// 用于计算冗余执行比 totalExecutedTxs/totalTxs。triggerReExecution 会被多个 handle
	// goroutine 并发调用（持锁提交、放锁后才触发下一波），故用 atomic 保护。
	reExecCount int64

	// waveCount 统计 triggerReExecution 的实际调用次数（仅统计真正发生重执行的非空波，
	// 完全无冲突时为 0）。该值 ≥ 静态依赖链深度：分支链的多个 handle 会各自触发新波，
	// 且与 goroutine 完成顺序有关。与 reExecCount 同理，用 atomic 保护。
	waveCount int64

	// mu 保护调度临界区：counter 推进、写集落库(ApplyWritesToWriteTable)、txReExecutionStatus 读写等。
	// handle 会被多个重执行 goroutine 并发调用，必须串行化这段临界区。
	// 注意：调用 triggerReExecution（内部 wg.Wait）前必须先释放锁，否则会与子 goroutine 抢锁而死锁。
	mu sync.Mutex

	// enableFinalValidation 控制终局时是否用 snapshot 写表对读集做验证（及失败时的边界重执行）。
	// 仅当确定合约交易读写的 key 集合不随状态取值变化（静态可推断）时才可关闭：
	// 此时分析阶段得到的依赖关系始终精确，波次重执行必读到终值，验证恒通过，关闭只是省去临界区内的验证开销。
	// 若合约存在随取值动态变化的 key，关闭验证会静默提交错误状态，必须保持开启。
	enableFinalValidation bool

	// 重执行所需的执行上下文（由 newScheduler 注入）
	execInfos []txExecInfo                  // 本批交易的执行结果，重执行会原地覆盖对应槽位
	snapshot  protocol.Snapshot             // 交易执行/落库所在的 snapshot（writeTable 已含前序提交）
	block     *commonPb.Block               // 当前区块
	vmHelper  *deterministic.CommonVMHelper // 共享的 VM 执行器
	log       protocol.Logger               // 日志器（由 SDCCScheduler 注入）
}

func newScheduler(txStatus []bool, txDependency []int, execInfos []txExecInfo, snapshot protocol.Snapshot, block *commonPb.Block, vmHelper *deterministic.CommonVMHelper, log protocol.Logger, enableFinalValidation bool) *scheduler {
	// 由 txDependency 生成反向索引 txBlocked：
	// 对每笔有依赖的交易 j（txDependency[j] >= 0），把 j 追加到其依赖者 txDependency[j] 的阻塞列表中。
	txBlocked := make([][]int, len(txStatus))
	for j, dep := range txDependency {
		if dep >= 0 {
			txBlocked[dep] = append(txBlocked[dep], j)
		}
	}

	return &scheduler{
		txStatus:              txStatus,
		txDependency:          txDependency,
		txBlocked:             txBlocked,
		counter:               0,
		txReExecutionStatus:   make([]reExecStatus, len(txStatus)), // make的零值自然就是 reExecNone（0）
		execInfos:             execInfos,
		snapshot:              snapshot,
		block:                 block,
		vmHelper:              vmHelper,
		log:                   log,
		enableFinalValidation: enableFinalValidation,
	}
}

// stateKey 按与 snapshot 一致的方式构造状态键：contractName + string(key)，避免跨合约碰撞。
func stateKey(contractName string, key []byte) string {
	return contractName + string(key)
}

// fillStateKeys 在交易执行完毕后，一次性为其读写集的每个 TxRead/TxWrite 预计算 StateKey 并回填。
// stateKey 每次调用都会 contractName + string(key) 分配一个新字符串，而它在 buildAndDetect、
// validate、applyAndRecord 中被高频调用，是重要的 GC 压力来源。
// 这里在每笔交易执行/重执行后只拼接一次并缓存到 StateKey 字段，后续所有热点路径直接复用 .StateKey，
// 避免重复拼接分配。txRWSet 为 nil（执行失败）时直接返回。
func fillStateKeys(rwSet *commonPb.TxRWSet) {
	for _, r := range rwSet.TxReads {
		r.StateKey = stateKey(r.ContractName, r.Key)
	}
	for _, w := range rwSet.TxWrites {
		w.StateKey = stateKey(w.ContractName, w.Key)
	}
}

// validate 用交易 index 的最新读集对 snapshot 写表做一次校验，判断其执行结果是否仍然有效。
// 规则（调用方须持有 s.mu，且仅在 index == s.counter 的终局边界调用）：
//   - 读集中的 (K, v)：若 K 命中写表，则 v 必须与已提交值相等；不等即失效(false)。
//   - 若 K 不在写表：写表只增不减 ⟹ 本轮无任何前序写过 K，交易读的是轮内不可变的 DB 基值，
//     基值即终值，直接通过。
//
// 全部读通过返回 true。空读集视为通过。
//
// 注：校验对象是"最新读集"——execInfos[index] 会被重执行原地覆盖，因此重执行后新产生的读 key
// 同样在此覆盖；而命中分支负责检测"读到旧值"（前序写集变化/值被覆盖），失败触发边界就地重执行。
func (s *scheduler) validate(index int) bool {
	for _, r := range s.execInfos[index].txRWSet.TxReads {
		committed, ok := s.snapshot.GetFromWriteTable(r.StateKey)
		if !ok {
			continue // 无前序写者，读的是 DB 基值，直接通过
		}
		if !bytes.Equal(committed, r.Value) {
			return false // 读到旧值，与已提交前缀不一致，验证失败
		}
	}
	return true
}

// applyAndRecord 终局落库交易 index：应用写集到 snapshot.writeTable、counter++。
// 调用方须持有 s.mu（或处于单线程的前缀提交阶段）。
func (s *scheduler) applyAndRecord(index int) {
	rwSet := s.execInfos[index].txRWSet

	s.snapshot.ApplyWritesToWriteTable(rwSet.TxWrites)

	s.counter++
}

// finalize 终局"直入边界的"交易 index（要求 index == s.counter，即其所有前序均已终局、前缀已冻结）。
// 分三种情形，最终都以 applyAndRecord 落库收尾：
//   - 未开启终局验证（enableFinalValidation=false）：信任现有执行结果，直接落库。
//   - 开启验证且通过：直接落库。
//   - 开启验证但失败（重执行后读集/写集变化导致读到旧值）：持锁就地重执行一次，
//     原地覆盖 execInfos[index]。此时前缀已冻结、snapshot 写表即终值视图，
//     重执行读到的必是终值，故重执行后无需再验证，直接落库。
//
// 注：仅 handle 直入边界（index == s.counter，本次 handle 尚未产生任何新提交）时使用持锁就地重执行。
// 此刻不存在任何"已提交但还没触发波次"的前缀，放锁也组不成波次，重执行横竖都是单飞，
// 持锁换取最简单稳健的冻结保证。贪心提交中途（checkNextCommit）的验证失败不走这里，
// 而是放锁后交给波次重执行（见 checkNextCommit）。
// 调用方须持有 s.mu。
func (s *scheduler) finalize(index int) {
	if !s.enableFinalValidation {
		// 未开启终局验证，信任现有执行结果，直接落库。
		s.applyAndRecord(index)
	} else {
		// 已开启终局验证，用 snapshot 写表校验最新读集。
		if s.validate(index) {
			// 验证通过，直接落库。
			s.applyAndRecord(index)
		} else {
			// 验证失败（读到旧值）：持锁就地重执行（保证前缀与 snapshot 写表在重执行期间不被改动），
			// 重执行读到的必是终值，无需再验证，直接落库。
			tx := s.execInfos[index].tx
			s.log.Infof("SDCC boundary finalize validate failed, re-execute in place, "+
				"block_height=%d, tx_index=%d, tx_id=%s", s.block.Header.BlockHeight, index, tx.Payload.TxId)
			atomic.AddInt64(&s.reExecCount, 1) // 持锁就地重执行也计入重执行总次数
			txSimContext, _, runTxSuccess := s.vmHelper.ExecuteTx(tx, s.snapshot, s.block)
			txRWSet := txSimContext.GetTxRWSet(runTxSuccess)
			fillStateKeys(txRWSet) // 重执行后回填 StateKey，供后续热点路径直接复用
			s.execInfos[index] = txExecInfo{
				tx:           tx,
				txSimContext: txSimContext,
				txRWSet:      txRWSet,
			}
			s.applyAndRecord(index)
		}
	}
}

// trigger 依据一批"刚刚成功提交"的交易下标，触发被它们阻塞的交易重执行。
// 入参 committedIndexes 是本次新提交的交易下标序列。
//
// 逻辑：对每个刚提交的交易 i，直接查其阻塞列表 txBlocked[i]（即以 i 为最大依赖的交易）。
// 这些交易所依赖的最大前序交易刚刚被提交，此时在当前世界状态上重执行必然能读到正确的前序结果，
func (s *scheduler) findReExecutionIndices(committedIndexes []int) []int {
	var triggerTxIndices []int
	for _, i := range committedIndexes {
		triggerTxIndices = append(triggerTxIndices, s.txBlocked[i]...) // comment:这里每个s.txBlocked[i]必然互不重合，简单易证。
	}
	return triggerTxIndices
}

// triggerReExecution 依据一批"刚刚成功提交"的交易下标，触发被它们阻塞的交易并行重执行。
// boundaryReExec >= 0 时可额外指定一笔"边界验证失败、尚未提交"的交易加入同一波重执行；
// 不需要额外成员时传 -1。
// 先由 findReExecutionIndices 找出可以重执行的交易（其最大依赖刚被提交），再为每笔交易
// 起一个 goroutine，在最新的 snapshot（writeTable 已包含前序提交结果）上重新执行，
// 用新的执行结果原地覆盖 execInfos[j]，最后调用 handle 通知调度器做提交/等待决策。
//
// 额外成员 k == boundaryReExec 满足：k 未提交，且 k ∉ findReExecutionIndices(committedIndexes)。
// 因为 k 能走到边界验证这一步说明它此前已就绪，其最大依赖必然不在本批 committedIndexes 中
// （否则它要在本批提交后才会被触发重执行，此刻不可能就绪）。 todo:这里理清楚
func (s *scheduler) triggerReExecution(committedIndexes []int, boundaryReExec int) {
	// findReExecutionIndices 是纯读函数（只查 txBlocked 反向索引，不改任何共享状态），无需加锁。
	reExecutionIndices := s.findReExecutionIndices(committedIndexes)
	if boundaryReExec >= 0 {
		reExecutionIndices = append(reExecutionIndices, boundaryReExec)
	}

	// 本波每个下标都会重执行一次（含 boundaryReExec 额外成员），计入重执行总次数。
	// 此处处于锁外且可能有多个 handle goroutine 并发触发下一波，必须原子累加。
	atomic.AddInt64(&s.reExecCount, int64(len(reExecutionIndices)))
	if len(reExecutionIndices) > 0 {
		// 波次计数：triggerReExecution 的实际调用次数（仅统计非空波）。
		atomic.AddInt64(&s.waveCount, 1)
	}

	// 起 len(reExecutionIndices) 个 goroutine，让这些交易并行重执行。
	var wg sync.WaitGroup
	for _, idx := range reExecutionIndices {
		wg.Add(1)
		go func(j int) {
			defer wg.Done()

			// 重执行，每个 goroutine 只写自己的 execInfos[j] 槽位。
			tx := s.execInfos[j].tx
			txSimContext, _, runTxSuccess := s.vmHelper.ExecuteTx(tx, s.snapshot, s.block)
			txRWSet := txSimContext.GetTxRWSet(runTxSuccess)
			fillStateKeys(txRWSet) // 重执行后回填 StateKey，供后续热点路径直接复用
			s.execInfos[j] = txExecInfo{
				tx:           tx,
				txSimContext: txSimContext,
				txRWSet:      txRWSet,
			}

			// 重执行完成，通知调度器进行后续处理（提交/等待/再次触发）。
			// execInfos[j] 的写发生在 handle 加锁之前，锁的 happens-before 保证其对其它 goroutine 可见。
			s.handle(j)
		}(idx)
	}
	wg.Wait()
}

// handle 处理某笔交易 index 重执行完成后的后续调度逻辑。会被多个重执行 goroutine 并发调用。
//
// 注意：handle 对同一笔交易可能（再次）进入——当 checkNextCommit 贪心提交到边界交易 k 时
// 终局验证失败，会把 k 作为额外成员交给下一波重执行，k 重执行完成后会再次进入 handle(k)。
// 再次进入是幂等的：重设 reExecDone、k == s.counter、finalize 时 validate 必过
// （k 重执行期间 counter 卡在 k，无人能越过 k 提交，snapshot 写表结构性冻结，读到的必是终值）。
func (s *scheduler) handle(index int) {
	s.mu.Lock()
	// 标记该交易重执行完成、结果已就绪。
	s.txReExecutionStatus[index] = reExecDone

	if index == s.counter { // 正好是当前提交边界：其所有前序均已提交，可立即提交
		// 直入边界的终局：validate 失败则持锁就地重执行（理由见 finalize 注释）。
		s.finalize(index) // 内部完成 validate → 必要时持锁就地重执行 → 应用写集 + counter++

		// 贪心探测：沿 index+1 继续贪心提交所有已就绪的连续交易。
		// 若贪心中途在 failedAt 处终局验证失败（failedAt >= 0），则停止提交：failedAt 不在
		// 锁内重执行，而是放锁后作为额外成员塞进同一波——手里这批"已提交未触发"的交易
		// 可以同时触发各自阻塞的交易，与 failedAt 的重执行并行，并行度更高。
		record, failedAt := s.checkNextCommit(s.counter)
		// 本次所有新提交的交易：index 自己 + record（failedAt 未提交，不在其中）
		committed := append([]int{index}, record...)
		s.mu.Unlock() // 释放锁后再触发下一波，避免持锁 wg.Wait 死锁
		// 以这些新提交的交易为依据，触发被它们阻塞的交易重执行（递归推进波次）；
		// failedAt 作为额外成员加入同一波，其完成后再次进入 handle 推进边界。
		s.triggerReExecution(committed, failedAt)
		return
	}

	// index 领先于提交边界（前面还有未提交交易）：结果已就绪(reExecDone)，
	// 无需回退，等提交边界推进到它时由 checkNextCommit 直接提交。
	s.mu.Unlock()
}

// checkNextCommit 从 index 开始沿交易序号贪心提交所有"已就绪"的连续交易。
// 已就绪指：原始无冲突(txStatus==true) 或 已完成重执行(reExecDone)。
// 返回本次新提交的下标集合 record 与终局验证失败的下标 failedAt：
//   - failedAt == -1：未发生验证失败（遇第一笔未就绪交易或批尾而停止）；
//   - failedAt >= 0：贪心提交到 failedAt 时其读集与 snapshot 写表不一致（读到旧值），
//     此时 failedAt == s.counter 且未提交，record 中不含它。调用方须放锁后把 failedAt
//     交给 triggerReExecution 作波次重执行，而不是在锁内就地重执行。
//
// 调用方须持有 s.mu。
func (s *scheduler) checkNextCommit(index int) (record []int, failedAt int) {
	for k := index; k < len(s.txStatus); k++ {
		if !s.enableFinalValidation {
			// 未开启终局验证：交易就绪即可落库。
			if s.txStatus[k] || s.txReExecutionStatus[k] == reExecDone {
				s.applyAndRecord(k) // 应用写集 + counter++
				record = append(record, k)
			} else {
				break // 遇到未就绪交易，停止连续提交
			}
		} else {
			// 已开启终局验证：交易就绪后，还需读集与写表一致才落库。
			if s.txStatus[k] || s.txReExecutionStatus[k] == reExecDone {
				// 终局验证：此处 k == s.counter（贪心连续推进），前缀已冻结，满足终局验证的前提。
				if !s.validate(k) {
					// 验证失败（读到旧值）：停止贪心提交，交由调用方放锁后做波次重执行。
					s.log.Infof("SDCC greedy commit validate failed, delegate to wave re-execution, "+
						"block_height=%d, tx_index=%d, tx_id=%s",
						s.block.Header.BlockHeight, k, s.execInfos[k].tx.Payload.TxId)
					return record, k
				}

				// 验证通过，直接落库。
				s.applyAndRecord(k) // 应用写集 + counter++
				record = append(record, k)
			} else {
				break // 遇到未就绪交易，停止连续提交
			}
		}
	}
	return record, -1
}
