/*
Copyright (C) BABEC. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/
package sdcc

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/ants/v2"

	"chainmaker.org/chainmaker-go/module/core/common/scheduler/deterministic"
	"chainmaker.org/chainmaker-go/module/core/provider/conf"
	"chainmaker.org/chainmaker/logger/v2"
	commonPb "chainmaker.org/chainmaker/pb-go/v2/common"
	"chainmaker.org/chainmaker/protocol/v2"
)

// txExecInfo 存储交易执行的相关信息
type txExecInfo struct {
	tx           *commonPb.Transaction
	txSimContext protocol.TxSimContext
	txRWSet      *commonPb.TxRWSet
}

// SDCCScheduler A deterministic parallel scheduler
type SDCCScheduler struct {
	lock                  sync.Mutex
	log                   protocol.Logger
	chainConf             protocol.ChainConf
	storeHelper           conf.StoreHelper
	vmHelper              *deterministic.CommonVMHelper // Shared VM execution helper
	txRWSetMap            map[string]*commonPb.TxRWSet  // key: string(txId), value: *commonPb.TxRWSet
	enableFinalValidation bool                          // Whether to enable final validation depends on prior knowledge of smart contract
}

// NewSDCCScheduler creates a new SDCC transaction scheduler
func NewSDCCScheduler(vmMgr protocol.VmManager, chainConf protocol.ChainConf, storeHelper conf.StoreHelper, ac protocol.AccessControlProvider) protocol.TxScheduler {
	log := logger.GetLoggerByChain(logger.MODULE_CORE, chainConf.ChainConfig().ChainId)
	log.Infof("use the deterministic SDCC scheduler")

	scheduler := &SDCCScheduler{
		log:                   log,
		chainConf:             chainConf,
		storeHelper:           storeHelper,
		txRWSetMap:            make(map[string]*commonPb.TxRWSet),
		enableFinalValidation: !chainConf.ChainConfig().Scheduler.GetDisableFinalValidationForSdcc(),
	}

	scheduler.vmHelper = deterministic.NewCommonVMHelper(log, chainConf, vmMgr, ac)

	return scheduler
}

// 说明：v2.3.5之后，交易执行时，如果从自己的写集中读取，那么这个读集不会被记录到最终txSimContext中的读集中

// Schedule schedules the transactions using SDCC protocol.
func (s *SDCCScheduler) Schedule(block *commonPb.Block, txBatch []*commonPb.Transaction, snapshot protocol.Snapshot) (map[string]*commonPb.TxRWSet, map[string][]*commonPb.ContractEvent, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	defer s.vmHelper.ReleaseContractCache()
	s.log.Infof("SDCC schedule start, block_number = %v, tx_count = %d, final_validation_enabled = %v",
		block.Header.BlockHeight, len(txBatch), s.enableFinalValidation)

	s.txRWSetMap = make(map[string]*commonPb.TxRWSet, len(txBatch))

	startTime := time.Now()

	// 1. 执行阶段：将txBatch并发地在当前相同的snapshot上执行。
	var wg sync.WaitGroup
	execInfos := make([]txExecInfo, len(txBatch)) // comment：切片里存的是 struct 值，不是 struct 指针
	execStartTime := time.Now()

	goRoutinePool, err := ants.NewPool(runtime.NumCPU()*1, ants.WithPreAlloc(false))
	if err != nil {
		return nil, nil, err
	}
	defer goRoutinePool.Release()

	for i, tx := range txBatch { // i 从 0 开始
		idx, transaction := i, tx
		wg.Add(1)
		// comment：每个 goroutine 只写 execInfos[idx] 这个唯一槽位，且 idx 不重复。 故是安全并发
		err = goRoutinePool.Submit(func() {
			defer wg.Done()

			txSimContext, _, runTxSuccess := s.vmHelper.ExecuteTx(transaction, snapshot, block) // comment：都在相同的snapshot上执行

			txRWSet := txSimContext.GetTxRWSet(runTxSuccess)
			fillStateKeys(txRWSet) // 执行后为读写集回填 StateKey，供后续热点路径直接复用，避免重复拼接分配

			execInfos[idx] = txExecInfo{
				tx:           transaction,
				txSimContext: txSimContext,
				txRWSet:      txRWSet,
			}
		})
		if err != nil {
			wg.Done()
			wg.Wait()
			return nil, nil, err
		}
	} // todo：这里有同步等待的问题(当交易的执行时间相差比较多时)，后续可以优化吗？
	wg.Wait()
	execTime := time.Since(execStartTime)

	// 2. 写集合并 + 原始冲突检测（融合实现）：一趟升序遍历同时完成两件事——
	//    边构建"key -> 最后写者"表，边判定每笔交易是否与本批前序交易（下标更小）存在 RAW 冲突。
	//    - txStatus[i]=true 表示通过检测（无冲突），false 表示未通过检测（有冲突）。
	//    - txDependency[i]：有冲突交易依赖的前序交易中"序号最大"的那个下标；无冲突记为 -1。
	buildDetectStartTime := time.Now()
	txStatus, txDependency := buildAndDetect(execInfos)
	buildDetectTime := time.Since(buildDetectStartTime)

	// 冲突交易数统计：txStatus=false 的交易（需要重执行的交易）数量，随冲突增加而上升。
	conflictCount := 0
	for j := range txStatus {
		if !txStatus[j] {
			conflictCount++
		}
	}

	// 3. 初始化调度器 scheduler
	fastPrefixCommitStartTime := time.Now()
	scheduler := newScheduler(txStatus, txDependency, execInfos, snapshot, block, s.vmHelper, s.log, s.enableFinalValidation)

	// 4. 前缀提交：对 txStatus 开头连续为 true 的交易，直接落库（无需验证）。 遇到第一个没通过检测的交易即停止。
	for i := 0; i < len(scheduler.txStatus); i++ {
		if !scheduler.txStatus[i] {
			break // 遇到第一个没通过检测的交易
		}
		scheduler.applyAndRecord(i) // 直接落库：应用写集 + counter++
	}
	prefixCommittedTxs := scheduler.counter // 贪心前缀提交的交易数（随冲突增加而下降）
	fastPrefixCommitTime := time.Since(fastPrefixCommitStartTime)

	// 5.trigger重执行
	waveReExeutionStartTime := time.Now()
	committedIndexes := make([]int, scheduler.counter)
	for i := range committedIndexes {
		committedIndexes[i] = i
	}
	scheduler.triggerReExecution(committedIndexes, -1) //  0, 1, 2, 3,... counter-1；前缀提交无验证失败，无额外成员
	waveReExeutionTime := time.Since(waveReExeutionStartTime)
	waveCount := atomic.LoadInt64(&scheduler.waveCount) // 波次重执行已全部递归完成，读取运行时波次数

	// 6. 提交所有已完成调度的交易
	block.Txs = make([]*commonPb.Transaction, 0, scheduler.counter)
	for i := 0; i < scheduler.counter; i++ {
		s.commitTx(block, execInfos[i])
	}

	totalTime := time.Since(startTime)
	tps := float64(len(block.Txs)) / totalTime.Seconds()
	// 冗余执行比统计：总执行次数 = 阶段1初始并发执行 len(txBatch) 次 + 全部重执行次数（波次 + 就地）
	totalExecutedTxs := len(txBatch) + int(atomic.LoadInt64(&scheduler.reExecCount))
	s.log.Infof("SDCC schedule completed, total time=%v, exec time=%v, build+detect time=%v, prefix commit time=%v, wave re-execution time=%v, total txs=%d, total executed txs=%d, TPS=%.2f, prefix committed txs=%d, conflict txs=%d, wave count=%d, blockheight=%d",
		totalTime, execTime, buildDetectTime, fastPrefixCommitTime, waveReExeutionTime, len(block.Txs), totalExecutedTxs, tps, prefixCommittedTxs, conflictCount, waveCount, block.Header.BlockHeight)

	return s.txRWSetMap, nil, nil
}

// commitTx 提交一笔已确定最终结果的交易：记录读写集、回填交易结果、追加到 block.Txs。
func (s *SDCCScheduler) commitTx(block *commonPb.Block, info txExecInfo) {
	s.txRWSetMap[info.tx.Payload.TxId] = info.txRWSet
	info.tx.Result = info.txSimContext.GetTxResult()
	block.Txs = append(block.Txs, info.tx)
}

// SimulateWithDag simulates the execution of transactions using the DAG in the block.
func (s *SDCCScheduler) SimulateWithDag(block *commonPb.Block, snapshot protocol.Snapshot) (map[string]*commonPb.TxRWSet, map[string]*commonPb.Result, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	defer s.vmHelper.ReleaseContractCache()

	s.log.Infof("SDCC simulate with DAG start, block_number = %v, tx_count = %d",
		block.Header.BlockHeight, len(block.Txs))

	// TODO: Implement DAG-based simulation
	// Use the DAG information from the block to execute transactions

	//txRwSetMap, txResultMap, err := ws.simulateWithDag(block, snapshot)

	//if err != nil {
	//	ws.log.Errorf("SDCC simulate with DAG failed: %v", err)
	//	return nil, nil, err
	//}
	//
	//ws.log.Infof("SDCC simulate with DAG finish, block_number = %v", block.Header.BlockHeight)

	return nil, nil, nil
}

// Halt stops the scheduler and releases resources
func (s *SDCCScheduler) Halt() {}
