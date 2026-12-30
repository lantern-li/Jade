/*
Copyright (C) BABEC. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/
package sdcc_demo

import (
	"sync"
	"time"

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

// SDCCDemoScheduler A deterministic parallel scheduler
type SDCCDemoScheduler struct {
	lock        sync.Mutex
	log         protocol.Logger
	chainConf   protocol.ChainConf
	storeHelper conf.StoreHelper
	vmHelper    *deterministic.CommonVMHelper // Shared VM execution helper
	txRWSetMap  map[string]*commonPb.TxRWSet  // key: string(txId), value: *commonPb.TxRWSet  todo chainmaker用这个落库。
}

// NewSDCCDemoScheduler creates a new SDCC transaction scheduler
func NewSDCCDemoScheduler(vmMgr protocol.VmManager, chainConf protocol.ChainConf, storeHelper conf.StoreHelper, ac protocol.AccessControlProvider) protocol.TxScheduler {
	log := logger.GetLoggerByChain(logger.MODULE_CORE, chainConf.ChainConfig().ChainId)
	log.Infof("use the deterministic SDCCDemo scheduler")

	scheduler := &SDCCDemoScheduler{
		log:         log,
		chainConf:   chainConf,
		storeHelper: storeHelper,
		txRWSetMap:  make(map[string]*commonPb.TxRWSet),
	}

	scheduler.vmHelper = deterministic.NewCommonVMHelper(log, chainConf, vmMgr, ac)

	return scheduler
}

// 说明：v2.3.5之后，交易执行时，如果从自己的写集中读取，那么这个读集不会被记录到最终txSimContext中的读集中

// Schedule schedules the transactions using SDCCDemo protocol.
func (s *SDCCDemoScheduler) Schedule(block *commonPb.Block, txBatch []*commonPb.Transaction, snapshot protocol.Snapshot) (map[string]*commonPb.TxRWSet, map[string][]*commonPb.ContractEvent, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	defer s.vmHelper.ReleaseContractCache()
	s.log.Infof("SDCCDemo schedule start, block_number = %v, tx_count = %d", block.Header.BlockHeight, len(txBatch))

	s.txRWSetMap = make(map[string]*commonPb.TxRWSet, len(txBatch))

	startTime := time.Now()

	// 1. 执行阶段：将所有并发地在当前相同的snapshot上执行。
	var wg sync.WaitGroup
	execInfos := make([]txExecInfo, len(txBatch)) // comment：切片里存的是 struct 值，不是 struct 指针

	for i, tx := range txBatch { // i 从 0 开始
		wg.Add(1)
		// comment：每个 goroutine 只写 execInfos[idx] 这个唯一槽位，且 idx 不重复。 故是安全并发
		go func(idx int, transaction *commonPb.Transaction) {
			defer wg.Done()

			txSimContext, _, runTxSuccess := s.vmHelper.ExecuteTx(transaction, snapshot, block) // comment：都在相同的snapshot上执行

			txRWSet := txSimContext.GetTxRWSet(runTxSuccess)
			fillStateKeys(txRWSet) // 执行后为读写集回填 StateKey，供后续热点路径直接复用，避免重复拼接分配

			execInfos[idx] = txExecInfo{
				tx:           transaction,
				txSimContext: txSimContext,
				txRWSet:      txRWSet,
			}
		}(i, tx)
	}
	wg.Wait()

	// 2. 落库阶段：按交易序号升序串行处理，用 snapshot 写表做 RAW 冲突检测。
	//    每笔交易落库时都会把写集 ApplyWritesToWriteTable 到 snapshot 写表，因此处理交易 i 时，
	//    写表中恰好只登记了下标 < i 的前序交易的写 key——读 key 命中写表即构成 RAW 冲突，
	//    无需再单独维护一份 key 集合。检测只需成员测试，不关心值：最新世界状态值已落到
	//    snapshot.writeTable，重执行时会自动读到。

	// 2.1 第一笔交易（序号最小）无前序交易，不可能有 RAW 冲突，直接落库：
	//     应用写集到 snapshot 写表，供后续交易做冲突检测。
	snapshot.ApplyWritesToWriteTable(execInfos[0].txRWSet.TxWrites)

	// 2.2 从第二笔交易开始升序遍历，逐笔检测 RAW 冲突。
	for i := 1; i < len(execInfos); i++ {
		info := &execInfos[i] // 原地操作：重执行结果直接写回 execInfos[i]，供最后统一提交

		// RAW 冲突检测：本笔交易的读集中是否有 key 已被前序交易写过（命中 snapshot 写表）。
		if hasRAWConflict(info.txRWSet.TxReads, snapshot) {
			// 有冲突：世界状态已被前序交易实时更新，直接在当前 snapshot 上重执行即可，
			// 重执行会读到最新世界状态，无需再次检测冲突（前序全部已应用，串行可序列化）。
			txSimContext, _, runTxSuccess := s.vmHelper.ExecuteTx(info.tx, snapshot, block)
			txRWSet := txSimContext.GetTxRWSet(runTxSuccess)
			fillStateKeys(txRWSet) // 重执行后回填 StateKey，供后续热点路径直接复用

			// 只更新重执行后的 txSimContext 与 txRWSet；tx 字段不变，无需更新。
			info.txSimContext = txSimContext
			info.txRWSet = txRWSet
		}

		// 无冲突 或 重执行完毕：应用写集到 snapshot 写表，供后续交易检测。
		snapshot.ApplyWritesToWriteTable(info.txRWSet.TxWrites)
	}

	// 3. 提交所有已完成调度的交易
	block.Txs = make([]*commonPb.Transaction, 0, len(execInfos)) // 清空并预分配容量，避免 commitTx append 时反复扩容拷贝
	for i := range execInfos {
		s.commitTx(block, execInfos[i])
	}

	totalTime := time.Since(startTime)
	tps := float64(len(block.Txs)) / totalTime.Seconds()
	s.log.Infof("SDCCDemo schedule completed, total time=%v, total txs=%d, TPS=%.2f, blockheight=%d",
		totalTime, len(block.Txs), tps, block.Header.BlockHeight)

	return s.txRWSetMap, nil, nil
}

// stateKey 按与 snapshot 一致的方式构造状态键：contractName + string(key)，避免跨合约同名 key 碰撞。
func stateKey(contractName string, key []byte) string {
	return contractName + string(key)
}

// fillStateKeys 在交易执行完毕后，一次性为其读写集的每个 TxRead/TxWrite 预计算 StateKey 并回填。
// stateKey 每次调用都会 contractName + string(key) 分配一个新字符串，而它在 hasRAWConflict 中
// 被高频调用，是重要的 GC 压力来源。
// 这里在每笔交易执行/重执行后只拼接一次并缓存到 StateKey 字段，后续热点路径直接复用 .StateKey，
// 避免重复拼接分配。
func fillStateKeys(rwSet *commonPb.TxRWSet) {
	for _, r := range rwSet.TxReads {
		r.StateKey = stateKey(r.ContractName, r.Key)
	}
	for _, w := range rwSet.TxWrites {
		w.StateKey = stateKey(w.ContractName, w.Key)
	}
}

// hasRAWConflict 检测 RAW（Read-After-Write）冲突：交易的读集中是否存在某个 key
// 已被本批前序交易写过（即命中 snapshot 写表）。只需成员测试，不关心值。
// 前置条件：reads 的 StateKey 已由 fillStateKeys 回填；且处理本交易时 snapshot 写表中
// 恰好只包含其前序交易的写集（本函数在提交阶段按序串行调用，天然满足）。
func hasRAWConflict(reads []*commonPb.TxRead, snapshot protocol.Snapshot) bool {
	for _, r := range reads {
		if _, ok := snapshot.GetFromWriteTable(r.StateKey); ok {
			return true
		}
	}
	return false
}

// commitTx 提交一笔已确定最终结果的交易：记录读写集、回填交易结果、追加到 block.Txs。
func (s *SDCCDemoScheduler) commitTx(block *commonPb.Block, info txExecInfo) {
	s.txRWSetMap[info.tx.Payload.TxId] = info.txRWSet
	info.tx.Result = info.txSimContext.GetTxResult()
	block.Txs = append(block.Txs, info.tx)
}

// SimulateWithDag simulates the execution of transactions using the DAG in the block.
func (s *SDCCDemoScheduler) SimulateWithDag(block *commonPb.Block, snapshot protocol.Snapshot) (map[string]*commonPb.TxRWSet, map[string]*commonPb.Result, error) {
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
func (s *SDCCDemoScheduler) Halt() {}
