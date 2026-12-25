package main

import (
	"blockEmulator/rfchain"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// BenchmarkSummary describes an end-to-end window containing actual protocol
// execution and settlement. Setup, snapshots and writing the proof trace are
// outside that window; signature checks, quorum finality and durable writes
// inside replicas remain part of it.
type BenchmarkSummary struct {
	Mode                    string             `json:"mode"`
	Partition               string             `json:"partition"`
	Shards                  int                `json:"shards"`
	NodesPerShard           int                `json:"nodes_per_shard"`
	Brokers                 int                `json:"brokers"`
	FaultRatePercent        int                `json:"fault_rate_percent"`
	Concurrency             int                `json:"concurrency"`
	BatchSize               int                `json:"batch_size"`
	BatchCapacity           int                `json:"configured_batch_capacity"`
	TimingStarted           string             `json:"timing_started"`
	TimingFinished          string             `json:"timing_finished"`
	WorkloadSeconds         float64            `json:"workload_seconds"`
	CompletedTPS            float64            `json:"completed_original_tps"`
	DeliveredTPS            float64            `json:"delivered_tps"`
	OfferedTPS              float64            `json:"offered_original_tps"`
	DirectTXs               int                `json:"direct_txs"`
	CrossShardTXs           int                `json:"cross_shard_txs"`
	CrossShardRatioPercent  float64            `json:"cross_shard_ratio_percent"`
	OrdinaryCompleted       int                `json:"ordinary_completed"`
	CompensatedCompleted    int                `json:"compensated_completed"`
	RolledBackCount         int                `json:"rolled_back_count"`
	UnavailableCount        int                `json:"unavailable_count"`
	CreditLatencyMin        float64            `json:"credit_latency_min_seconds"`
	CreditLatencyMax        float64            `json:"credit_latency_max_seconds"`
	CreditLatencyMean       float64            `json:"credit_latency_mean_seconds"`
	CreditLatencyMedian     float64            `json:"credit_latency_median_seconds"`
	CreditLatencyP95        float64            `json:"credit_latency_p95_seconds"`
	CreditLatencySamples    int                `json:"credit_latency_samples"`
	CommBytesIn             uint64             `json:"comm_bytes_in"`
	CommBytesOut            uint64             `json:"comm_bytes_out"`
	CommBytesTotal          uint64             `json:"comm_bytes_total"`
	CommBytesPerTX          float64            `json:"comm_bytes_per_tx"`
	StorageBytesTotal       uint64             `json:"storage_bytes_total"`
	StorageBytesPerNode     float64            `json:"storage_bytes_per_node"`
	TXsPerShard             map[string]int     `json:"txs_per_shard"`
	ShardWorkloadVariance   float64            `json:"shard_workload_variance"`
	ConservationPassed      bool               `json:"conservation_passed"`
	AllReplicasAgreed       bool               `json:"all_replicas_agreed"`
	PhaseSeconds            map[string]float64 `json:"phase_seconds"`
	FinalizedBlocks         int                `json:"unique_finalized_workload_blocks"`
	FinalizedCommands       int                `json:"finalized_workload_commands"`
	MeanBlockOccupancy      float64            `json:"mean_workload_block_occupancy"`
	MaximumBlockOccupancy   uint64             `json:"maximum_workload_block_occupancy"`
	BlocksByDomain          map[string]int     `json:"workload_blocks_by_domain"`
	HonestTimeouts          int                `json:"honest_payments_closed_by_timeout"`
	MaliciousAttempts       int                `json:"malicious_payment_attempts"`
	FaultBrokers            []string           `json:"fixed_malicious_brokers"`
	FaultPolicy             string             `json:"fault_policy"`
	PostTimingAuditSeconds  float64            `json:"post_timing_snapshot_audit_seconds"`
	PostTimingTraceSeconds  float64            `json:"post_timing_trace_write_seconds"`
	TimingDefinition        string             `json:"timing_definition"`
	CreditLatencyDefinition string             `json:"credit_latency_definition"`
}

type benchmarkSettings struct {
	mode                                     string
	count, concurrency, batchSize, faultRate int
	seed                                     int64
	faultBrokers                             map[string]bool
}

type benchmarkPayment struct {
	index       int
	result      caseResult
	admitted    time.Time
	credited    time.Time
	reservation rfchain.Certificate
	source      rfchain.Certificate
	armed       rfchain.Certificate
	terminal    rfchain.Certificate
	manager     rfchain.Certificate
	rollback    rfchain.Certificate
	delivery    rfchain.Certificate
	ack         rfchain.Certificate
}

type benchmarkTask struct {
	domain  string
	command rfchain.Command
	payment *benchmarkPayment
}

type benchmarkReceipt struct {
	command rfchain.Command
	cert    rfchain.Certificate
	at      time.Time
}

type benchmarkTraceRecord struct {
	Domain      string              `json:"domain"`
	Command     rfchain.Command     `json:"command"`
	Certificate rfchain.Certificate `json:"certificate"`
}

type benchmarkDriver struct {
	e        *experiment
	settings benchmarkSettings
	summary  *BenchmarkSummary
	manager  *rfchain.State
	nonces   map[string]map[string]uint64
	rng      *rand.Rand
	trace    []benchmarkTraceRecord
	blocks   map[string]bool
	mu       sync.Mutex
}

func benchmarkCloneStates(states map[string]*rfchain.State) (map[string]*rfchain.State, error) {
	encoded, err := json.Marshal(states)
	if err != nil {
		return nil, err
	}
	var result map[string]*rfchain.State
	err = json.Unmarshal(encoded, &result)
	return result, err
}

// Admission planning predicts only deterministic policy decisions. Every
// prediction is still checked by the real manager committee when committed.
// Source nonce order follows the CSV even when direct and cross payments mix.
func (d *benchmarkDriver) planWave(inputs []workloadInput, offset int, started time.Time) ([]*benchmarkPayment, error) {
	payments := make([]*benchmarkPayment, 0, len(inputs))
	for i, in := range inputs {
		p := rfchain.PaymentTerms{ID: fmt.Sprintf("csv-parent-%06d", offset+i+1), Sender: in.Sender, Recipient: in.Recipient, Source: in.Source, Destination: in.Destination, Value: in.Value, Nonce: d.nonces[in.Source][in.Sender]}
		mode := "direct"
		if in.Source != in.Destination {
			broker, err := rfchain.SelectBrokerForRoute(d.manager, d.e.cfg, in.Source, in.Destination, in.Value)
			if errors.Is(err, rfchain.ErrNoEligibleBroker) {
				mode = "unavailable"
			} else if err != nil {
				return nil, err
			} else {
				p.Broker, mode = broker, "honest"
				b := d.manager.Brokers[broker]
				b.Held = delta(b.Held, p.Value, true)
				d.manager.Brokers[broker] = b
				malicious := d.settings.faultBrokers[broker]
				if len(d.settings.faultBrokers) == 0 && d.settings.faultRate > 0 {
					malicious = d.rng.Intn(100) < d.settings.faultRate
				}
				if malicious {
					mode = []string{"wrong_value", "wrong_receiver", "withhold"}[d.rng.Intn(3)]
					d.summary.MaliciousAttempts++
				}
			}
		}
		if mode != "unavailable" {
			if p.Nonce == ^uint64(0) {
				return nil, errors.New("source sender nonce exhausted")
			}
			d.nonces[in.Source][in.Sender]++
		}
		payments = append(payments, &benchmarkPayment{index: offset + i, admitted: started, result: caseResult{ID: p.ID, Mode: mode, Broker: p.Broker, Value: p.Value, Terms: p, Checks: map[string]bool{}}})
	}
	return payments, nil
}

// One stream per shard preserves nonce/manager order. Different shards submit
// simultaneously. Batches are genuine finalized blocks, not a TPS multiplier.
func (d *benchmarkDriver) phase(ctx context.Context, name string, tasks []benchmarkTask) (map[int]benchmarkReceipt, error) {
	started := time.Now()
	defer func() { d.summary.PhaseSeconds[name] += time.Since(started).Seconds() }()
	groups := map[string][]benchmarkTask{}
	for _, task := range tasks {
		if err := d.e.sign(&task.command); err != nil {
			return nil, err
		}
		groups[task.domain] = append(groups[task.domain], task)
	}
	results := map[int]benchmarkReceipt{}
	var resultMu sync.Mutex
	var wg sync.WaitGroup
	errorsOut := make(chan error, len(groups))
	for domain, group := range groups {
		wg.Add(1)
		go func(domain string, group []benchmarkTask) {
			defer wg.Done()
			for offset := 0; offset < len(group); offset += d.settings.batchSize {
				end := offset + d.settings.batchSize
				if end > len(group) {
					end = len(group)
				}
				chunk := group[offset:end]
				commands := make([]rfchain.Command, len(chunk))
				for i := range chunk {
					commands[i] = chunk[i].command
				}
				commands, err := d.e.authorizeBatch(ctx, domain, commands)
				if err != nil {
					errorsOut <- fmt.Errorf("%s %s authorization: %w", domain, name, err)
					return
				}
				certificates, err := d.e.client.CommitBatch(ctx, domain, commands)
				if err != nil {
					errorsOut <- fmt.Errorf("%s %s: %w", domain, name, err)
					return
				}
				if len(certificates) != len(commands) {
					errorsOut <- errors.New("batch receipt count mismatch")
					return
				}
				at := time.Now()
				for i, cert := range certificates {
					if err = rfchain.VerifyCertificate(d.e.cfg, cert); err != nil {
						errorsOut <- err
						return
					}
					if cert.Entry.Domain != domain || cert.Entry.CommandHash != rfchain.CommandHash(commands[i]) {
						errorsOut <- errors.New("batch receipt command/domain mismatch")
						return
					}
					resultMu.Lock()
					results[chunk[i].payment.index] = benchmarkReceipt{command: commands[i], cert: cert, at: at}
					resultMu.Unlock()
					d.mu.Lock()
					d.trace = append(d.trace, benchmarkTraceRecord{domain, commands[i], cert})
					d.summary.FinalizedCommands++
					if cert.Block == nil {
						d.mu.Unlock()
						errorsOut <- errors.New("finalized block proof missing")
						return
					}
					key := domain + ":" + rfchain.BlockHeaderHash(cert.Block.Header)
					if !d.blocks[key] {
						d.blocks[key] = true
						d.summary.FinalizedBlocks++
						d.summary.BlocksByDomain[domain]++
						if cert.Block.Header.TransactionsCount > d.summary.MaximumBlockOccupancy {
							d.summary.MaximumBlockOccupancy = cert.Block.Header.TransactionsCount
						}
					}
					d.mu.Unlock()
				}
			}
		}(domain, group)
	}
	wg.Wait()
	close(errorsOut)
	for err := range errorsOut {
		if err != nil {
			return results, err
		}
	}
	return results, nil
}

func (d *benchmarkDriver) tasks(payments []*benchmarkPayment, operation string, selectPayment func(*benchmarkPayment) bool, command func(*benchmarkPayment) rfchain.Command, domain func(*benchmarkPayment) string) []benchmarkTask {
	var tasks []benchmarkTask
	for _, p := range payments {
		if selectPayment(p) {
			tasks = append(tasks, benchmarkTask{domain(p), command(p), p})
		}
	}
	return tasks
}

func (d *benchmarkDriver) wave(ctx context.Context, payments []*benchmarkPayment) error {
	managerDomain := func(*benchmarkPayment) string { return d.e.cfg.Manager }
	sourceDomain := func(p *benchmarkPayment) string { return p.result.Terms.Source }
	destinationDomain := func(p *benchmarkPayment) string { return p.result.Terms.Destination }
	cross := func(p *benchmarkPayment) bool { return p.result.Mode != "direct" && p.result.Mode != "unavailable" }
	admitted := func(p *benchmarkPayment) bool { return p.result.Mode != "unavailable" }
	admission := d.tasks(payments, "admission", func(p *benchmarkPayment) bool { return p.result.Mode != "direct" }, func(p *benchmarkPayment) rfchain.Command {
		kind := rfchain.OpReserve
		if p.result.Mode == "unavailable" {
			kind = rfchain.OpUnavailable
		}
		return d.e.command(kind, &p.result.Terms, p.result.Terms.Sender)
	}, managerDomain)
	receipts, err := d.phase(ctx, "admission", admission)
	if err != nil {
		return err
	}
	for _, p := range payments {
		if p.result.Mode == "direct" {
			continue
		}
		receipt := receipts[p.index]
		if p.result.Mode == "unavailable" {
			p.result.Terminal = "unavailable"
			p.result.ManagerCertificate = &receipt.cert
		} else {
			p.reservation = receipt.cert
		}
	}
	receipts, err = d.phase(ctx, "source", d.tasks(payments, "source", admitted, func(p *benchmarkPayment) rfchain.Command {
		if p.result.Mode == "direct" {
			return d.e.command(rfchain.OpTransfer, &p.result.Terms, p.result.Terms.Sender)
		}
		return d.e.command(rfchain.OpSourcePay, &p.result.Terms, p.result.Terms.Sender, p.reservation)
	}, sourceDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if !admitted(p) {
			continue
		}
		p.source = receipts[p.index].cert
		p.result.SourceCertificate = &p.source
		if p.result.Mode == "direct" {
			p.result.Terminal = "direct"
			p.credited = receipts[p.index].at
		}
	}
	receipts, err = d.phase(ctx, "arm", d.tasks(payments, "arm", cross, func(p *benchmarkPayment) rfchain.Command {
		return d.e.command(rfchain.OpArm, &p.result.Terms, "", p.source)
	}, destinationDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if cross(p) {
			p.armed = receipts[p.index].cert
		}
	}
	notWithheld := func(p *benchmarkPayment) bool { return cross(p) && p.result.Mode != "withhold" }
	receipts, err = d.phase(ctx, "attempt", d.tasks(payments, "attempt", notWithheld, func(p *benchmarkPayment) rfchain.Command {
		c := d.e.command(rfchain.OpAttempt, &p.result.Terms, p.result.Terms.Broker, p.source)
		c.Attempt = &rfchain.Attempt{Recipient: p.result.Terms.Recipient, Value: p.result.Terms.Value}
		if p.result.Mode == "wrong_value" {
			c.Attempt.Value = delta(c.Attempt.Value, "1", false)
		}
		if p.result.Mode == "wrong_receiver" {
			c.Attempt.Recipient = "carol"
			if c.Attempt.Recipient == p.result.Terms.Recipient {
				c.Attempt.Recipient = "bob"
			}
		}
		return c
	}, destinationDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if notWithheld(p) {
			p.terminal = receipts[p.index].cert
			if p.terminal.Entry.Event.Type == "paid" {
				p.credited = receipts[p.index].at
			}
		}
	}
	// Withholding uses the actual immutable deadline. No synthetic clock tick
	// or benchmark-only extension changes the compensation rule.
	var latestDeadline uint64
	for _, p := range payments {
		if p.result.Mode == "withhold" && p.armed.Entry.Event.Deadline > latestDeadline {
			latestDeadline = p.armed.Entry.Event.Deadline
		}
	}
	if latestDeadline != 0 {
		waitStarted := time.Now()
		wait := time.Until(time.UnixMilli(int64(latestDeadline)))
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		d.summary.PhaseSeconds["withholding_wait"] += time.Since(waitStarted).Seconds()
	}
	withheld := func(p *benchmarkPayment) bool { return p.result.Mode == "withhold" }
	receipts, err = d.phase(ctx, "close", d.tasks(payments, "close", withheld, func(p *benchmarkPayment) rfchain.Command { return d.e.command(rfchain.OpClose, &p.result.Terms, "") }, destinationDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if withheld(p) {
			p.terminal = receipts[p.index].cert
		}
	}
	for _, p := range payments {
		if !cross(p) {
			continue
		}
		if p.terminal.Entry.Event.Type != "paid" && p.terminal.Entry.Event.Type != "closed" {
			return errors.New("unexpected destination terminal event")
		}
		p.result.DestinationCertificate = &p.terminal
		if p.result.Mode == "honest" && p.terminal.Entry.Event.Type == "closed" && p.terminal.Entry.Event.Reason == "timeout" {
			d.summary.HonestTimeouts++
		}
	}
	if d.settings.mode == "mm" {
		failed := func(p *benchmarkPayment) bool { return cross(p) && p.terminal.Entry.Event.Type == "closed" }
		paidOK := func(p *benchmarkPayment) bool { return cross(p) && p.terminal.Entry.Event.Type == "paid" }
		receipts, err = d.phase(ctx, "rollback_source", d.tasks(payments, "rollback_source", failed, func(p *benchmarkPayment) rfchain.Command {
			return d.e.command(rfchain.OpSourceRollback, &p.result.Terms, "", p.terminal, p.source)
		}, sourceDomain))
		if err != nil {
			return err
		}
		for _, p := range payments {
			if failed(p) {
				p.rollback = receipts[p.index].cert
				p.result.CompensationCertificate = &p.rollback
			}
		}
		receipts, err = d.phase(ctx, "manager_settlement", d.tasks(payments, "manager_settlement", cross, func(p *benchmarkPayment) rfchain.Command {
			if p.terminal.Entry.Event.Type == "paid" {
				return d.e.command(rfchain.OpFinish, &p.result.Terms, "", p.terminal)
			}
			return d.e.command(rfchain.OpCancel, &p.result.Terms, "", p.rollback)
		}, managerDomain))
		if err != nil {
			return err
		}
		for _, p := range payments {
			if !cross(p) {
				continue
			}
			p.manager = receipts[p.index].cert
			p.result.ManagerCertificate = &p.manager
			b := d.manager.Brokers[p.result.Broker]
			b.Held = delta(b.Held, p.result.Value, false)
			if paidOK(p) {
				p.result.Terminal = "normal"
				b.Reputation += d.e.cfg.Reward
			} else {
				p.result.Terminal = "rolled_back"
				b.Reputation -= d.e.cfg.Penalty
				if b.Reputation < 0 {
					b.Reputation = 0
				}
			}
			d.manager.Brokers[p.result.Broker] = b
		}
		return nil
	}
	receipts, err = d.phase(ctx, "manager_settlement", d.tasks(payments, "manager_settlement", cross, func(p *benchmarkPayment) rfchain.Command {
		if p.terminal.Entry.Event.Type == "paid" {
			return d.e.command(rfchain.OpFinish, &p.result.Terms, "", p.terminal)
		}
		return d.e.command(rfchain.OpCompensate, &p.result.Terms, "", p.terminal, p.source)
	}, managerDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if !cross(p) {
			continue
		}
		p.manager = receipts[p.index].cert
		p.result.ManagerCertificate = &p.manager
		b := d.manager.Brokers[p.result.Broker]
		b.Held = delta(b.Held, p.result.Value, false)
		if p.terminal.Entry.Event.Type == "paid" {
			p.result.Terminal = "normal"
			b.Reputation += d.e.cfg.Reward
		} else {
			p.result.Terminal = "compensated"
			b.Deposit = delta(b.Deposit, p.result.Value, false)
			b.Reputation -= d.e.cfg.Penalty
			if b.Reputation < 0 {
				b.Reputation = 0
			}
		}
		d.manager.Brokers[p.result.Broker] = b
	}
	compensated := func(p *benchmarkPayment) bool { return p.result.Terminal == "compensated" }
	receipts, err = d.phase(ctx, "compensation_delivery", d.tasks(payments, "compensation_delivery", compensated, func(p *benchmarkPayment) rfchain.Command {
		return d.e.command(rfchain.OpDeliver, &p.result.Terms, "", p.manager)
	}, destinationDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if compensated(p) {
			p.delivery = receipts[p.index].cert
			p.result.CompensationCertificate = &p.delivery
			p.credited = receipts[p.index].at
		}
	}
	receipts, err = d.phase(ctx, "compensation_ack", d.tasks(payments, "compensation_ack", compensated, func(p *benchmarkPayment) rfchain.Command {
		return d.e.command(rfchain.OpAck, &p.result.Terms, "", p.delivery)
	}, managerDomain))
	if err != nil {
		return err
	}
	for _, p := range payments {
		if compensated(p) {
			p.ack = receipts[p.index].cert
			p.result.AckCertificate = &p.ack
		}
	}
	return nil
}

func benchmarkPercentile(values []float64, percentile float64) float64 {
	if len(values) == 0 {
		return 0
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	position := percentile * float64(len(ordered)-1)
	lower := int(position)
	if lower == len(ordered)-1 {
		return ordered[lower]
	}
	return ordered[lower] + (ordered[lower+1]-ordered[lower])*(position-float64(lower))
}

func benchmarkAddBalance(state *rfchain.State, account, value string, credit bool) error {
	current := state.Accounts[account]
	if current == "" {
		current = "0"
	}
	n, valid := new(big.Int).SetString(current, 10)
	v, valueValid := new(big.Int).SetString(value, 10)
	if !valid || !valueValid || n.Sign() < 0 || v.Sign() <= 0 {
		return errors.New("invalid audit balance")
	}
	if credit {
		n.Add(n, v)
	} else {
		n.Sub(n, v)
	}
	if n.Sign() < 0 {
		return errors.New("audit would overdraw account")
	}
	state.Accounts[account] = n.String()
	return nil
}

// This aggregate audit tolerates overlapping account activity and detects
// double credits, lost source debits, missing nonces/claims, unpaid holds and
// incorrect reputation/deposit changes. Cryptographic proof verification is
// additionally performed by the independent Python auditor after the run.
func benchmarkAudit(cfg rfchain.Config, before, after map[string]*rfchain.State, cases []caseResult) error {
	expected, err := benchmarkCloneStates(before)
	if err != nil {
		return err
	}
	for _, result := range cases {
		p := result.Terms
		if result.ID != p.ID || result.Value != p.Value || expected[p.Source] == nil || expected[p.Destination] == nil {
			return errors.New("invalid benchmark case binding")
		}
		manager := expected[cfg.Manager]
		if result.Terminal == "unavailable" {
			manager.Payments[p.ID] = rfchain.PaymentRecord{Terms: p, Status: "unavailable"}
			continue
		}
		if expected[p.Source].Nonces[p.Sender] != p.Nonce {
			return fmt.Errorf("%s audit nonce order mismatch", p.ID)
		}
		expected[p.Source].Nonces[p.Sender]++
		if err = benchmarkAddBalance(expected[p.Source], p.Sender, p.Value, false); err != nil {
			return err
		}
		if result.Terminal == "direct" {
			if p.Source != p.Destination {
				return errors.New("direct case crosses shards")
			}
			if err = benchmarkAddBalance(expected[p.Source], p.Recipient, p.Value, true); err != nil {
				return err
			}
			expected[p.Source].Payments[p.ID] = rfchain.PaymentRecord{Terms: p, Status: "transferred"}
			continue
		}
		if result.Terminal != "normal" && result.Terminal != "compensated" && result.Terminal != "rolled_back" {
			return fmt.Errorf("unsettled benchmark input %s", p.ID)
		}
		if result.DestinationCertificate == nil {
			return errors.New("destination receipt missing")
		}
		event := result.DestinationCertificate.Entry.Event
		if event.Payment == nil || *event.Payment != p || event.Deadline < event.TimeoutTicks || event.TimeoutTicks != cfg.TimeoutTicks {
			return errors.New("destination terms or timing mismatch")
		}
		manager.NonceClaims[rfchain.Hash([]interface{}{p.Source, p.Sender, p.Nonce})] = p.ID
		record := rfchain.PaymentRecord{Terms: p, Deadline: event.Deadline, TimeoutTicks: event.TimeoutTicks, ArmedAt: event.Deadline - event.TimeoutTicks, Reason: event.Reason}
		b := manager.Brokers[p.Broker]
		if result.Terminal == "rolled_back" {
			if event.Type != "closed" || result.CompensationCertificate == nil {
				return errors.New("rollback case lacks destination closure or source rollback receipt")
			}
			// Source debit was reversed back to sender; net account delta is 0 on both shards.
			if err = benchmarkAddBalance(expected[p.Source], p.Sender, p.Value, true); err != nil {
				return err
			}
			b.Reputation -= cfg.Penalty
			if b.Reputation < 0 {
				b.Reputation = 0
			}
			expected[p.Source].Payments[p.ID] = rfchain.PaymentRecord{Terms: p, Status: "source_rolled_back", Reason: event.Reason}
			record.Status = "closed"
			expected[p.Destination].Payments[p.ID] = record
			manager.Payments[p.ID] = rfchain.PaymentRecord{Terms: p, Status: "rolled_back", Reason: event.Reason}
			manager.Brokers[p.Broker] = b
			continue
		}
		if err = benchmarkAddBalance(expected[p.Source], p.Broker, p.Value, true); err != nil {
			return err
		}
		if err = benchmarkAddBalance(expected[p.Destination], p.Recipient, p.Value, true); err != nil {
			return err
		}
		expected[p.Source].Payments[p.ID] = rfchain.PaymentRecord{Terms: p, Status: "source_paid"}
		if result.Terminal == "normal" {
			if event.Type != "paid" {
				return errors.New("ordinary case has no paid receipt")
			}
			if err = benchmarkAddBalance(expected[p.Destination], p.Broker, p.Value, false); err != nil {
				return err
			}
			b.Reputation += cfg.Reward
			record.Status = "paid"
			expected[p.Destination].Payments[p.ID] = record
			record.Status = "finished"
			manager.Payments[p.ID] = record
		} else {
			if event.Type != "closed" || result.CompensationCertificate == nil || result.AckCertificate == nil {
				return errors.New("compensation case lacks closure/delivery/ack")
			}
			b.Deposit = delta(b.Deposit, p.Value, false)
			b.Reputation -= cfg.Penalty
			if b.Reputation < 0 {
				b.Reputation = 0
			}
			record.Status = "compensated"
			expected[p.Destination].Payments[p.ID] = record
			record.Status = "acked"
			manager.Payments[p.ID] = record
			manager.Outbox[p.ID] = rfchain.Obligation{Payment: p, Value: p.Value, Acked: true}
		}
		manager.Brokers[p.Broker] = b
	}
	for domain, want := range expected {
		got := after[domain]
		if got == nil {
			return fmt.Errorf("%s post-run state missing", domain)
		}
		for _, pair := range []struct {
			name             string
			expected, actual interface{}
		}{
			{"accounts", want.Accounts, got.Accounts}, {"nonces", want.Nonces, got.Nonces}, {"brokers", want.Brokers, got.Brokers}, {"payments", want.Payments, got.Payments}, {"nonce_claims", want.NonceClaims, got.NonceClaims}, {"outbox", want.Outbox, got.Outbox}, {"funding", want.Funding, got.Funding}, {"imported_funding", want.ImportedFunding, got.ImportedFunding},
		} {
			if rfchain.Hash(pair.expected) != rfchain.Hash(pair.actual) {
				return fmt.Errorf("%s aggregate %s audit failed", domain, pair.name)
			}
		}
	}
	return nil
}

func benchmarkWorkload(args []string) error {
	flags := flag.NewFlagSet("benchmark", flag.ContinueOnError)
	run := flags.String("run", "", "fresh initialized run directory")
	dataset := flags.String("dataset", "", "BlockEmulator CSV")
	count := flags.Int("count", 100, "accepted original inputs, maximum 10000")
	concurrency := flags.Int("concurrency", 8, "maximum active originals per wave")
	batchSize := flags.Int("batch-size", 8, "maximum commands per finalized shard block")
	mode := flags.String("mode", "rfchain", "simulation mode: rfchain (rollback-free), nm (normal honest), mm (rollback)")
	faultRate := flags.Int("fault-rate", 0, "per-cross-parent malicious fault probability (0-100)")
	seed := flags.Int64("seed", 42, "deterministic malicious-action seed")
	faultList := flags.String("fault-brokers", "", "comma-separated fixed malicious broker IDs")
	if err := flags.Parse(args); err != nil {
		return err
	}
	normMode := strings.ToLower(strings.TrimSpace(*mode))
	if normMode == "rf-chain" || normMode == "rf" {
		normMode = "rfchain"
	}
	if normMode != "rfchain" && normMode != "nm" && normMode != "mm" {
		return errors.New("mode must be rfchain, nm, or mm")
	}
	if *count < 1 || *count > 10000 || *concurrency < 1 || *concurrency > 10000 || *batchSize < 1 || *batchSize > rfchain.MaxBatchTransactions || *faultRate < 0 || *faultRate > 100 {
		return errors.New("invalid benchmark count, concurrency, batch size or fault rate")
	}
	inputs, hash, err := readWorkload(*dataset, *count)
	if err != nil {
		return err
	}
	e, err := newExperiment(*run, "benchmark")
	if err != nil {
		return err
	}
	shardList := configTXShards(e.cfg)
	shardCount := len(shardList)
	nodesPerShard := 0
	if len(shardList) > 0 {
		nodesPerShard = len(e.cfg.Committees[shardList[0]].Members)
	}
	partition := e.manifest.Partition
	if partition == "" {
		partition = "hash"
	}
	inputs, _, err = applyPartition(inputs, shardCount, partition, e.manifest.PartitionMap)
	if err != nil {
		return e.finish(err)
	}
	effectiveFaultRate := *faultRate
	if normMode == "nm" {
		effectiveFaultRate = 0
	}
	summary := &BenchmarkSummary{
		Mode:                    normMode,
		Partition:               partition,
		Shards:                  shardCount,
		NodesPerShard:           nodesPerShard,
		Brokers:                 len(e.cfg.BrokerURLs),
		FaultRatePercent:        effectiveFaultRate,
		Concurrency:             *concurrency,
		BatchSize:               *batchSize,
		BatchCapacity:           e.cfg.BatchCapacity,
		TXsPerShard:             map[string]int{},
		PhaseSeconds:            map[string]float64{},
		BlocksByDomain:          map[string]int{},
		FaultBrokers:            []string{},
		FaultPolicy:             "honest",
		TimingDefinition:        "After broker registration and initial all-replica audit; before post-run audit/trace serialization. Ends after all original payments/refusals and all manager settlement/rollback/compensation acknowledgements reach quorum finality.",
		CreditLatencyDefinition: "Original admitted into bounded wave to quorum reply proving intended recipient credited; includes wave queueing and admission, excludes subsequent manager settlement/ACK. Refused and rolled-back inputs have no credit-latency sample.",
	}
	for _, ts := range shardList {
		summary.TXsPerShard[ts] = 0
	}
	e.report.Benchmark = summary
	e.report.Dataset, e.report.DatasetHash, e.report.Seed, e.report.FaultRate = *dataset, hash, *seed, effectiveFaultRate
	e.report.Limitations = []string{"Independent RF-Chain real-PBFT implementation; local multi-process cluster is real consensus without WAN bandwidth shaping.", "Bounded phase waves with deterministic source nonce and manager reservation ordering.", "NM = honest baseline, MM = BrokerChain-style source rollback on failure, RF-Chain = rollback-free deposit compensation.", "Snapshot/accounting audits and proof trace serialization occur outside the measured window; replica durable writes, proof/signature validation and finality remain inside."}
	if e.manifest.DatasetHash != hash || e.manifest.AcceptedInputs < *count {
		return e.finish(errors.New("benchmark dataset/count differs from provisioned run"))
	}
	capacity := e.cfg.BatchCapacity
	if capacity == 0 {
		capacity = 1
	}
	if *batchSize > capacity {
		return e.finish(errors.New("benchmark batch size exceeds configured capacity"))
	}
	settings := benchmarkSettings{mode: normMode, count: *count, concurrency: *concurrency, batchSize: *batchSize, faultRate: effectiveFaultRate, seed: *seed, faultBrokers: map[string]bool{}}
	if normMode != "nm" && strings.TrimSpace(*faultList) != "" {
		for _, id := range strings.Split(*faultList, ",") {
			id = strings.TrimSpace(id)
			if e.cfg.BrokerURLs[id] == "" || settings.faultBrokers[id] {
				return e.finish(fmt.Errorf("unknown or duplicate malicious broker %q", id))
			}
			settings.faultBrokers[id] = true
			summary.FaultBrokers = append(summary.FaultBrokers, id)
		}
		sort.Strings(summary.FaultBrokers)
		summary.FaultPolicy = "fixed broker identities; every selected malicious broker attempts a seeded invalid or withheld destination leg"
	} else if effectiveFaultRate > 0 {
		summary.FaultPolicy = "per-cross-parent malicious fault probability"
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(180+*count*10)*time.Second)
	defer cancel()
	if err = e.register(ctx); err != nil {
		return e.finish(err)
	}
	before, err := e.snapshots(ctx)
	if err != nil {
		return e.finish(err)
	}
	planning, err := benchmarkCloneStates(before)
	if err != nil {
		return e.finish(err)
	}
	bytesInBefore, bytesOutBefore := collectClusterBytes(ctx, e.client.HTTPClient, e.cfg)
	driver := &benchmarkDriver{e: e, settings: settings, summary: summary, manager: planning[e.cfg.Manager], nonces: map[string]map[string]uint64{}, rng: rand.New(rand.NewSource(*seed)), trace: []benchmarkTraceRecord{}, blocks: map[string]bool{}}
	for domain, state := range planning {
		driver.nonces[domain] = state.Nonces
	}
	started := time.Now()
	summary.TimingStarted = started.UTC().Format(time.RFC3339Nano)
	for offset := 0; offset < len(inputs); offset += *concurrency {
		end := offset + *concurrency
		if end > len(inputs) {
			end = len(inputs)
		}
		var payments []*benchmarkPayment
		payments, err = driver.planWave(inputs[offset:end], offset, time.Now())
		if err == nil {
			err = driver.wave(ctx, payments)
		}
		if err != nil {
			break
		}
		for _, p := range payments {
			if p.result.Terminal != "unavailable" && p.result.Terminal != "rolled_back" {
				if p.credited.IsZero() {
					err = errors.New("completed benchmark parent lacks recipient credit timestamp")
					break
				}
				p.result.ElapsedSeconds = p.credited.Sub(p.admitted).Seconds()
			}
			summary.TXsPerShard[p.result.Terms.Source]++
			if p.result.Terms.Destination != p.result.Terms.Source {
				summary.TXsPerShard[p.result.Terms.Destination]++
				summary.CrossShardTXs++
			} else {
				summary.DirectTXs++
			}
			e.report.Cases = append(e.report.Cases, p.result)
			e.report.Inputs++
			switch p.result.Terminal {
			case "direct":
				e.report.Direct++
			case "normal":
				e.report.Cross++
				e.report.Ordinary++
				summary.OrdinaryCompleted++
			case "compensated":
				e.report.Cross++
				e.report.Compensated++
				summary.CompensatedCompleted++
			case "rolled_back":
				e.report.Cross++
				e.report.Cancelled++
				summary.RolledBackCount++
			case "unavailable":
				e.report.Unavailable++
				summary.UnavailableCount++
			}
		}
		if err != nil {
			break
		}
	}
	finished := time.Now()
	bytesInAfter, bytesOutAfter := collectClusterBytes(ctx, e.client.HTTPClient, e.cfg)
	summary.CommBytesIn = bytesInAfter - bytesInBefore
	summary.CommBytesOut = bytesOutAfter - bytesOutBefore
	summary.CommBytesTotal = summary.CommBytesIn + summary.CommBytesOut
	if e.report.Inputs > 0 {
		summary.CommBytesPerTX = float64(summary.CommBytesTotal) / float64(e.report.Inputs)
		summary.CrossShardRatioPercent = 100.0 * float64(summary.CrossShardTXs) / float64(e.report.Inputs)
	}
	storageTotal, storageNodes := measureStorageBytes(e.run)
	summary.StorageBytesTotal = storageTotal
	if storageNodes > 0 {
		summary.StorageBytesPerNode = float64(storageTotal) / float64(storageNodes)
	}
	if len(shardList) > 0 {
		mean := 0.0
		for _, ts := range shardList {
			mean += float64(summary.TXsPerShard[ts])
		}
		mean /= float64(len(shardList))
		varSum := 0.0
		for _, ts := range shardList {
			diff := float64(summary.TXsPerShard[ts]) - mean
			varSum += diff * diff
		}
		summary.ShardWorkloadVariance = varSum / float64(len(shardList))
	}
	summary.TimingFinished = finished.UTC().Format(time.RFC3339Nano)
	e.report.WorkloadSeconds = finished.Sub(started).Seconds()
	summary.WorkloadSeconds = e.report.WorkloadSeconds
	delivered := e.report.Direct + e.report.Ordinary + e.report.Compensated
	if summary.WorkloadSeconds > 0 {
		summary.CompletedTPS = float64(e.report.Direct+e.report.Cross) / summary.WorkloadSeconds
		summary.DeliveredTPS = float64(delivered) / summary.WorkloadSeconds
		summary.OfferedTPS = float64(e.report.Inputs) / summary.WorkloadSeconds
	}
	latencies := []float64{}
	for _, result := range e.report.Cases {
		if result.Terminal != "unavailable" && result.Terminal != "rolled_back" {
			latencies = append(latencies, result.ElapsedSeconds)
			summary.CreditLatencyMean += result.ElapsedSeconds
		}
	}
	summary.CreditLatencySamples = len(latencies)
	if len(latencies) > 0 {
		summary.CreditLatencyMean /= float64(len(latencies))
		sort.Float64s(latencies)
		summary.CreditLatencyMin = latencies[0]
		summary.CreditLatencyMax = latencies[len(latencies)-1]
	}
	summary.CreditLatencyMedian, summary.CreditLatencyP95 = benchmarkPercentile(latencies, .5), benchmarkPercentile(latencies, .95)
	if summary.FinalizedBlocks > 0 {
		summary.MeanBlockOccupancy = float64(summary.FinalizedCommands) / float64(summary.FinalizedBlocks)
	}
	auditStarted := time.Now()
	if err == nil {
		var after map[string]*rfchain.State
		after, err = e.snapshots(ctx)
		if err == nil {
			summary.ConservationPassed = e.report.Checks["value_conservation"]
			summary.AllReplicasAgreed = e.report.Checks["all_replica_agreement"]
			err = benchmarkAudit(e.cfg, before, after, e.report.Cases)
		}
		if err == nil {
			for i := range e.report.Cases {
				e.report.Cases[i].Passed = true
				e.report.Cases[i].Checks["aggregate_accounts_nonces_payment_settlement"] = true
				e.report.Cases[i].Checks["conservation_and_replica_agreement"] = true
			}
			e.report.Checks["aggregate_accounts_nonces_payment_settlement"] = true
			e.report.Checks["all_original_inputs_accounted"] = e.report.Inputs == *count && e.report.Direct+e.report.Cross+e.report.Unavailable == *count
			e.report.Checks["all_source_committed_settled"] = e.report.Ordinary+e.report.Compensated+summary.RolledBackCount == e.report.Cross
			if !e.report.Checks["all_original_inputs_accounted"] || !e.report.Checks["all_source_committed_settled"] {
				err = errors.New("benchmark original accounting/settlement counts disagree")
			}
		}
	}
	summary.PostTimingAuditSeconds = time.Since(auditStarted).Seconds()
	traceStarted := time.Now()
	encoder := json.NewEncoder(e.trace)
	for _, record := range driver.trace {
		if writeErr := encoder.Encode(record); writeErr != nil {
			if err == nil {
				err = writeErr
			}
			break
		}
	}
	if syncErr := e.trace.Sync(); syncErr != nil && err == nil {
		err = syncErr
	}
	summary.PostTimingTraceSeconds = time.Since(traceStarted).Seconds()
	if writeErr := writeJSON(filepath.Join(e.run, "benchmark-metrics.json"), summary); writeErr != nil && err == nil {
		err = writeErr
	}
	fmt.Printf("Benchmark mode=%s partition=%s shards=%d delivered=%d rolled_back=%d refused=%d deliveredTPS=%.3f credit-mean=%.3fs credit-p95=%.3fs cross=%.1f%% comm=%.1fKB storage=%.1fKB workload=%.3fs\n",
		summary.Mode, summary.Partition, summary.Shards, delivered, summary.RolledBackCount, e.report.Unavailable, summary.DeliveredTPS, summary.CreditLatencyMean, summary.CreditLatencyP95, summary.CrossShardRatioPercent, float64(summary.CommBytesTotal)/1024.0, float64(summary.StorageBytesTotal)/1024.0, summary.WorkloadSeconds)
	return e.finish(err)
}
