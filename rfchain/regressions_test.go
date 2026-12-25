package rfchain

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func pbftApplyFixture(t *testing.T, h *harness, domain string, c Command) Certificate {
	t.Helper()
	if c.Actor != "" {
		SignCommand(&c, h.keys[c.Actor])
	}
	if c.Type == OpSourcePay && c.Payment != nil {
		SignBrokerCommand(&c, h.keys[c.Payment.Broker])
	}
	prev := genesisHash(h.cfg, domain, h.states[domain])
	ts := h.states[domain].Clock
	if ts == 0 {
		ts = uint64(1760000000000)
	}
	next, e, err := h.states[domain].Apply(h.cfg, c)
	if err != nil {
		t.Fatalf("%s on %s: %v", c.Type, domain, err)
	}
	h.states[domain] = next
	h.sequence++
	entry := Entry{Network: h.cfg.Network, Domain: domain, Height: uint64(h.sequence), Previous: prev, Timestamp: ts, CommandHash: CommandHash(c), StateRoot: next.Root(), Event: e}
	prop := Proposal{Height: entry.Height, Previous: prev, Timestamp: ts, Command: c}
	leader := PBFTLeader(h.cfg, domain, 0)
	ppVote := SignPBFTVote(PBFTVote{Network: h.cfg.Network, Domain: domain, View: 0, Height: entry.Height, Previous: prev, Digest: EntryHash(entry), Stage: PBFTPrePrepareStage, Member: leader}, h.members[domain][leader])
	dec := PBFTDecision{Prepared: PBFTPrepared{PrePrepare: PBFTPrePrepare{Vote: ppVote, Value: PBFTValue{Proposal: prop, Entry: entry}}}}
	for _, m := range h.cfg.Committees[domain].Members[:3] {
		pv := ppVote
		pv.Member, pv.Stage = m.ID, PBFTPrepareStage
		dec.Prepared.Prepares = append(dec.Prepared.Prepares, SignPBFTVote(pv, h.members[domain][m.ID]))
		pv.Stage = PBFTCommitStage
		dec.Commits = append(dec.Commits, SignPBFTVote(pv, h.members[domain][m.ID]))
	}
	blk, err := NewBlockProof(entry, c)
	if err != nil {
		t.Fatal(err)
	}
	cert := Certificate{Phase: "final", Entry: entry, Block: blk, PBFT: &dec}
	for _, m := range h.cfg.Committees[domain].Members[:3] {
		cert.Signatures = append(cert.Signatures, SignBlockHeader(blk.Header, m.ID, h.members[domain][m.ID]))
	}
	return cert
}

func TestRegression_CrossShardClockSkewTolerance(t *testing.T) {
	h := fixture(t)
	h.cfg.Consensus = "pbft-v3"
	h.cfg.TimeoutTicks = 3000
	base := uint64(1760000000000)
	h.states["MS0"].Clock = base
	h.states["TS0"].Clock = base + 100 // 95ms ahead of TS1, within MaxClockSkewMillis
	h.states["TS1"].Clock = base + 5

	fund := h.command(OpFund, nil, "broker")
	fund.BrokerID, fund.Liquid = "broker", "200"
	fc := pbftApplyFixture(t, h, "TS0", fund)
	reg := h.command(OpRegister, nil, "broker", fc)
	reg.BrokerID = "broker"
	pbftApplyFixture(t, h, "MS0", reg)

	p := terms("skew-ok", "50", 0)
	res := pbftApplyFixture(t, h, "MS0", h.command(OpReserve, p, "alice"))
	src := pbftApplyFixture(t, h, "TS0", h.command(OpSourcePay, p, "alice", res))
	pbftApplyFixture(t, h, "TS1", h.command(OpArm, p, "", src))

	h.states["TS1"].Clock = base + 15
	attempt := h.command(OpAttempt, p, "broker")
	attempt.Attempt = &Attempt{Recipient: "bob", Value: "50"}
	paid := pbftApplyFixture(t, h, "TS1", attempt)
	if paid.Entry.Event.Type != "paid" {
		t.Fatalf("expected honest attempt to pay, got %+v", paid.Entry.Event)
	}
	h.states["MS0"].Clock = base + 20
	fin := pbftApplyFixture(t, h, "MS0", h.command(OpFinish, p, "", paid))
	if fin.Entry.Event.Type != "finished" {
		t.Fatalf("expected manager finish to succeed within skew bound, got %+v", fin.Entry.Event)
	}
	// Skew exceeding MaxClockSkewMillis must still be rejected.
	if err := armedTimingFor(h.cfg, PaymentRecord{ArmedAt: base + 1000, TimeoutTicks: 3000, Deadline: base + 4000}, base); err == nil {
		t.Fatal("accepted destination clock far behind source timestamp")
	}
	if err := terminalTimingFor(h.cfg, Event{Type: "paid", Timestamp: base, Deadline: base + 4000, TimeoutTicks: 3000}); err == nil {
		t.Fatal("accepted terminal proof predating source timestamp beyond skew bound")
	}
}

func TestRegression_LeaderDoesNotSelfEquivocateAcrossLoopTicks(t *testing.T) {
	h, e, _ := pbftPhaseFixture(t)
	leaderID := PBFTLeader(h.cfg, "MS0", 0)
	e.member = leaderID
	e.key = h.members["MS0"][leaderID]
	cmd := pbftTick(h, "no-self-equiv", 0)
	e.persistent.Pending = &cmd
	e.persistent.Changing = false
	e.persistent.Round.PrePrepare = nil

	first := e.tryProposeLocked()
	if len(first) == 0 || e.persistent.Round.PrePrepare == nil {
		t.Fatal("expected leader to record PRE-PREPARE synchronously inside tryProposeLocked")
	}
	time.Sleep(15 * time.Millisecond)
	second := e.tryProposeLocked()
	if len(second) != 0 {
		t.Fatalf("expected second tick not to emit conflicting PRE-PREPARE, got %d messages", len(second))
	}
}

func TestRegression_FollowerClearsStalePendingAfterProgress(t *testing.T) {
	h, members, client := pbftNetworkFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	p := &PaymentTerms{ID: "stale-pending-pay", Source: "TS0", Destination: "TS1", Sender: "alice", Recipient: "bob", Value: "50", Nonce: 0}
	cmdA := Command{ID: "stale-A", Type: OpUnavailable, Actor: "alice", Payment: p}
	SignCommand(&cmdA, h.keys["alice"])
	cmdB := Command{ID: "winner-B", Type: OpUnavailable, Actor: "alice", Payment: p}
	SignCommand(&cmdB, h.keys["alice"])

	follower := members[3].replica.consensus
	follower.mu.Lock()
	follower.timeout = 400 * time.Millisecond
	x := clonePBFT(cmdA)
	follower.persistent.Pending = &x
	follower.lastProgress = time.Now().Add(-1 * time.Second)
	follower.mu.Unlock()

	if _, err := client.Commit(ctx, "MS0", cmdB); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := follower.Snapshot()
		if snap.Height >= 2 && snap.Pending == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	snap1 := follower.Snapshot()
	if snap1.Pending != nil {
		t.Fatalf("expected stale Pending to be cleared, still %+v", snap1.Pending)
	}
	viewAfterClear := snap1.View
	time.Sleep(1000 * time.Millisecond)
	if got := follower.Snapshot().View; got != viewAfterClear {
		t.Fatalf("follower kept triggering view changes after clearing stale Pending: %d -> %d", viewAfterClear, got)
	}
}

func TestRegression_CatchUpRotatesPastByzantinePeer(t *testing.T) {
	h, members, client := pbftNetworkFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	members[3].down.Store(true)
	if _, err := client.Commit(ctx, "MS0", pbftTick(h, "catchup-h1", 0)); err != nil {
		t.Fatal(err)
	}
	byz := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, []PBFTDecision{{}})
	}))
	defer byz.Close()

	follower := members[3].replica.consensus
	follower.mu.Lock()
	ms := follower.cfg.Committees["MS0"]
	ms.Members[0].URL = byz.URL
	follower.cfg.Committees["MS0"] = ms
	follower.mu.Unlock()

	members[3].down.Store(false)
	follower.catchUp()
	if got := members[3].replica.Snapshot().Height; got != 1 {
		t.Fatalf("expected lagging follower to catch up past Byzantine peer 0 to height 1, got %d", got)
	}
}

func TestRegression_SelfReportedGammaRejectedOnFund(t *testing.T) {
	h := fixture(t)
	f := h.command(OpFund, nil, "broker")
	f.BrokerID, f.Liquid, f.Gamma = "broker", "200", 1000000
	h.reject("TS0", f)
}

func TestRegression_BatchAppliedMarkerDoesNotDuplicateChildEvents(t *testing.T) {
	cfg, _, state, batch, _ := signedBatchFixture(t, 20)
	next, event, err := state.Apply(cfg, batch)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := next.Applied[batch.ID]
	if !ok || marker.Type != "batched" || len(marker.Batch) != 0 {
		t.Fatalf("expected compact batch marker without duplicated child events, got %+v", marker)
	}
	for _, child := range batch.Batch {
		if _, ok := next.Applied[child.ID]; !ok {
			t.Fatalf("missing child event %s in Applied", child.ID)
		}
	}
	// Replay must reconstruct the exact full batch event.
	_, replayedEvent, err := next.Apply(cfg, batch)
	if err != nil || Hash(replayedEvent) != Hash(event) {
		t.Fatalf("batch replay event mismatch: %v", err)
	}
}

func TestRegression_NewViewValuePreservedWithoutPrepared(t *testing.T) {
	h, e, _ := pbftPhaseFixture(t)
	e.cfg.Consensus = "pbft-v3"
	oldTS := uint64(time.Now().Add(-10 * time.Second).UnixMilli())
	p := Proposal{Height: e.persistent.Height, Previous: e.persistent.Previous, Timestamp: oldTS, Command: pbftTick(h, "nv-preserved", 0)}
	entry, err := e.hooks.Evaluate(p)
	if err != nil {
		t.Fatal(err)
	}
	val := PBFTValue{Proposal: p, Entry: entry}
	var changes []PBFTViewChange
	for i := 0; i < 3; i++ {
		m := h.cfg.Committees["MS0"].Members[i].ID
		vc := PBFTViewChange{Network: h.cfg.Network, Domain: "MS0", View: 1, Height: 1, Previous: p.Previous, Member: m, Prepared: nil}
		changes = append(changes, SignPBFTViewChange(vc, h.members["MS0"][m]))
	}
	nvLeader := PBFTLeader(h.cfg, "MS0", 1)
	nv := SignPBFTNewView(PBFTNewView{Network: h.cfg.Network, Domain: "MS0", View: 1, Height: 1, Previous: p.Previous, Member: nvLeader, Changes: changes, Value: &val}, h.members["MS0"][nvLeader])
	if _, err := e.handleLocked(PBFTEnvelope{NewView: &nv}); err != nil {
		t.Fatal(err)
	}
	ppVote := SignPBFTVote(PBFTVote{Network: h.cfg.Network, Domain: "MS0", View: 1, Height: 1, Previous: p.Previous, Digest: EntryHash(entry), Stage: PBFTPrePrepareStage, Member: nvLeader}, h.members["MS0"][nvLeader])
	pp := PBFTPrePrepare{Vote: ppVote, Value: val}
	if _, err := e.handleLocked(PBFTEnvelope{PrePrepare: &pp}); err != nil {
		t.Fatalf("certified NEW-VIEW value should skip fresh clock-skew bound: %v", err)
	}
}

func TestRegression_DelayedPrePrepareRetryAcceptedWithinAgeWindow(t *testing.T) {
	h, e, _ := pbftPhaseFixture(t)
	e.cfg.Consensus = "pbft-v3"
	makePP := func(id string, ts uint64) PBFTPrePrepare {
		p := Proposal{Height: e.persistent.Height, Previous: e.persistent.Previous, Timestamp: ts, Command: pbftTick(h, id, 0)}
		entry, err := e.hooks.Evaluate(p)
		if err != nil {
			t.Fatal(err)
		}
		leader := PBFTLeader(h.cfg, "MS0", 0)
		v := SignPBFTVote(PBFTVote{Network: h.cfg.Network, Domain: "MS0", View: 0, Height: p.Height, Previous: p.Previous, Digest: EntryHash(entry), Stage: PBFTPrePrepareStage, Member: leader}, h.members["MS0"][leader])
		return PBFTPrePrepare{Vote: v, Value: PBFTValue{Proposal: p, Entry: entry}}
	}
	// Too old (>5s) must be rejected.
	tooOld := makePP("too-old", uint64(time.Now().Add(-6*time.Second).UnixMilli()))
	if _, err := e.handleLocked(PBFTEnvelope{PrePrepare: &tooOld}); err == nil {
		t.Fatal("accepted fresh PRE-PREPARE older than age window")
	}
	// Too far in future (>250ms) must still be rejected.
	tooFuture := makePP("too-future", uint64(time.Now().Add(600*time.Millisecond).UnixMilli()))
	if _, err := e.handleLocked(PBFTEnvelope{PrePrepare: &tooFuture}); err == nil {
		t.Fatal("accepted fresh PRE-PREPARE beyond future clock-skew bound")
	}
	// 800ms delayed / retried PRE-PREPARE must succeed (slow disk / 500ms retry).
	delayed := makePP("delayed-ok", uint64(time.Now().Add(-800*time.Millisecond).UnixMilli()))
	if _, err := e.handleLocked(PBFTEnvelope{PrePrepare: &delayed}); err != nil {
		t.Fatalf("rejected legitimate 800ms delayed PRE-PREPARE: %v", err)
	}
}

func TestRegression_SelectBrokerForRouteAvoidsMultiShardDeadlock(t *testing.T) {
	h := fixture(t)
	h.register()
	h.members["TS2"] = map[string]ed25519.PrivateKey{}
	committee := Committee{}
	for i := 0; i < 4; i++ {
		id := "TS2-n" + string(rune('0'+i))
		k := keyFor(id)
		h.members["TS2"][id] = k
		committee.Members = append(committee.Members, Member{ID: id, PublicKey: hex.EncodeToString(k.Public().(ed25519.PublicKey))})
	}
	h.cfg.Committees["TS2"] = committee
	h.cfg.Genesis["TS2"] = map[string]string{"dave": "0", "broker2": "200"}
	h.cfg.Genesis["TS0"]["broker2"] = "200"
	h.keys["dave"] = keyFor("dave")
	h.keys["broker2"] = keyFor("broker2")
	h.cfg.AccountKeys["dave"] = hex.EncodeToString(h.keys["dave"].Public().(ed25519.PublicKey))
	h.cfg.AccountKeys["broker2"] = hex.EncodeToString(h.keys["broker2"].Public().(ed25519.PublicKey))
	h.states["TS0"].Accounts["broker2"] = "200"
	h.states["TS2"] = NewState(h.cfg, "TS2")

	f2 := h.command(OpFund, nil, "broker2")
	f2.BrokerID, f2.Liquid = "broker2", "200"
	_, fc2 := h.apply("TS0", f2)
	r2 := h.command(OpRegister, nil, "broker2", fc2)
	r2.BrokerID = "broker2"
	h.apply("MS0", r2)
	b2 := h.states["MS0"].Brokers["broker2"]
	b2.Reputation = 90
	h.states["MS0"].Brokers["broker2"] = b2

	// Route TS0 -> TS2 must select broker2 (not higher-rep broker absent from TS2).
	selected, err := SelectBrokerForRoute(h.states["MS0"], h.cfg, "TS0", "TS2", "20")
	if err != nil || selected != "broker2" {
		t.Fatalf("expected broker2 for TS0->TS2, got %q err=%v", selected, err)
	}
	p := &PaymentTerms{ID: "ts0-to-ts2-ok", Source: "TS0", Destination: "TS2", Sender: "alice", Recipient: "dave", Broker: "broker2", Value: "20", Nonce: 0}
	h.apply("MS0", h.command(OpReserve, p, "alice"))

	// If no broker serves TS1 -> TS2, OpUnavailable must succeed cleanly.
	pNone := &PaymentTerms{ID: "ts1-to-ts2-none", Source: "TS1", Destination: "TS2", Sender: "bob", Recipient: "dave", Value: "20", Nonce: 0}
	h.apply("MS0", h.command(OpUnavailable, pNone, "bob"))
}
