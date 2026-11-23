package main

import "sort"

type reference struct {
	ID, UserID string
	Seq        int64
	Poison     bool
}

type expectedEvent struct {
	reference
	sink, dlt bool
}

type userReport struct {
	UserID                               string
	Expected, Sink, DLT, OrderViolations int64
	Missing                              int64
	MissingPreview                       []int64
}

type report struct {
	Expected, Sink, DLTRecords, DLTUnique         int64
	Duplicates, Missing, Invalid, OrderViolations int64
	PendingProducer                               int64
	Stable, Complete                              bool
	Users                                         []userReport
}

type userState struct {
	userReport
	events        []*expectedEvent
	maxWrittenSeq int64
}

type auditor struct {
	report   report
	expected map[string]*expectedEvent
	users    map[string]*userState
}

func newAuditor() *auditor {
	return &auditor{expected: make(map[string]*expectedEvent), users: make(map[string]*userState)}
}

func (a *auditor) addExpected(e reference) {
	a.report.Expected++
	if e.ID == "" || e.UserID == "" || e.Seq < 1 || a.expected[e.ID] != nil {
		a.report.Invalid++
		return
	}
	u := a.users[e.UserID]
	if u == nil {
		u = &userState{userReport: userReport{UserID: e.UserID}}
		a.users[e.UserID] = u
	}
	e.UserID = u.UserID
	entry := &expectedEvent{reference: e}
	a.expected[e.ID] = entry
	u.events = append(u.events, entry)
	u.Expected++
}

func (a *auditor) match(e reference, inDLT bool) *expectedEvent {
	want := a.expected[e.ID]
	if want == nil || want.UserID != e.UserID || want.Seq != e.Seq || want.Poison != inDLT || (inDLT && !e.Poison) {
		a.report.Invalid++
		return nil
	}
	return want
}

func (a *auditor) addSink(e reference) {
	a.report.Sink++
	want := a.match(e, false)
	if want == nil {
		return
	}
	if want.sink {
		a.report.Invalid++
		return
	}
	want.sink = true
	u := a.users[e.UserID]
	u.Sink++
	if e.Seq < u.maxWrittenSeq {
		u.OrderViolations++
		a.report.OrderViolations++
	}
	if e.Seq > u.maxWrittenSeq {
		u.maxWrittenSeq = e.Seq
	}
}

func (a *auditor) addDLT(e reference) {
	a.report.DLTRecords++
	want := a.match(e, true)
	if want == nil || want.dlt {
		return
	}
	want.dlt = true
	a.report.DLTUnique++
	a.users[e.UserID].DLT++
}

func (u *userState) missingRange(first, last int64) {
	if first > last {
		return
	}
	u.Missing += last - first + 1
	for n := first; n <= last && len(u.MissingPreview) < 20; n++ {
		u.MissingPreview = append(u.MissingPreview, n)
		if n == last {
			break
		}
	}
}

func (a *auditor) finish(stable bool, pending, duplicates int64) report {
	r := a.report
	r.Stable = stable
	r.PendingProducer = pending
	r.Duplicates = duplicates
	for _, u := range a.users {
		sort.Slice(u.events, func(i, j int) bool { return u.events[i].Seq < u.events[j].Seq })
		var last int64
		for _, e := range u.events {
			if e.Seq == last {
				r.Invalid++
				continue
			}
			u.missingRange(last+1, e.Seq-1)
			if !e.sink && !e.dlt {
				u.missingRange(e.Seq, e.Seq)
			}
			last = e.Seq
		}
		r.Missing += u.Missing
		r.Users = append(r.Users, u.userReport)
	}
	sort.Slice(r.Users, func(i, j int) bool { return r.Users[i].UserID < r.Users[j].UserID })
	r.Complete = r.Expected > 0 && r.Missing == 0 && r.Invalid == 0 && pending == 0 && stable
	return r
}
