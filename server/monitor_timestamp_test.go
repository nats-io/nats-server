// Copyright 2013-2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package server

import (
	"fmt"
	"testing"
	"time"
)

func TestMonitorConnzTimestampZones(t *testing.T) {
	s := runMonitorServer()
	defer s.Shutdown()
	nc := createClientConnWithName(t, "foo", s)
	defer nc.Close()
	cid, err := nc.GetClientID()
	if err != nil {
		t.Fatal(err)
	}
	c := s.getClient(cid)
	if c == nil {
		t.Fatal("missing client")
	}

	// Simulate a client with local timestamps without changing the process time zone.
	zone := time.FixedZone("west", -7*60*60)
	start := time.Now().Add(-time.Minute).In(zone)
	last := start.Add(time.Second)
	c.mu.Lock()
	c.start, c.last = start, last.UTC()
	c.mu.Unlock()

	url := fmt.Sprintf("http://127.0.0.1:%d/connz", s.MonitorAddr().Port)
	check := func(mode int, url string, state ConnState) {
		t.Helper()
		result := pollConnz(t, s, mode, url, &ConnzOptions{State: state})
		if len(result.Conns) != 1 {
			t.Fatalf("got %d connections, want 1", len(result.Conns))
		}
		ci := result.Conns[0]
		if ci.Start.Location() != time.UTC || ci.LastActivity.Location() != time.UTC {
			t.Errorf("expected UTC connection timestamps, got start %v and last activity %v", ci.Start, ci.LastActivity)
		}
		if !ci.Start.Equal(start) || !ci.LastActivity.Equal(last) {
			t.Errorf("connection times changed: %v, %v", ci.Start, ci.LastActivity)
		}
		if state == ConnClosed && (ci.Stop == nil || ci.Stop.Location() != time.UTC) {
			t.Errorf("expected UTC stop time, got %v", ci.Stop)
		}
	}
	for mode := 0; mode < 2; mode++ {
		check(mode, url, ConnOpen)
	}
	// Incoming messages can leave the last activity in local time.
	c.mu.Lock()
	c.last = last
	c.mu.Unlock()
	for mode := 0; mode < 2; mode++ {
		check(mode, url, ConnOpen)
	}
	nc.Close()
	checkClosedConns(t, s, 1, time.Second)
	for mode := 0; mode < 2; mode++ {
		check(mode, url+"?state=closed", ConnClosed)
	}
}
