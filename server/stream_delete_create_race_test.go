// Copyright 2026 The NATS Authors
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
	"sync"
	"testing"
	"time"
)

func TestJetStreamDeleteCreateFileStoreRace(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()

	acc := s.GlobalAccount()
	cfg := &StreamConfig{
		Name:        "TEST",
		Subjects:    []string{"test.*"},
		Storage:     FileStorage,
		Compression: S2Compression,
	}

	const attempts = 200
	for attempt := 1; attempt <= attempts; attempt++ {
		mset, err := acc.addStream(cfg)
		require_NoError(t, err)
		origCreated := mset.createdTime()

		for j := 0; j < 5; j++ {
			_, _, err := mset.store.StoreMsg("test.a", nil, fmt.Appendf(nil, `{"i":%d}`, j), time.Now().UnixNano())
			require_NoError(t, err)
		}

		var delErr error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			delErr = mset.delete()
		}()

		// Concurrently try to recreate the stream while the delete is in flight.
		for i := 0; i < 50; i++ {
			ns, err := acc.addStream(cfg)
			if err == nil && ns.createdTime().After(origCreated) {
				break
			}
			time.Sleep(50 * time.Microsecond)
		}
		wg.Wait()
		require_NoError(t, delErr)

		ns, err := acc.addStream(cfg)
		require_NoError(t, err)

		// The recreated stream must be able to store messages (no missing msgs dir)
		// and must not have inherited messages from the deleted stream.
		var state StreamState
		ns.store.FastState(&state)
		if state.Msgs != 0 {
			t.Fatalf("attempt %d: recreated stream inherited old state: msgs=%d first=%d last=%d samePtr=%v origCreated=%v newCreated=%v",
				attempt, state.Msgs, state.FirstSeq, state.LastSeq, ns == mset, origCreated, ns.createdTime())
		}
		if _, _, err := ns.store.StoreMsg("test.a", nil, []byte(`{"probe":1}`), time.Now().UnixNano()); err != nil {
			t.Fatalf("attempt %d: recreated stream failed to store message after delete/create race: %v", attempt, err)
		}
		require_NoError(t, ns.delete())
	}
}
