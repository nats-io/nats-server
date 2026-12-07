package dispatch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func TestRejectInvalid(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ tenant, id string; payload []byte }{
		{"a.*","x",[]byte("test")}, {"a","",[]byte("test")}, {"a","x",nil}, {"a","x",make([]byte,MaxPayload+1)},
	} {
		if _, err := Publish(ctx,nil,tc.tenant,tc.id,tc.payload); err == nil { t.Fatal("accepted invalid input") }
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := Publish(cancelled,nil,"a","x",[]byte("test")); !errors.Is(err,context.Canceled) { t.Fatal(err) }
	if err := ConsumeOne(ctx,nil,nil); err == nil { t.Fatal("accepted nil handler") }
}

func TestJetStreamDispatch(t *testing.T) {
	s, err := server.NewServer(&server.Options{Port:-1, JetStream:true, StoreDir:t.TempDir()})
	if err != nil { t.Fatal(err) }
	go s.Start()
	defer s.Shutdown()
	if !s.ReadyForConnections(10*time.Second) { t.Fatal("server not ready") }
	nc, err := nats.Connect(s.ClientURL())
	if err != nil { t.Fatal(err) }
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil { t.Fatal(err) }
	_, err = js.AddStream(&nats.StreamConfig{Name:"TASKS", Subjects:[]string{"agent.tasks.*"}, Storage:nats.MemoryStorage, Retention:nats.WorkQueuePolicy, Duplicates:time.Minute})
	if err != nil { t.Fatal(err) }
	_, err = js.AddConsumer("TASKS",&nats.ConsumerConfig{Durable:"worker", AckPolicy:nats.AckExplicitPolicy, AckWait:time.Second, MaxDeliver:3})
	if err != nil { t.Fatal(err) }
	sub, err := js.PullSubscribe("agent.tasks.*","worker",nats.Bind("TASKS","worker"))
	if err != nil { t.Fatal(err) }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := Publish(ctx,js,"tenant","task",[]byte("payload"))
	if err != nil || first.Duplicate { t.Fatalf("first publish: %v %v",first,err) }
	second, err := Publish(ctx,js,"tenant","task",[]byte("payload"))
	if err != nil || !second.Duplicate || second.Sequence != first.Sequence { t.Fatalf("retry: %v %v",second,err) }
	failure := errors.New("handler failed")
	if err := ConsumeOne(ctx,sub,func(context.Context,*nats.Msg) error{return failure}); !errors.Is(err,failure) { t.Fatalf("expected handler error, got %v",err) }
	if err := ConsumeOne(ctx,sub,func(_ context.Context,m *nats.Msg) error {
		if string(m.Data)!="payload" { t.Fatal("unexpected payload") }
		md,err:=m.Metadata()
		if err!=nil { return err }
		if md.NumDelivered<2 { t.Fatal("expected redelivery") }
		return nil
	}); err != nil { t.Fatal(err) }
}
