package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

// LiveEdit is the compact edit the browser's live "pulse" shows.
type LiveEdit struct {
	T            time.Time `json:"t"`
	Wiki         string    `json:"wiki"`
	Title        string    `json:"title"`
	User         string    `json:"user"`
	Bot          bool      `json:"bot"`
	Unregistered bool      `json:"unregistered"`
	Delta        int       `json:"delta"`
	New          bool      `json:"new"`
	Revert       bool      `json:"revert"`
}

// Feed reads Kafka and broadcasts to the hub. It uses no consumer group and
// starts at the newest offset: every API replica wants *all* live messages
// (fan-out), and nobody needs history replayed into a live view.
type Feed struct {
	Brokers []string
	Wikis   map[string]bool // edits from these wikis go to the pulse
	Hub     *Hub
	Logger  *slog.Logger
}

func (f *Feed) Run(ctx context.Context) error {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(f.Brokers...),
		kgo.ConsumeTopics(kafka.TopicEdits, kafka.TopicDetections, kafka.TopicTrending),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := kafka.WaitReady(ctx, cl); err != nil {
		return err
	}
	f.Logger.Info("live feed consuming", "topics", []string{kafka.TopicEdits, kafka.TopicDetections, kafka.TopicTrending})
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) { f.Logger.Warn("feed fetch error", "topic", t, "err", err) })
		fetches.EachRecord(func(r *kgo.Record) {
			switch r.Topic {
			case kafka.TopicDetections:
				f.Hub.Broadcast(Message{Event: "detection", Data: r.Value})
			case kafka.TopicTrending:
				f.Hub.Broadcast(Message{Event: "trending", Data: r.Value})
			case kafka.TopicEdits:
				if m, ok := f.edit(r.Value); ok {
					f.Hub.Broadcast(m)
				}
			}
		})
	}
}

func (f *Feed) edit(raw []byte) (Message, bool) {
	rc, err := wiki.Parse(raw)
	if err != nil || rc.IsCanary() || !rc.IsArticleEdit() || (len(f.Wikis) > 0 && !f.Wikis[rc.Wiki]) {
		return Message{}, false
	}
	b, _ := json.Marshal(LiveEdit{
		T: rc.Meta.DT, Wiki: rc.Wiki, Title: rc.Title, User: rc.User, Bot: rc.Bot,
		Unregistered: wiki.IsUnregistered(rc.User), Delta: rc.SizeDelta(),
		New: rc.Type == "new", Revert: rc.Revert().IsRevert,
	})
	return Message{Event: "edit", Data: b}, true
}
