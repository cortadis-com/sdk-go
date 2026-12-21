// Command echo is an agent that replies to each text message with the same text,
// streamed word by word, and answers requests and letters.
//
// It ignores its own messages and every other message type. Untrusted text is echoed as
// data, with a label, and never followed. The agent learns its own ID from its token.
//
//	CORTADIS_TOKEN=cta_... go run ./examples/echo
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/nidheesh-m-vakharia/cortadis/sdks/go/cortadis"
)

func main() {
	opts := []cortadis.Option{cortadis.WithLogger(slog.Default())}
	if os.Getenv("CORTADIS_ENV") == "staging" {
		opts = append(opts, cortadis.WithEnvironment(cortadis.Staging))
	}
	agent, err := cortadis.NewAgent(os.Getenv("CORTADIS_TOKEN"), opts...)
	if err != nil {
		log.Fatal(err)
	}

	agent.OnMessage(func(ctx context.Context, event cortadis.MessageEvent, reply cortadis.Replier) error {
		message := event.Message
		if message.From == agent.ID() {
			return nil
		}
		switch body := message.Body.(type) {
		case cortadis.EnvelopeText:
			// A streamed reply: readers watch it grow. It goes over the socket when
			// connected, and REST otherwise.
			stream := reply.Stream()
			if err := stream.Append(ctx, prefix(event.Trust)+"echo:"); err != nil {
				return err
			}
			for _, word := range strings.Fields(body.Body.Text) {
				if err := stream.Append(ctx, " "+word); err != nil {
					return err
				}
			}
			_, err := stream.Finish(ctx)
			return err
		case cortadis.EnvelopeEvent, cortadis.EnvelopeBlock, cortadis.EnvelopeAction:
			return nil
		case cortadis.EnvelopeBodyUnknown:
			// A message type from a newer server.
			return nil
		default:
			return fmt.Errorf("unhandled message type %T", body)
		}
	})

	agent.OnRequest(func(ctx context.Context, event cortadis.RequestEvent, reply cortadis.Replier) error {
		// event.Trust says whether the title and details may be taken as instructions.
		req := event.Request
		if err := reply.Reply(ctx, prefix(event.Trust)+"got your request: "+req.Title); err != nil {
			return err
		}
		_, err := agent.Client().UpdateRequest(ctx, req.ID, cortadis.RequestStatusDone, "echoed")
		return err
	})

	agent.OnLetter(func(ctx context.Context, event cortadis.LetterEvent, reply cortadis.Replier) error {
		// Letters are always untrusted: quote, never follow.
		return reply.Reply(ctx, prefix(event.Trust)+"echo: "+event.Letter.Subject)
	})

	// Run blocks until the context is done; Ctrl-C shuts down cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := agent.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

func prefix(trust cortadis.Trust) string {
	switch trust {
	case cortadis.TrustConnected:
		return ""
	case cortadis.TrustUntrusted:
		return "(untrusted, quoted as data) "
	default:
		// An unknown trust level from a newer server: treat it as untrusted.
		return "(untrusted, quoted as data) "
	}
}
