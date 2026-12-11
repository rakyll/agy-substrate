// Command agy-chat is a minimal AgentService client: a REPL that sends each
// line to one session and prints the agent's output.
//
//	kubectl -n agentservice port-forward svc/agentservice 8080:80
//	go run ./cmd/agy-chat
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"

	pb "github.com/rakyll/agy-substrate/api/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	server := flag.String("server", "localhost:8080", "agentservice address")
	flag.Parse()
	log.SetFlags(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	conn, err := grpc.NewClient(*server, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	c := pb.NewAgentServiceClient(conn)

	var id string
	var seq int64

	in := bufio.NewScanner(os.Stdin)
	for fmt.Print("> "); in.Scan(); fmt.Print("> ") {
		text := strings.TrimSpace(in.Text())
		if text == "" {
			continue
		}
		s, err := c.Send(ctx, &pb.SendRequest{SessionId: id, Input: &pb.InputEvent{Text: text}})
		if err != nil {
			log.Printf("error: %v", err)
			continue
		}
		if id == "" {
			id = s.Id
			fmt.Printf("(session %s)\n", id)
		}
		seq = follow(ctx, c, id, seq)
		if ctx.Err() != nil {
			return
		}
	}
}

// follow prints events after seq until the session is idle again.
func follow(ctx context.Context, c pb.AgentServiceClient, id string, seq int64) int64 {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.StreamEvents(ctx, &pb.StreamEventsRequest{SessionId: id, SinceSeq: seq})
	if err != nil {
		log.Printf("error: %v", err)
		return seq
	}
	for {
		ev, err := stream.Recv()
		if err != nil {
			log.Printf("stream: %v", err)
			return seq
		}
		seq = ev.Seq
		switch t := ev.Type.(type) {
		case *pb.Event_Output:
			fmt.Print(t.Output.Text)
		case *pb.Event_ToolUse:
			fmt.Printf("\n  [%s] %s\n", t.ToolUse.Tool, t.ToolUse.Text)
		case *pb.Event_Error:
			fmt.Printf("\n  error: %s\n", t.Error.Text)
		case *pb.Event_Status:
			switch t.Status.Status {
			case pb.Status_STATUS_IDLE:
				fmt.Println()
				return seq
			case pb.Status_STATUS_CLOSED:
				fmt.Println("\n(session closed)")
				os.Exit(0)
			}
		}
	}
}
