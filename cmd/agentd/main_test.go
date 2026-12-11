package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/rakyll/agy-substrate/api/v1alpha1"
)

// fakeAgy replays real `agy --output-format stream-json` output and records its args.
const fakeAgy = `#!/bin/sh
echo "$@" >> "$(dirname "$0")/args"
cat <<'EOF'
{"event":"init","conversation_id":"conv-1","init":{"cwd":"/tmp"}}
{"event":"step_update","step_update":{"step_index":0,"state":"DONE","step_type":"user_input"}}
{"event":"step_update","step_update":{"step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"echo hi"}}}}
{"event":"step_update","step_update":{"step_index":2,"state":"DONE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"echo hi"},"output":"hi"}}}
{"event":"step_update","step_update":{"step_index":3,"state":"ACTIVE","step_type":"agent_response","text_delta":"done"}}
{"event":"result","result":{"conversation_id":"conv-1","status":"SUCCESS","response":"done","usage":{"input_tokens":10,"output_tokens":2,"cache_read_tokens":3,"total_tokens":12}}}
EOF
`

func TestSession(t *testing.T) {
	bin := t.TempDir()
	*agyBin = filepath.Join(bin, "agy")
	os.WriteFile(*agyBin, []byte(fakeAgy), 0o755)
	ws := t.TempDir()
	a, err := load(ws)
	if err != nil {
		t.Fatal(err)
	}
	h := a.handler()

	send := func(text string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/send", strings.NewReader(`{"sessionId":"s1","input":{"text":"`+text+`"}}`)))
		if rec.Code != http.StatusOK {
			t.Fatalf("send: %d %s", rec.Code, rec.Body)
		}
		waitIdle(t, a)
	}
	send("first")
	send("second")

	var got []string
	for _, ev := range a.events {
		switch e := ev.Type.(type) {
		case *pb.Event_Status:
			got = append(got, e.Status.Status.String())
		case *pb.Event_Input:
			got = append(got, "input:"+e.Input.Text)
		case *pb.Event_Output:
			got = append(got, "output:"+e.Output.Text)
		case *pb.Event_ToolUse:
			got = append(got, "tool_use:"+e.ToolUse.Text)
		case *pb.Event_ToolResult:
			got = append(got, "tool_result")
		}
	}
	turn := "STATUS_RUNNING input:%s tool_use:echo hi tool_result output:done STATUS_COMPLETED STATUS_IDLE"
	want := strings.ReplaceAll(turn, "%s", "first") + " " + strings.ReplaceAll(turn, "%s", "second")
	if strings.Join(got, " ") != want {
		t.Fatalf("events:\n got %s\nwant %s", strings.Join(got, " "), want)
	}
	if a.events[len(a.events)-1].Seq != int64(len(a.events)) {
		t.Fatal("seq is not contiguous")
	}

	args, _ := os.ReadFile(filepath.Join(bin, "args"))
	if lines := strings.Split(strings.TrimSpace(string(args)), "\n"); len(lines) != 2 || !strings.Contains(lines[1], "--conversation conv-1") {
		t.Fatalf("second run should continue the conversation, args:\n%s", args)
	}

	// Restart: state comes back from the volume.
	b, err := load(ws)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.events) != len(a.events) || b.conversation != "conv-1" || b.session.GetId() != "s1" {
		t.Fatalf("reloaded state mismatch: %d events, conv %q", len(b.events), b.conversation)
	}
}

func waitIdle(t *testing.T, a *agent) {
	t.Helper()
	for range 200 {
		a.mu.Lock()
		idle := a.session.Status == pb.Status_STATUS_IDLE && a.cancel == nil
		a.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("session never became idle")
}
