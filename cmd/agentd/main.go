// Command agentd runs inside a Substrate actor and hosts exactly one
// AgentService session. It runs the agy CLI for each input and turns its
// stream-json output into ax.v1alpha1 Events.
//
// HTTP API (protojson bodies), reached through the atenet router:
//
//	GET  /readyz          wakeup probe
//	POST /send            SendRequest -> Session (409 while running)
//	GET  /session         Session
//	GET  /events?since=N  NDJSON Events after N, then follows new ones
//	POST /cancel          cancels the running input (409 when idle)
//
// The session and its events live under /workspace/.session, a durable
// volume, so they survive suspend/resume.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	pb "github.com/rakyll/agy-substrate/api/v1alpha1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	addr      = flag.String("addr", ":80", "listen address")
	workspace = flag.String("workspace", "/workspace", "agent working directory")
	agyBin    = flag.String("agy", "agy", "path to the agy CLI")
)

func main() {
	flag.Parse()
	if home := os.Getenv("HOME"); home != "" {
		os.MkdirAll(home, 0o755)
	}
	a, err := load(*workspace)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("agentd listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, a.handler()))
}

// agent is the single session this actor hosts.
type agent struct {
	dir string // state directory

	mu           sync.Mutex
	session      *pb.Session // nil until the first input
	conversation string      // agy conversation ID, for --conversation
	events       []*pb.Event
	changed      chan struct{} // closed and replaced on every publish
	cancel       func()        // set while an input runs
}

type state struct {
	Session      json.RawMessage `json:"session"`
	Conversation string          `json:"conversation,omitempty"`
}

func load(ws string) (*agent, error) {
	a := &agent{dir: filepath.Join(ws, ".session"), changed: make(chan struct{})}
	if err := os.MkdirAll(a.dir, 0o755); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(a.dir, "state.json"))
	if os.IsNotExist(err) {
		return a, nil
	} else if err != nil {
		return nil, err
	}
	var st state
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, err
	}
	a.session, a.conversation = &pb.Session{}, st.Conversation
	if err := protojson.Unmarshal(st.Session, a.session); err != nil {
		return nil, err
	}
	if f, err := os.Open(filepath.Join(a.dir, "events.jsonl")); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(nil, 16<<20)
		for sc.Scan() {
			ev := &pb.Event{}
			if protojson.Unmarshal(sc.Bytes(), ev) == nil {
				a.events = append(a.events, ev)
			}
		}
		f.Close()
	}
	// The process died mid-input (e.g. the actor was suspended): end it.
	if a.session.GetStatus() == pb.Status_STATUS_RUNNING {
		a.mu.Lock()
		a.finish(pb.Status_STATUS_FAILED, "agent restarted while processing the input", nil)
		a.mu.Unlock()
	}
	return a, nil
}

func (a *agent) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("POST /send", a.send)
	mux.HandleFunc("GET /session", a.getSession)
	mux.HandleFunc("GET /events", a.streamEvents)
	mux.HandleFunc("POST /cancel", a.cancelInput)
	return mux
}

// ---- handlers ---------------------------------------------------------------

func (a *agent) send(w http.ResponseWriter, r *http.Request) {
	req := &pb.SendRequest{}
	if !readProto(w, r, req) {
		return
	}
	text := req.GetInput().GetText()
	if strings.TrimSpace(text) == "" {
		http.Error(w, "input.text must not be blank", http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.session == nil {
		mode := req.GetPermissionMode()
		if mode == pb.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
			mode = pb.PermissionMode_PERMISSION_MODE_BYPASS
		}
		a.session = &pb.Session{
			Id: req.GetSessionId(), Atespace: req.GetAtespace(),
			Status: pb.Status_STATUS_IDLE, PermissionMode: mode, CreateTime: timestamppb.Now(),
		}
	}
	if a.session.Status == pb.Status_STATUS_RUNNING {
		http.Error(w, "session is already processing an input", http.StatusConflict)
		return
	}

	args := []string{"--print", text, "--output-format", "stream-json"}
	if a.session.PermissionMode == pb.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS {
		args = append(args, "--mode", "accept-edits")
	} else {
		args = append(args, "--dangerously-skip-permissions")
	}
	if a.conversation != "" {
		args = append(args, "--conversation", a.conversation)
	}
	if os.Getenv("GEMINI_API_KEY") != "" { // use the API key instead of Google sign-in
		args = append(args, `--settings={"modelProvider":"gemini"}`)
	}
	cmd := exec.Command(*agyBin, args...)
	cmd.Dir = filepath.Dir(a.dir)
	stdout, _ := cmd.StdoutPipe()
	var stderr tailBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		http.Error(w, "starting agy: "+err.Error(), http.StatusInternalServerError)
		return
	}
	canceled := false
	a.cancel = func() { canceled = true; cmd.Process.Kill() }

	a.session.Status = pb.Status_STATUS_RUNNING
	a.publish(&pb.Event{Type: &pb.Event_Status{Status: &pb.StatusEvent{Status: pb.Status_STATUS_RUNNING}}})
	a.publish(&pb.Event{Type: &pb.Event_Input{Input: &pb.InputEvent{Text: text}}})
	writeProto(w, a.session)

	go func() {
		result := a.translate(stdout)
		err := cmd.Wait()

		a.mu.Lock()
		defer a.mu.Unlock()
		a.cancel = nil
		switch {
		case canceled:
			a.finish(pb.Status_STATUS_CANCELED, "canceled", nil)
		case result != nil && result.Status == "SUCCESS":
			a.finish(pb.Status_STATUS_COMPLETED, "", result.Usage.proto())
		case result != nil:
			a.finish(pb.Status_STATUS_FAILED, firstNonEmpty(result.Error, result.Status), result.Usage.proto())
		default:
			a.finish(pb.Status_STATUS_FAILED, fmt.Sprintf("agy exited without a result: %v: %s", err, stderr.String()), nil)
		}
	}()
}

func (a *agent) getSession(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.session == nil {
		http.Error(w, "no session yet", http.StatusNotFound)
		return
	}
	writeProto(w, a.session)
}

func (a *agent) streamEvents(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher, _ := w.(http.Flusher)
	for {
		a.mu.Lock()
		pending := a.events[min(int(max(since, 0)), len(a.events)):]
		changed := a.changed
		a.mu.Unlock()

		for _, ev := range pending {
			b, _ := protojson.Marshal(ev)
			w.Write(append(b, '\n'))
			since = ev.Seq
		}
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
			return
		case <-changed:
		}
	}
}

func (a *agent) cancelInput(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cancel == nil {
		http.Error(w, "session is not processing an input", http.StatusConflict)
		return
	}
	a.cancel()
	w.WriteHeader(http.StatusNoContent)
}

// ---- agy stream-json -> events ----------------------------------------------

type agyUsage struct {
	InputTokens     int64 `json:"input_tokens"`
	OutputTokens    int64 `json:"output_tokens"`
	CacheReadTokens int64 `json:"cache_read_tokens"`
	TotalTokens     int64 `json:"total_tokens"`
}

func (u *agyUsage) proto() *pb.Usage {
	if u == nil {
		return nil
	}
	return &pb.Usage{InputTokens: u.InputTokens, OutputTokens: u.OutputTokens, CachedTokens: u.CacheReadTokens, TotalTokens: u.TotalTokens}
}

type agyResult struct {
	Status string    `json:"status"`
	Error  string    `json:"error"`
	Usage  *agyUsage `json:"usage"`
}

type agyLine struct {
	Event          string `json:"event"`
	ConversationID string `json:"conversation_id"`
	StepUpdate     *struct {
		StepIndex     int    `json:"step_index"`
		State         string `json:"state"`
		StepType      string `json:"step_type"`
		ToolName      string `json:"tool_name"`
		TextDelta     string `json:"text_delta"`
		ThinkingDelta string `json:"thinking_delta"`
		ToolInfo      struct {
			Parameters map[string]any `json:"parameters"`
		} `json:"tool_info"`
	} `json:"step_update"`
	Result *agyResult `json:"result"`
	Error  *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// translate publishes events for agy's output and returns its final result.
func (a *agent) translate(r io.Reader) *agyResult {
	var result *agyResult
	toolStarted := map[int]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var l agyLine
		if json.Unmarshal(sc.Bytes(), &l) != nil {
			continue
		}
		var evs []*pb.Event
		switch {
		case l.Event == "init" && l.ConversationID != "":
			a.mu.Lock()
			a.conversation = l.ConversationID
			a.save()
			a.mu.Unlock()
		case l.Result != nil:
			result = l.Result
		case l.Error != nil:
			evs = append(evs, &pb.Event{Type: &pb.Event_Error{Error: &pb.ErrorEvent{Text: l.Error.Message}}})
		case l.StepUpdate != nil:
			s := l.StepUpdate
			if s.ThinkingDelta != "" {
				evs = append(evs, &pb.Event{Type: &pb.Event_Thinking{Thinking: &pb.ThinkingEvent{Text: s.ThinkingDelta}}})
			}
			if s.TextDelta != "" && s.StepType == "agent_response" {
				evs = append(evs, &pb.Event{Type: &pb.Event_Output{Output: &pb.OutputEvent{Text: s.TextDelta}}})
			}
			if s.StepType == "tool" && !toolStarted[s.StepIndex] {
				toolStarted[s.StepIndex] = true
				evs = append(evs, &pb.Event{Type: &pb.Event_ToolUse{ToolUse: &pb.ToolUseEvent{Tool: s.ToolName, Text: summarize(s.ToolInfo.Parameters)}}})
			}
			if s.StepType == "tool" && s.State == "DONE" {
				evs = append(evs, &pb.Event{Type: &pb.Event_ToolResult{ToolResult: &pb.ToolResultEvent{Tool: s.ToolName}}})
			}
		}
		if len(evs) > 0 {
			a.mu.Lock()
			for _, ev := range evs {
				a.publish(ev)
			}
			a.mu.Unlock()
		}
	}
	return result
}

// summarize renders tool parameters as a short one-liner.
func summarize(params map[string]any) string {
	for _, k := range []string{"CommandLine", "AbsolutePath", "TargetFile", "Url", "Query"} {
		if v, ok := params[k].(string); ok {
			return v
		}
	}
	b, _ := json.Marshal(params)
	if len(b) > 200 {
		b = append(b[:200], "..."...)
	}
	return string(b)
}

// ---- state ------------------------------------------------------------------

// finish ends the current input. Callers hold a.mu.
func (a *agent) finish(st pb.Status, errMsg string, usage *pb.Usage) {
	if errMsg != "" {
		a.publish(&pb.Event{Type: &pb.Event_Error{Error: &pb.ErrorEvent{Text: errMsg}}})
	}
	a.publish(&pb.Event{Type: &pb.Event_Status{Status: &pb.StatusEvent{Status: st, Error: errMsg, Usage: usage}}})
	a.session.Status = pb.Status_STATUS_IDLE
	a.publish(&pb.Event{Type: &pb.Event_Status{Status: &pb.StatusEvent{Status: pb.Status_STATUS_IDLE}}})
}

// publish appends an event, persists it and wakes streamers. Callers hold a.mu.
func (a *agent) publish(ev *pb.Event) {
	ev.Seq, ev.Time = int64(len(a.events))+1, timestamppb.Now()
	a.events = append(a.events, ev)
	a.session.UpdateTime = ev.Time
	if f, err := os.OpenFile(filepath.Join(a.dir, "events.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
		b, _ := protojson.Marshal(ev)
		f.Write(append(b, '\n'))
		f.Close()
	}
	a.save()
	close(a.changed)
	a.changed = make(chan struct{})
}

// save persists the session. Callers hold a.mu.
func (a *agent) save() {
	sb, _ := protojson.Marshal(a.session)
	b, _ := json.Marshal(state{Session: sb, Conversation: a.conversation})
	p := filepath.Join(a.dir, "state.json")
	if os.WriteFile(p+".tmp", b, 0o644) == nil {
		os.Rename(p+".tmp", p)
	}
}

// ---- helpers ----------------------------------------------------------------

func readProto(w http.ResponseWriter, r *http.Request, m proto.Message) bool {
	b, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err == nil {
		err = protojson.Unmarshal(b, m)
	}
	if err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeProto(w http.ResponseWriter, m proto.Message) {
	b, _ := protojson.Marshal(m)
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func firstNonEmpty(s ...string) string {
	for _, v := range s {
		if v != "" {
			return v
		}
	}
	return ""
}

// tailBuffer keeps the last 4 KiB written to it.
type tailBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf.Write(p)
	if t.buf.Len() > 4096 {
		t.buf.Next(t.buf.Len() - 4096)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(t.buf.String())
}
