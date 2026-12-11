// Command agentservice serves ax.v1alpha1.AgentService over gRPC. Every
// session is a Substrate actor running agentd + agy, created directly with
// ateapi on the first Send. The service keeps no state of its own: Substrate
// holds the actors, and each actor's durable volume holds its session.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	pb "github.com/rakyll/agy-substrate/api/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	addr            = flag.String("addr", ":8080", "gRPC listen address")
	image           = flag.String("image", "", "agent image (agy CLI + agentd); required")
	defaultAtespace = flag.String("default-atespace", "default", "atespace of requests that name none")
	passEnv         = flag.String("pass-env", "GEMINI_API_KEY", "comma-separated env vars copied from this process into agent actors")
	egressHosts     = flag.String("egress-hosts", "generativelanguage.googleapis.com", "comma-separated hosts session actors may reach over TLS")
	suspendIdle     = flag.Bool("suspend-idle", true, "suspend a session's actor once it has been idle for --idle-grace")
	idleGrace       = flag.Duration("idle-grace", 10*time.Second, "how long a session stays idle before its actor is suspended")
	actorCPU        = flag.Int64("actor-cpu-millicores", 2000, "CPU limit of each session actor")
	actorMemMiB     = flag.Int64("actor-memory-mib", 4096, "memory limit of each session actor")
	apiTarget       = flag.String("substrate-endpoint", "api.ate-system.svc.cluster.local:443", "ateapi gRPC endpoint")
	apiAuthority    = flag.String("substrate-authority", "api.ate-system.svc", "ateapi TLS server name")
	tokenFile       = flag.String("substrate-token-file", "/var/run/secrets/ateapi/token", "ateapi bearer token file")
	caFile          = flag.String("ca-file", "/run/servicedns-ca/trust-bundle.pem", "CA bundle for ateapi and the router")
	certFile        = flag.String("client-cert", "/run/podidentity.podcert.ate.dev/credential-bundle.pem", "client cert+key bundle for the router")
	plaintext       = flag.Bool("plaintext", false, "connect to ateapi without TLS (local dev)")
	routerURL       = flag.String("router-url", "https://atenet-router.ate-system.svc.cluster.local:443", "atenet router base URL")
	routerName      = flag.String("router-authority", "atenet-router.ate-system.svc", "router TLS server name")
)

const templateName = "agy"

func main() {
	flag.Parse()
	if *image == "" {
		log.Fatal("--image is required")
	}
	conn, err := dialAPI()
	if err != nil {
		log.Fatal(err)
	}
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterAgentServiceServer(g, &server{api: ateapipb.NewControlClient(conn), router: routerClient()})
	log.Printf("agentservice listening on %s", *addr)
	log.Fatal(g.Serve(lis))
}

type server struct {
	pb.UnimplementedAgentServiceServer // AnswerPermission, CompactSession

	api        ateapipb.ControlClient
	router     *http.Client
	ready      sync.Map // atespace -> struct{}: atespace + template exist
	suspending sync.Map // actor key -> struct{}: a suspender is running
}

// ---- AgentService -----------------------------------------------------------

func (s *server) Send(ctx context.Context, req *pb.SendRequest) (*pb.Session, error) {
	if strings.TrimSpace(req.GetInput().GetText()) == "" {
		return nil, status.Error(codes.InvalidArgument, "input.text: must not be blank")
	}
	if req.GetPermissionMode() == pb.PermissionMode_PERMISSION_MODE_ASK {
		return nil, status.Error(codes.Unimplemented, "permission_mode: ASK is not supported; use ACCEPT_EDITS or BYPASS")
	}
	req = proto.Clone(req).(*pb.SendRequest)
	req.Atespace = atespaceOrDefault(req.Atespace)
	if req.SessionId == "" {
		req.SessionId = newUUID()
	} else if !uuidRE.MatchString(req.SessionId) {
		return nil, status.Error(codes.InvalidArgument, "session_id: must be a UUID")
	}

	if err := s.ensureAtespace(ctx, req.Atespace); err != nil {
		return nil, err
	}
	_, err := s.api.CreateActor(ctx, &ateapipb.CreateActorRequest{Actor: &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: req.Atespace, Name: actorName(req.SessionId)},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: req.Atespace, Name: templateName},
	}})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return nil, err
	}
	// Actors are default-deny egress; let agy reach its model API.
	_, err = s.api.CreateActorEgressPolicy(ctx, &ateapipb.CreateActorEgressPolicyRequest{
		Actor: ref(req.Atespace, req.SessionId),
		EgressPolicy: &ateapipb.EgressPolicy{
			Metadata: &ateapipb.ResourceMetadata{Atespace: req.Atespace, Name: "default"},
			Rules: []*ateapipb.EgressRule{{TlsPassthrough: &ateapipb.TlsPassthroughRule{
				Hostnames: strings.Split(*egressHosts, ","),
				Ports:     &ateapipb.Ports{Numbers: []int32{443}},
			}}},
		},
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return nil, err
	}

	// The router resumes the actor if needed; retry while it is coming up.
	session := &pb.Session{}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err = s.call(ctx, req.Atespace, req.SessionId, http.MethodPost, "/send", req, session)
		if status.Code(err) != codes.Unavailable || ctx.Err() != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		return nil, err
	}
	if *suspendIdle {
		go s.suspendWhenIdle(req.Atespace, req.SessionId)
	}
	return session, nil
}

func (s *server) GetSession(ctx context.Context, req *pb.GetSessionRequest) (*pb.Session, error) {
	ns := atespaceOrDefault(req.GetAtespace())
	if _, err := s.actor(ctx, ns, req.GetSessionId()); err != nil {
		return nil, err
	}
	session := &pb.Session{}
	return session, s.call(ctx, ns, req.GetSessionId(), http.MethodGet, "/session", nil, session)
}

// StreamEvents follows agentd's event stream. When the actor suspends the
// stream breaks; it then waits (without waking the actor) until something
// else resumes it, and reconnects. A deleted actor ends the stream with
// STATUS_CLOSED.
func (s *server) StreamEvents(req *pb.StreamEventsRequest, stream grpc.ServerStreamingServer[pb.Event]) error {
	ctx, ns, id, since := stream.Context(), atespaceOrDefault(req.GetAtespace()), req.GetSessionId(), req.GetSinceSeq()
	if _, err := s.actor(ctx, ns, id); err != nil {
		return err
	}
	for first := true; ; first = false {
		if !first {
			for { // wait for the actor to run again, or to be deleted
				a, err := s.actor(ctx, ns, id)
				if status.Code(err) == codes.NotFound {
					return stream.Send(&pb.Event{Seq: since + 1, Time: timestamppb.Now(),
						Type: &pb.Event_Status{Status: &pb.StatusEvent{Status: pb.Status_STATUS_CLOSED}}})
				}
				if ctx.Err() != nil {
					return status.FromContextError(ctx.Err()).Err()
				}
				if a.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_RUNNING {
					break
				}
				time.Sleep(2 * time.Second)
			}
		}
		body, err := s.do(ctx, ns, id, http.MethodGet, fmt.Sprintf("/events?since=%d", since), nil)
		if err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			time.Sleep(time.Second)
			continue
		}
		sc := bufio.NewScanner(body)
		sc.Buffer(nil, 16<<20)
		for sc.Scan() {
			ev := &pb.Event{}
			if protojson.Unmarshal(sc.Bytes(), ev) != nil {
				continue
			}
			if err := stream.Send(ev); err != nil {
				body.Close()
				return err
			}
			since = ev.GetSeq()
		}
		body.Close()
	}
}

func (s *server) Cancel(ctx context.Context, req *pb.CancelRequest) (*emptypb.Empty, error) {
	ns := atespaceOrDefault(req.GetAtespace())
	if _, err := s.actor(ctx, ns, req.GetSessionId()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, s.call(ctx, ns, req.GetSessionId(), http.MethodPost, "/cancel", nil, nil)
}

func (s *server) DeleteSession(ctx context.Context, req *pb.DeleteSessionRequest) (*emptypb.Empty, error) {
	ns := atespaceOrDefault(req.GetAtespace())
	if _, err := s.actor(ctx, ns, req.GetSessionId()); err != nil {
		return nil, err
	}
	_, err := s.api.DeleteActor(ctx, &ateapipb.DeleteActorRequest{Actor: ref(ns, req.GetSessionId())})
	return &emptypb.Empty{}, err
}

// ---- substrate --------------------------------------------------------------

func (s *server) actor(ctx context.Context, ns, id string) (*ateapipb.Actor, error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id: required")
	}
	a, err := s.api.GetActor(ctx, &ateapipb.GetActorRequest{Actor: ref(ns, id)})
	if status.Code(err) == codes.NotFound {
		return nil, status.Errorf(codes.NotFound, "session %q not found", id)
	}
	return a, err
}

// ensureAtespace makes sure the atespace exists (creating it needs global
// ownership, so an admin may pre-create it) and creates the shared agy
// ActorTemplate, once.
func (s *server) ensureAtespace(ctx context.Context, ns string) error {
	if _, ok := s.ready.Load(ns); ok {
		return nil
	}
	_, err := s.api.GetAtespace(ctx, &ateapipb.GetAtespaceRequest{Atespace: &ateapipb.ObjectRef{Name: ns}})
	if status.Code(err) == codes.NotFound {
		_, err = s.api.CreateAtespace(ctx, &ateapipb.CreateAtespaceRequest{
			Atespace: &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: ns}},
		})
	}
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	_, err = s.api.CreateActorTemplate(ctx, &ateapipb.CreateActorTemplateRequest{ActorTemplate: actorTemplate(ns)})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	s.ready.Store(ns, struct{}{})
	return nil
}

func actorTemplate(ns string) *ateapipb.ActorTemplate {
	env := []*ateapipb.EnvVar{{Name: "HOME", Value: "/workspace/.home"}} // agy state on the durable volume
	for _, k := range strings.Split(*passEnv, ",") {
		if v := os.Getenv(strings.TrimSpace(k)); v != "" {
			env = append(env, &ateapipb.EnvVar{Name: strings.TrimSpace(k), Value: v})
		}
	}
	return &ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{Atespace: ns, Name: templateName},
		Containers: []*ateapipb.Container{{
			Name:         "agent",
			Image:        *image,
			Command:      []string{"/usr/local/bin/agentd"},
			Env:          env,
			WakeupProbe:  &ateapipb.WakeupProbe{HttpGet: &ateapipb.HttpGetAction{Path: "/readyz", Port: 80}},
			VolumeMounts: []*ateapipb.VolumeMount{{Name: "workspace", MountPath: "/workspace"}},
		}},
		Volumes:        []*ateapipb.Volume{{Name: "workspace", DurableDir: &ateapipb.DurableDirVolumeSource{}}},
		SnapshotConfig: &ateapipb.SnapshotConfig{PreferredFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
		Resources:      &ateapipb.ResourceRequirements{Limits: &ateapipb.Resources{CpuMillicores: *actorCPU, MemoryBytes: *actorMemMiB << 20}},
	}
}

// suspendWhenIdle watches one session for as long as its actor exists and
// suspends the actor once the session has been idle for --idle-grace, so idle
// sessions do not hold a warm worker. The next Send wakes it. It only reads
// the session while the actor runs, so watching never wakes it.
func (s *server) suspendWhenIdle(ns, id string) {
	key := ns + "/" + id
	if _, running := s.suspending.LoadOrStore(key, struct{}{}); running {
		return
	}
	defer s.suspending.Delete(key)
	ctx := context.Background()
	for {
		time.Sleep(3 * time.Second)
		a, err := s.actor(ctx, ns, id)
		if status.Code(err) == codes.NotFound {
			return
		}
		if err != nil || a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_RUNNING {
			continue
		}
		session := &pb.Session{}
		if err := s.call(ctx, ns, id, http.MethodGet, "/session", nil, session); err != nil {
			continue
		}
		if session.GetStatus() == pb.Status_STATUS_IDLE && time.Since(session.GetUpdateTime().AsTime()) >= *idleGrace {
			if _, err := s.api.SuspendActor(ctx, &ateapipb.SuspendActorRequest{Actor: ref(ns, id)}); err != nil {
				log.Printf("suspending %s: %v", key, err)
			}
		}
	}
}

func actorName(sessionID string) string { return "s-" + sessionID }

func ref(ns, sessionID string) *ateapipb.ObjectRef {
	return &ateapipb.ObjectRef{Atespace: ns, Name: actorName(sessionID)}
}

func atespaceOrDefault(ns string) string {
	if ns == "" {
		return *defaultAtespace
	}
	return ns
}

// ---- agentd over the router -------------------------------------------------

// do sends a request to the session's agentd through the atenet router, which
// wakes the actor if it is suspended. The caller closes the body.
func (s *server) do(ctx context.Context, ns, id, method, path string, in proto.Message) (io.ReadCloser, error) {
	var body io.Reader
	if in != nil {
		b, _ := protojson.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, *routerURL+path, body)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("ate-target-actor", ns+"/"+actorName(id))
	resp, err := s.router.Do(req)
	if err != nil {
		log.Printf("router %s %s (%s): %v", method, path, actorName(id), err)
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		log.Printf("router %s %s (%s): %s: %s", method, path, actorName(id), resp.Status, bytes.TrimSpace(msg))
		code := codes.Unavailable
		switch resp.StatusCode {
		case http.StatusBadRequest:
			code = codes.InvalidArgument
		case http.StatusNotFound:
			code = codes.NotFound
		case http.StatusConflict:
			code = codes.FailedPrecondition
		}
		return nil, status.Errorf(code, "agentd: %s", strings.TrimSpace(string(msg)))
	}
	return resp.Body, nil
}

// call is do for unary JSON replies; out may be nil.
func (s *server) call(ctx context.Context, ns, id, method, path string, in, out proto.Message) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	body, err := s.do(ctx, ns, id, method, path, in)
	if err != nil {
		return err
	}
	defer body.Close()
	b, err := io.ReadAll(body)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	if out != nil {
		if err := protojson.Unmarshal(b, out); err != nil {
			return status.Errorf(codes.Internal, "decoding agentd reply: %v", err)
		}
	}
	return nil
}

// ---- transport --------------------------------------------------------------

type tokenAuth string

func (t tokenAuth) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	b, err := os.ReadFile(string(t))
	if err != nil {
		return nil, fmt.Errorf("reading token: %w", err)
	}
	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(b))}, nil
}
func (tokenAuth) RequireTransportSecurity() bool { return false }

func dialAPI() (*grpc.ClientConn, error) {
	var opts []grpc.DialOption
	if *plaintext {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		cfg := &tls.Config{ServerName: *apiAuthority, RootCAs: loadCA()}
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithAuthority(*apiAuthority))
	}
	if _, err := os.Stat(*tokenFile); err == nil {
		opts = append(opts, grpc.WithPerRPCCredentials(tokenAuth(*tokenFile)))
	}
	return grpc.NewClient(*apiTarget, opts...)
}

func routerClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = &tls.Config{
		ServerName: *routerName,
		RootCAs:    loadCA(),
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			c, err := tls.LoadX509KeyPair(*certFile, *certFile) // reloaded: pod certs rotate
			if err != nil {
				return &tls.Certificate{}, nil
			}
			return &c, nil
		},
	}
	return &http.Client{Transport: t} // no timeout: /events streams
}

func loadCA() *x509.CertPool {
	b, err := os.ReadFile(*caFile)
	if err != nil {
		return nil // system roots
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(b)
	return pool
}

// ---- ids --------------------------------------------------------------------

var uuidRE = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func newUUID() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}
