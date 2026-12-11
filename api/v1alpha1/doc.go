// Package v1alpha1 holds AX's AgentService API (ax.v1alpha1), copied from
// github.com/google/ax/pkg/apis/v1alpha1/agent_service.proto with only
// go_package changed, so AX clients work against agentservice unchanged.
package v1alpha1

//go:generate protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative agent_service.proto
