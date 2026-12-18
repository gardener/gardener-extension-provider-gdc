// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gdc

import (
	"context"
	"fmt"
	"net"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gardener/gardener-extension-provider-gdc/integration/pkg/gdcloud"
)

const (
	defaultClientQPS          = 100.0
	defaultClientBurst        = 150
	defaultDialTimeout        = 10 * time.Second
	defaultKeepAlivePeriod    = 30 * time.Second
	defaultDialMaxAttempts    = 3
	defaultDialInitialBackoff = 500 * time.Millisecond
	kubeconfigMaxAttempts     = 4
)

// GetUserClusterKubeconfig fetches credentials for a user cluster using the gdcloud CLI.
// It saves the credentials to a temporary kubeconfig file in /tmp/ and returns the path to this file.
func GetUserClusterKubeconfig(gdcloudClient *gdcloud.TestingClient, zone, project, cluster string) (string, error) {
	kubeconfigPath := fmt.Sprintf("/tmp/%s-kubeconfig", cluster)
	if err := os.Setenv("KUBECONFIG", kubeconfigPath); err != nil {
		return "", fmt.Errorf("unable to set KUBECONFIG variable %w", err)
	}
	var (
		result []byte
		err    error
	)
	for attempt := 1; attempt <= kubeconfigMaxAttempts; attempt++ {
		result, err = gdcloudClient.Exec("clusters", "get-credentials", cluster, "--project="+project, "--zone="+zone, "--standard")
		if err == nil {
			break
		}
		if attempt < kubeconfigMaxAttempts {
			time.Sleep(time.Duration(attempt) * 2 * time.Second)
		}
	}
	if err != nil {
		return "", fmt.Errorf("failed to get cluster credentials (output: %s): %w", result, err)
	}
	if err := injectHermeticEnvIntoKubeconfig(kubeconfigPath, gdcloudClient.ConfigDir()); err != nil {
		return "", fmt.Errorf("failed to inject hermetic env to kubeconfig: %w", err)
	}
	return kubeconfigPath, nil
}

// GetUserClusterClient creates a new client for a given user cluster.
// It first calls GetUserClusterKubeconfig to obtain the cluster's credentials,
// then builds and returns a client configured to communicate with that cluster.
func GetUserClusterClient(gdcloudClient *gdcloud.TestingClient, zone, project, cluster string, scheme *runtime.Scheme) (client.WithWatch, error) {
	kubeconfigPath, err := GetUserClusterKubeconfig(gdcloudClient, zone, project, cluster)
	if err != nil {
		return nil, fmt.Errorf("unable to get cluster credential: %w", err)
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	if err != nil {
		return nil, fmt.Errorf("error building kubeconfig: %w", err)
	}
	config.Dial = defaultRetryingDialContext()
	config.QPS = defaultClientQPS
	config.Burst = defaultClientBurst
	return client.NewWithWatch(config, client.Options{
		Scheme: scheme,
	})
}

// GetGlobalClient creates a new client for a global api server.
func GetGlobalClient(gdcloudClient *gdcloud.TestingClient, scheme *runtime.Scheme) (client.WithWatch, error) {
	kubeconfigPath := "/tmp/global-api-kubeconfig"
	if err := os.Setenv("KUBECONFIG", kubeconfigPath); err != nil {
		return nil, fmt.Errorf("unable to set KUBECONFIG variable %w", err)
	}
	var (
		result []byte
		err    error
	)
	for attempt := 1; attempt <= kubeconfigMaxAttempts; attempt++ {
		result, err = gdcloudClient.Exec("clusters", "get-credentials", "global-api")
		if err == nil {
			break
		}
		if attempt < kubeconfigMaxAttempts {
			time.Sleep(time.Duration(attempt) * 2 * time.Second)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster credentials (output: %s): %w", result, err)
	}
	if err := injectHermeticEnvIntoKubeconfig(kubeconfigPath, gdcloudClient.ConfigDir()); err != nil {
		return nil, fmt.Errorf("failed to inject hermetic env to kubeconfig: %w", err)
	}
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	if err != nil {
		return nil, fmt.Errorf("error building kubeconfig: %w", err)
	}
	config.Dial = defaultRetryingDialContext()
	config.QPS = defaultClientQPS
	config.Burst = defaultClientBurst
	return client.NewWithWatch(config, client.Options{
		Scheme: scheme,
	})
}

type dialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

func defaultRetryingDialContext() dialContextFunc {
	baseDialer := &net.Dialer{
		Timeout:   defaultDialTimeout,
		KeepAlive: defaultKeepAlivePeriod,
	}
	return newRetryingDialContext(baseDialer.DialContext, defaultDialMaxAttempts, defaultDialInitialBackoff, sleepWithContext)
}

// newRetryingDialContext wraps a DialContext function with bounded retries so
// brief DNS or TCP connect timeouts do not fail presubmit test setup or cleanup.
func newRetryingDialContext(
	dialFn dialContextFunc,
	maxAttempts int,
	initialBackoff time.Duration,
	sleepFn func(context.Context, time.Duration) error,
) dialContextFunc {
	if maxAttempts <= 0 {
		maxAttempts = defaultDialMaxAttempts
	}
	if initialBackoff <= 0 {
		initialBackoff = defaultDialInitialBackoff
	}
	if sleepFn == nil {
		sleepFn = sleepWithContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		var (
			conn net.Conn
			err  error
		)
		backoff := initialBackoff
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			conn, err = dialFn(ctx, network, addr)
			if err == nil || attempt == maxAttempts || ctx.Err() != nil {
				return conn, err
			}
			if sleepErr := sleepFn(ctx, backoff); sleepErr != nil {
				return nil, err
			}
			backoff *= 2
		}
		return conn, err
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// injectHermeticEnvIntoKubeconfig injects the given config directory into the
// generated kubeconfig's ExecConfig for HOME and XDG_CONFIG_HOME.
// This ensures that any downstream tools (e.g. client-go) running the gdcloud
// auth plugin do so hermetically using the same temporary config directory.
func injectHermeticEnvIntoKubeconfig(path, configDir string) error {
	rawCfg, err := clientcmd.LoadFromFile(path)
	if err != nil {
		return fmt.Errorf("failed to load kubeconfig %s: %w", path, err)
	}

	for _, authInfo := range rawCfg.AuthInfos {
		if authInfo.Exec != nil {
			var env []clientcmdapi.ExecEnvVar
			for _, e := range authInfo.Exec.Env {
				if e.Name != "HOME" && e.Name != "XDG_CONFIG_HOME" {
					env = append(env, e)
				}
			}
			env = append(env,
				clientcmdapi.ExecEnvVar{Name: "HOME", Value: configDir},
				clientcmdapi.ExecEnvVar{Name: "XDG_CONFIG_HOME", Value: configDir},
			)
			authInfo.Exec.Env = env
		}
	}

	if err := clientcmd.WriteToFile(*rawCfg, path); err != nil {
		return fmt.Errorf("failed to write kubeconfig %s: %w", path, err)
	}

	return nil
}
