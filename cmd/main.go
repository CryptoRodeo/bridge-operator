package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	apiclients "github.com/CryptoRodeo/bridge-operator/internal/apiclients"
	watchers "github.com/CryptoRodeo/bridge-operator/internal/watchers"
	"github.com/sirupsen/logrus"
	"github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	var kubeconfig string
	var kiteURL string
	var namespace string

	// CLI flags
	flag.StringVar(&kubeconfig, "kubeconfig", getEnvOrDefault("KUBECONFIG", ""), "Path to kubeconfig file (optional, uses in-cluster config if not provided)")
	flag.StringVar(&kiteURL, "kite-url", getEnvOrDefault("KITE_URL", ""), "Kite API base URL")
	flag.StringVar(&namespace, "namespace", getEnvOrDefault("WATCH_NAMESPACE", ""), "Namespace to watch (empty for all namespaces)")
	flag.Parse()

	// Setup logging
	logger := logrus.New()
	logger.SetLevel(logrus.InfoLevel)
	logger.SetFormatter(&logrus.JSONFormatter{})

	logger.WithFields(logrus.Fields{
		"kite_url":  kiteURL,
		"namespace": namespace,
	}).Info("Starting KITE Bridge Operator")

	// Build Kubernetes client config
	var config *rest.Config
	var err error

	if kubeconfig != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		config, err = rest.InClusterConfig()

	}
	if err != nil {
		logger.WithError(err).Fatal("Failed to create Kubernetes client config")
	}

	// Create Kubernetes clients
	tektonClient, err := versioned.NewForConfig(config)
	if err != nil {
		logger.WithError(err).Fatal("Failed to create Tekton client")
	}

	// Create KITE client
	kiteClient := apiclients.NewKiteClient(kiteURL, logger)

	// create watchers
	pipelineWatcher := watchers.NewPipelineRunWatcher(tektonClient, kiteClient, logger)

	// Setup graceful shutdowns
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start watchers
	logger.Info("Starting resource watchers")
	go pipelineWatcher.Start(ctx, namespace)

	// Wait for shutdown signal
	<-sigChan
	logger.Info("Received shutdown signal, stopping watchers...")
	cancel()

	// Give watchers time for cleanup
	time.Sleep(2 * time.Second)
	logger.Info("KITE Bridge Operator stopped")
}

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
