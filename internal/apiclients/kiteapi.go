package apiclients

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/sirupsen/logrus"
)

type KiteClient struct {
	baseURL    string
	httpClient *http.Client
	logger     *logrus.Logger
}

type PipelineFailurePayload struct {
	PipelineName  string `json:"pipelineName"`
	Namespace     string `json:"namespace"`
	FailureReason string `json:"failureReason"`
	RunID         string `json:"runId,omitempty"`
	LogsURL       string `json:"logsUrl,omitempty"`
	Severity      string `json:"severity,omitempty"`
}

type PipelineSuccessPayload struct {
	PipelineName string `json:"pipelineName"`
	Namespace    string `json:"namespace"`
}

type PodFailurePayload struct {
	PodName       string `json:"podName"`
	Namespace     string `json:"namespace"`
	FailureReason string `json:"FailureReason"`
	LogsURL       string `json:"logsUrl,omitempty"`
	Severity      string `json:"severity,omitempty"`
}

type CreateIssuePayload struct {
	Title       string        `json:"title"`
	Description string        `json:"description"`
	Severity    string        `json:"severity"`
	IssueType   string        `json:"issueType"`
	Namespace   string        `json:"namespace"`
	Scope       ScopePayload  `json:"scope"`
	Links       []LinkPayload `json:"links,omitempty"`
}

type ScopePayload struct {
	ResourceType      string `json:"resourceType"`
	ResourceName      string `json:"resourceName"`
	ResourceNamespace string `json:"resourceNamespace"`
}

type LinkPayload struct {
	Title string `json:"title"`
	URL   string `json:"url"`
}

func NewKiteClient(baseURL string, logger *logrus.Logger) *KiteClient {
	// Check if we should skip TLS verification (for local development)
	skipTLS := false
	if skipTLSEnv := os.Getenv("KITE_SKIP_TLS_VERIFY"); skipTLSEnv != "" {
		if skip, err := strconv.ParseBool(skipTLSEnv); err == nil {
			skipTLS = skip
		}
	}

	// Create HTTP client with appropriate TLS configuration
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: skipTLS,
		},
	}

	httpClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
	}

	if skipTLS {
		logger.Warn("TLS certificate verification is disabled for KITE client (KITE_SKIP_TLS_VERIFY=true)")
	}

	return &KiteClient{
		baseURL:    baseURL,
		httpClient: httpClient,
		logger:     logger,
	}
}

// ReportPipelineFailure uses KITE's webhook endpoint for pipeline failures
func (k *KiteClient) ReportPipelineFailure(payload PipelineFailurePayload) error {
	url := fmt.Sprintf("%s/api/v1/webhooks/pipeline-failure?namespace=%s", k.baseURL, payload.Namespace)
	return k.sendWebhook(url, payload, "pipeline-failure")
}

// ReportPipelineSuccess uses KITE's webhook endpoint for pipeline success
func (k *KiteClient) ReportPipelineSuccess(payload PipelineSuccessPayload) error {
	url := fmt.Sprintf("%s/api/v1/webhooks/pipeline-success?namespace=%s", k.baseURL, payload.Namespace)
	return k.sendWebhook(url, payload, "pipeline-success")
}

// sendWebhook is a helper function to send HTTP requests to KITE
func (k *KiteClient) sendWebhook(url string, payload interface{}, operation string) error {
	jsonData, err := json.Marshal(payload)
	if err != nil {
		k.logger.WithError(err).Error("Failed to marshal payload")
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	req, err := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
	if err != nil {
		k.logger.WithError(err).Error("Failed to create HTTP request")
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	k.logger.WithFields(logrus.Fields{
		"url":       url,
		"operation": operation,
		"payload":   string(jsonData),
	}).Debug("Sending request to KITE")

	resp, err := k.httpClient.Do(req)
	if err != nil {
		k.logger.WithError(err).Error("Failed to send request to KITE")
		return fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		k.logger.WithFields(logrus.Fields{
			"status_code": resp.StatusCode,
			"operation":   operation,
			"payload":     payload,
			"url":         url,
		}).Error("KITE API returned error status")
		return fmt.Errorf("KITE API returned status %d", resp.StatusCode)
	}

	k.logger.WithFields(logrus.Fields{
		"status_code": resp.StatusCode,
		"operation":   operation,
		"payload":     payload,
	}).Info("Successfully sent request to KITE")

	return nil
}
