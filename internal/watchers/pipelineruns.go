package watchers

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	apiclients "github.com/CryptoRodeo/bridge-operator/internal/apiclients"

	"github.com/sirupsen/logrus"
	"github.com/tektoncd/pipeline/pkg/apis/pipeline/v1beta1"
	"github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

type PipelineRunWatcher struct {
	tektonClient versioned.Interface
	kiteClient   *apiclients.KiteClient
	logger       *logrus.Logger
}

func NewPipelineRunWatcher(tektonClient versioned.Interface, kiteClient *apiclients.KiteClient, logger *logrus.Logger) *PipelineRunWatcher {
	return &PipelineRunWatcher{
		tektonClient: tektonClient,
		kiteClient:   kiteClient,
		logger:       logger,
	}
}

func (w *PipelineRunWatcher) Start(ctx context.Context, namespace string) {
	w.logger.WithField("namespace", namespace).Info("Starting PipelineRun watcher")

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("PipelineRun watcher stopped")
			return
		default:
			if err := w.watchPipelineRuns(ctx, namespace); err != nil {
				w.logger.WithError(err).Error("PipelineRun watch failed, retrying in 10 seconds")
				time.Sleep(10 * time.Second)
			}
		}
	}
}

func (w *PipelineRunWatcher) watchPipelineRuns(ctx context.Context, namespace string) error {
	var timeout int64 = 300 // 5 minute timeout
	watchInterface, err := w.tektonClient.TektonV1beta1().
		PipelineRuns(namespace).
		Watch(ctx, metav1.ListOptions{
			TimeoutSeconds: &timeout,
		})
	if err != nil {
		return fmt.Errorf("failed to create PipelineRun watch: %w", err)
	}
	defer watchInterface.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-watchInterface.ResultChan():
			if !ok {
				w.logger.Info("PipelineRun watch channel closed, restarting")
				return nil
			}

			pipelineRun, ok := event.Object.(*v1beta1.PipelineRun)
			if !ok {
				w.logger.Warn("Received non-PipelineRun object")
				continue
			}

			w.handlePipelineRunEvent(event.Type, pipelineRun)
		}
	}
}

func (w *PipelineRunWatcher) handlePipelineRunEvent(eventType watch.EventType, pr *v1beta1.PipelineRun) {
	// Only process completed PipelineRuns
	if pr.Status.CompletionTime == nil {
		return
	}

	logger := w.logger.WithFields(logrus.Fields{
		"pipeline_run": pr.Name,
		"namespace":    pr.Namespace,
		"event_type":   eventType,
	})

	// Check if the PipelineRun succeeded or failed
	status := w.getPipelineRunStatus(pr)

	switch status {
	case "failed":
		logger.Info("Processing failed PipelineRun")
		w.handlePipelineFailure(pr)
	case "succeeded":
		logger.Info("Processing successful PipelineRun")
		w.handlePipelineSuccess(pr)
	default:
		logger.WithField("status", status).Debugf("Ignoring PipelineRun with status: %s", status)
	}
}

func (w *PipelineRunWatcher) handlePipelineFailure(pr *v1beta1.PipelineRun) {
	failureReason := w.getFailureReason(pr)
	logsUrl := w.generateLogsURL(pr)
	pipelineName := w.getPipelineName(pr)

	payload := apiclients.PipelineFailurePayload{
		PipelineName:  pipelineName,
		Namespace:     pr.Namespace,
		FailureReason: failureReason,
		RunID:         string(pr.UID),
		LogsURL:       logsUrl,
		Severity:      w.determineSeverity(pr),
	}

	if err := w.kiteClient.ReportPipelineFailure(payload); err != nil {
		w.logger.WithError(err).WithFields(logrus.Fields{
			"pipeline_run": pr.Name,
			"pipeline":     pipelineName,
			"namespace":    pr.Namespace,
		}).Error("Failed to report pipeline success to KITE")
	}
}

func (w *PipelineRunWatcher) handlePipelineSuccess(pr *v1beta1.PipelineRun) {
	pipelineName := w.getPipelineName(pr)
	payload := apiclients.PipelineSuccessPayload{
		PipelineName: pipelineName,
		Namespace:    pr.Namespace,
	}

	if err := w.kiteClient.ReportPipelineSuccess(payload); err != nil {
		w.logger.WithError(err).WithFields(logrus.Fields{
			"pipeline_run": pr.Name,
			"pipeline":     pipelineName,
			"namespace":    pr.Namespace,
		}).Error("Failed to report pipeline success to KITE")
	}
}

func (w *PipelineRunWatcher) getPipelineRunStatus(pr *v1beta1.PipelineRun) string {
	if pr.Status.Conditions == nil {
		return "unknown"
	}

	for _, condition := range pr.Status.Conditions {
		if condition.Type == "Succeeded" {
			if condition.Status == "True" {
				return "succeeded"
			} else if condition.Status == "False" {
				return "failed"
			}
		}
	}

	return "unknown"
}

func (w *PipelineRunWatcher) getPipelineName(pr *v1beta1.PipelineRun) string {
	// First, try to get it from PipelineRef
	if pr.Spec.PipelineRef != nil && pr.Spec.PipelineRef.Name != "" {
		w.logger.WithFields(logrus.Fields{
			"pipeline_run": pr.Name,
			"pipeline":     pr.Spec.PipelineRef.Name,
			"method":       "pipelineRef",
		}).Debug("Found Pipeline name from PipelineRef")
		return pr.Spec.PipelineRef.Name
	}

	// If using inline Pipeline spec, try to get from labels
	if pipelineName, exists := pr.Labels["tekton.dev/pipeline"]; exists {
		w.logger.WithFields(logrus.Fields{
			"pipeline_run": pr.Name,
			"pipeline":     pipelineName,
			"method":       "label",
		}).Debug("Found Pipeline name from labels")
		return pipelineName
	}

	// Fallback: try to extract base name from PipelineRun name
	if baseName := w.extractBasePipelineName(pr.Name); baseName != "" {
		w.logger.WithFields(logrus.Fields{
			"pipeline_run": pr.Name,
			"pipeline":     baseName,
			"method":       "extracted",
		}).Debug("Extracted Pipeline name from PipelineRun name")
		return baseName
	}

	// Last resort: use the PipelineRun name itself
	w.logger.WithFields(logrus.Fields{
		"pipeline_run": pr.Name,
		"method":       "fallback",
	}).Warn("Could not determine Pipeline name, using PipelineRun name")
	return pr.Name
}

func (w *PipelineRunWatcher) extractBasePipelineName(pipelineRunName string) string {
	// Common patterns for generated PipelineRun names:
	// "pipeline-name-xxxxx" (xxxxx being a random suffix)
	// "pipeline-name-run-xxxxx"
	// "pipeline-name-timestamp"

	// look for common suffixes and remove them
	patterns := []string{
		"-run-", // Remove "-run-xxxxx"
		"-",     // Remove "-xxxxx" (must be last)
	}

	for _, pattern := range patterns {
		if idx := strings.LastIndex(pipelineRunName, pattern); idx > 0 {
			// CHeck if what follows the pattern looks like a generated suffix
			suffix := pipelineRunName[idx+len(pattern):]
			if w.looksLikeGeneratedSuffix(suffix) {
				return pipelineRunName[:idx]
			}
		}
	}

	return ""
}

// looksLikeGeneratedSuffix checks if a string looks like a generated suffix
func (w *PipelineRunWatcher) looksLikeGeneratedSuffix(suffix string) bool {
	if len(suffix) < 3 {
		return false
	}

	// Check for common patterns:
	// - All lowercase letters and numbers (k8s style): "abc123"
	// - All numbers (timestamp style): "1234567890"
	// - UUID style: "123e4567-e89b-12d3"

	hasOnlyAlphaNum := true
	hasNumbers := false
	hasDashes := false

	for _, r := range suffix {
		if r >= '0' && r <= '9' {
			hasNumbers = true
		} else if r >= 'a' && r <= 'z' {
			// lowercase letter, ok
		} else if r == '-' {
			hasDashes = true
		} else {
			hasOnlyAlphaNum = false
			break
		}
	}

	// Consider it a generated suffix if:
	// 1. Only alphanumeric + dashes AND has numbers
	// 2. OR has dashes (UUID-like)
	return hasOnlyAlphaNum && (hasNumbers || hasDashes)
}

func (w *PipelineRunWatcher) getTaskRunStatus(taskRunName, namespace string) *v1beta1.TaskRunStatus {
	taskRun, err := w.tektonClient.TektonV1beta1().
		TaskRuns(namespace).
		Get(context.Background(), taskRunName, metav1.GetOptions{})

	if err != nil {
		w.logger.WithError(err).WithFields(logrus.Fields{
			"taskrun":   taskRunName,
			"namespace": namespace,
		}).Debug("Failed to fetch TaskRun details")
		return nil
	}
	return &taskRun.Status
}

func (w *PipelineRunWatcher) isTaskRunFailed(status *v1beta1.TaskRunStatus) bool {
	if status.Conditions == nil {
		return false
	}

	for _, condition := range status.Conditions {
		if condition.Type == "Succeeded" && condition.Status == "False" {
			return true
		}
	}

	return false
}

func (w *PipelineRunWatcher) getTaskRunFailureReason(status *v1beta1.TaskRunStatus) string {
	if status.Conditions == nil {
		return ""
	}

	for _, condition := range status.Conditions {
		if condition.Type == "Succeeded" && condition.Status == "False" {
			if condition.Message != "" {
				return condition.Message
			}
			if condition.Reason != "" {
				return condition.Reason
			}
		}
	}
	return ""
}

func (w *PipelineRunWatcher) getFailedTasksFromChildReferences(pr *v1beta1.PipelineRun) []string {
	var failedTasks []string

	for _, childRef := range pr.Status.ChildReferences {
		// Only process TaskRuns (not Runs/CustomRuns)
		if childRef.Kind == "TaskRun" && childRef.Name != "" {
			// Try to fetch teh Taskrun to get detailed failure information
			if taskRunStatus := w.getTaskRunStatus(childRef.Name, pr.Namespace); taskRunStatus != nil {
				if w.isTaskRunFailed(taskRunStatus) {
					reason := w.getTaskRunFailureReason(taskRunStatus)
					if reason != "" {
						failedTasks = append(failedTasks, fmt.Sprintf("%s: %s", childRef.PipelineTaskName, reason))
					} else {
						failedTasks = append(failedTasks, childRef.PipelineTaskName)
					}
				}
			} else if childRef.PipelineTaskName != "" {
				// Fallback: just include the pipeline task name if we can't fetch details
				failedTasks = append(failedTasks, childRef.PipelineTaskName)
			}
		}
	}

	return failedTasks
}

func (w *PipelineRunWatcher) getFailureReason(pr *v1beta1.PipelineRun) string {
	// Look for failure reason in conditions
	if pr.Status.Conditions != nil {
		for _, condition := range pr.Status.Conditions {
			if condition.Type == "Succeeded" && condition.Status == "False" {
				if condition.Message != "" {
					return condition.Message
				}
				if condition.Reason != "" {
					return condition.Reason
				}
			}
		}
	}

	if pr.Status.ChildReferences != nil {
		failedTasks := w.getFailedTasksFromChildReferences(pr)
		if len(failedTasks) > 0 {
			return fmt.Sprintf("Failed pipeline tasks: %s", strings.Join(failedTasks, ", "))
		}
	}

	// Fallback: look for failed task runs in deprecated fields (for backward compatibility)
	if pr.Status.TaskRuns != nil {
		var failedTasks []string
		for taskRunName, taskRun := range pr.Status.TaskRuns {
			if taskRun.Status != nil && taskRun.Status.Conditions != nil {
				for _, condition := range taskRun.Status.Conditions {
					if condition.Type == "Succeeded" && condition.Status == "False" {
						reason := condition.Message
						if reason == "" {
							reason = condition.Reason
						}
						failedTasks = append(failedTasks, fmt.Sprintf("%s: %s", taskRunName, reason))
					}
				}
			}
		}
		if len(failedTasks) > 0 {
			return fmt.Sprintf("Failed tasks: %s", strings.Join(failedTasks, "; "))
		}
	}
	return "Could not determine reason for PipelineRun failure."
}

func (w *PipelineRunWatcher) generateLogsURL(pr *v1beta1.PipelineRun) string {
	// This should be customized based on your cluster's log viewing setup
	// Examples:
	// - Tekton Dashboard: https://dashboard.example.com/...
	// - OpenShift Console: https://console-openshift-console.apps...
	// - Custom log aggregation: https://logs.example.com/...
	baseURL := getEnvOrDefault("CLUSTER_CONSOLE_URL", "https://console.example.com")
	return fmt.Sprintf("%s/k8s/ns/%s/tekton.dev~v1beta1~PieplineRun/%s/logs", baseURL, pr.Namespace, pr.Name)
}

func getEnvOrDefault(value, defaultValue string) string {
	if value := os.Getenv(value); value == "" {
		return value
	}
	return defaultValue
}

func (w *PipelineRunWatcher) determineSeverity(pr *v1beta1.PipelineRun) string {
	// Determine severity based on pipeline name or labels

	// check for production indicators
	if strings.Contains(pr.Name, "prod") ||
		strings.Contains(pr.Name, "production") ||
		strings.Contains(pr.Namespace, "prod") {
		return "critical"
	}

	// Check for release pipelines
	if strings.Contains(pr.Name, "release") ||
		strings.Contains(pr.Name, "deploy") {
		return "major"
	}

	// Check labels for priority
	if pr.Labels != nil {
		if priority, exists := pr.Labels["priority"]; exists {
			switch priority {
			case "high", "critical":
				return "critical"
			case "medium":
				return "major"
			case "low":
				return "minor"
			}
		}
	}

	// Default severity
	return "major"
}
